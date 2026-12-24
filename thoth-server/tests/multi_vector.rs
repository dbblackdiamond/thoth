//! Multi-vector fields and the MaxSim rescore through the API router, against a real Engine:
//! the declaration, ingest of rows, a rescored search over several Shards checked against a
//! brute-force MaxSim, and the refusals.
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_server::coordinator::Coordinator;

const DOCUMENTS: u64 = 30;
const DIMS: usize = 4;

/// A Server whose Packs seal, and whose Segments are built from them, within a moment.
fn open(dir: &Path) -> (Arc<Coordinator>, Router) {
    let mut config = config(dir);
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    common::open(&config)
}

fn declaration(name: &str, shards: u32) -> Value {
    json!({
        "name": name,
        "shards": shards,
        "fields": {
            "title": { "text": {} },
            "year": { "filter": true },
            "embedding": { "vector": { "dims": DIMS, "metric": "cosine" } },
            "tokens": { "multi_vector": { "dims": DIMS, "metric": "inner_product", "max_vectors": 3 } },
            "ctokens": { "multi_vector": { "dims": DIMS, "metric": "cosine", "max_vectors": 3 } }
        }
    })
}

/// Document `i`'s token rows: 1 to 3 rows of multiples of 1/8 in [-1, 1], so the 16-bit
/// floats hold them and every MaxSim sum is exact; none for every fifth document.
fn token_rows(i: u64) -> Option<Vec<Vec<f64>>> {
    if i % 5 == 4 {
        return None;
    }
    let value = |r: u64, d: u64| ((i * 31 + r * 17 + d * 7 + i * r * d) % 17) as f64 * 0.125 - 1.0;
    Some(
        (0..1 + i % 3)
            .map(|r| (0..DIMS as u64).map(|d| value(r, d)).collect())
            .collect(),
    )
}

/// Document `i`: its title repeats `token` 1 to 4 times, so BM25 ranks the documents.
fn document(i: u64) -> Value {
    let title = format!("{} other words {i}", "token ".repeat(1 + (i % 4) as usize));
    let mut vectors = json!({ "embedding": [1.0, 0.5, 0.25, i as f64] });
    if let Some(rows) = token_rows(i) {
        vectors["tokens"] = json!(rows);
    }
    json!({ "fields": { "title": title, "year": 2000 + i }, "vectors": vectors })
}

const QUERY: [[f64; DIMS]; 2] = [[1.0, 0.5, -0.25, 0.0], [-0.5, 0.0, 1.0, 0.75]];

/// MaxSim by inner product of [`QUERY`] against `rows`.
fn maxsim(rows: &[Vec<f64>]) -> f64 {
    let dot = |q: &[f64], r: &[f64]| q.iter().zip(r).map(|(a, b)| a * b).sum::<f64>();
    (QUERY.iter())
        .map(|q| rows.iter().map(|r| dot(q, r)).fold(f64::MIN, f64::max))
        .sum()
}

fn path(collection: &str, rest: &str) -> String {
    format!("{COLLECTIONS}/{collection}/{rest}")
}

/// The status and code of a refused call.
async fn refused(router: &Router, method: &str, path: &str, body: &Value) -> (u16, String) {
    let (status, answer) = call(router, method, path, &body.to_string()).await;
    let code = answer["error"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("{method} {path} {body}: {answer}"));
    (status.as_u16(), code.to_owned())
}

/// Waits until the Segments of `collection` cover its `n` documents.
async fn wait_indexed(router: &Router, collection: &str, n: usize) {
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 1000 });
    let started = Instant::now();
    while ok(router, "POST", &path(collection, "search"), &every).await["hits"]
        .as_array()
        .unwrap()
        .len()
        < n
    {
        assert!(started.elapsed() < Duration::from_secs(60), "waiting");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `(shard, seq, score)` of each hit, in order.
fn scored(found: &Value) -> Vec<(u64, u64, f64)> {
    let hits = found["hits"].as_array().unwrap();
    (hits.iter())
        .map(|h| {
            let n = |m: &str| h[m].as_u64().unwrap();
            (n("shard"), n("seq"), h["score"].as_f64().unwrap())
        })
        .collect()
}

#[test]
fn a_multi_vector_declaration_round_trips_and_is_fixed() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        let (status, created) = call(
            &router,
            "POST",
            COLLECTIONS,
            &declaration("mv", 2).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        let got = ok(&router, "GET", &format!("{COLLECTIONS}/mv"), &Value::Null).await;
        assert_eq!(
            got["fields"]["tokens"],
            json!({ "multi_vector": { "dims": DIMS, "metric": "inner_product", "max_vectors": 3 },
                    "index_state": "active" })
        );
        // The same declaration again returns the Collection.
        let (status, _) = call(
            &router,
            "POST",
            COLLECTIONS,
            &declaration("mv", 2).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        // A multi-vector definition cannot be changed, added or removed.
        let alter = |decl: Value| json!({ "put_fields": { "tokens": decl } });
        for decl in [
            json!({ "multi_vector": { "dims": DIMS, "metric": "inner_product", "max_vectors": 4 } }),
            json!({ "vector": { "dims": DIMS, "metric": "inner_product" } }),
            json!({}),
        ] {
            let path = format!("{COLLECTIONS}/mv");
            let answer = refused(&router, "PATCH", &path, &alter(decl.clone())).await;
            assert_eq!(answer, (409, "vector_fixed".into()), "{decl}");
        }
        let embedding = json!({ "put_fields": { "embedding": {
            "multi_vector": { "dims": DIMS, "metric": "cosine", "max_vectors": 2 } } } });
        let answer = refused(&router, "PATCH", &format!("{COLLECTIONS}/mv"), &embedding).await;
        assert_eq!(answer, (409, "vector_fixed".into()));
        // Declarations the engine would refuse are refused before any Shard is touched.
        for field in [
            json!({ "multi_vector": { "dims": DIMS, "metric": "cosine", "max_vectors": 0 } }),
            json!({ "multi_vector": { "dims": DIMS, "metric": "cosine", "max_vectors": 513 } }),
            json!({ "multi_vector": { "dims": 0, "metric": "cosine", "max_vectors": 2 } }),
            json!({ "multi_vector": { "dims": DIMS, "metric": "cosine" } }),
            json!({ "multi_vector": { "dims": DIMS, "metric": "cosine", "max_vectors": 2 },
                    "vector": { "dims": DIMS, "metric": "cosine" } }),
            json!({ "multi_vector": { "dims": DIMS, "metric": "cosine", "max_vectors": 2 },
                    "filter": true }),
        ] {
            let decl = json!({ "name": "bad", "fields": { "t": field } });
            let answer = refused(&router, "POST", COLLECTIONS, &decl).await;
            assert_eq!(answer, (400, "invalid_request".into()), "{field}");
        }
    });
}

#[test]
fn rows_are_stored_and_read_back_and_bad_shapes_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        let (status, _) = call(
            &router,
            "POST",
            COLLECTIONS,
            &declaration("mv", 1).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let rows = json!([[0.5, -1.0, 0.25, 2.0], [0.0, 1.5, -0.125, 3.0]]);
        let put = |pk: &str, tokens: &Value| {
            let body = json!({ "vectors": { "tokens": tokens } });
            (path("mv", &format!("documents/{pk}")), body)
        };
        let (at, body) = put("array", &rows);
        ok(&router, "PUT", &at, &body).await;
        // The same rows as base64 of little-endian 16-bit floats, the rows one after the other.
        let bytes: Vec<u8> = (rows.as_array().unwrap().iter())
            .flat_map(|r| r.as_array().unwrap().clone())
            .flat_map(|x| half::f16::from_f64(x.as_f64().unwrap()).to_le_bytes())
            .collect();
        let (at, body) = put("base64", &json!(base64(&bytes)));
        ok(&router, "PUT", &at, &body).await;
        for pk in ["array", "base64"] {
            let at = path("mv", &format!("documents/{pk}?vectors=true"));
            let got = ok(&router, "GET", &at, &Value::Null).await;
            assert_eq!(got["vectors"], json!({ "tokens": rows }), "{pk}");
        }
        // One row is still rows; a batch takes them too.
        let batch = json!({ "documents": [
            { "pk": "one", "vectors": { "tokens": [[1, 2, 3, 4]], "embedding": [1, 2, 3, 4] } },
        ] });
        ok(&router, "POST", &path("mv", "documents"), &batch).await;
        let got = ok(
            &router,
            "GET",
            &path("mv", "documents/one?vectors=true"),
            &Value::Null,
        )
        .await;
        assert_eq!(
            got["vectors"],
            json!({ "tokens": [[1.0, 2.0, 3.0, 4.0]], "embedding": [1.0, 2.0, 3.0, 4.0] })
        );
        for (tokens, why) in [
            (json!([[1, 2, 3]]), "wrong dims"),
            (json!([[1, 2, 3, 4], [1, 2, 3]]), "a ragged row"),
            (json!(vec![[1, 2, 3, 4]; 4]), "more rows than max_vectors"),
            (json!([]), "no rows"),
            (json!([[]]), "an empty row"),
            (json!([1, 2, 3, 4]), "a flat array"),
            (json!(base64(&[0; 10])), "base64 of 5 values"),
            (json!(""), "empty base64"),
            (json!([[1, 2, 3, 1e30]]), "past the 16-bit range"),
        ] {
            let (at, body) = put("bad", &tokens);
            let answer = refused(&router, "PUT", &at, &body).await;
            assert_eq!(answer, (400, "invalid_request".into()), "{why}");
            let batch = json!({ "documents": [{ "pk": "bad", "vectors": { "tokens": tokens } }] });
            let answer = refused(&router, "POST", &path("mv", "documents"), &batch).await;
            assert_eq!(answer, (400, "invalid_request".into()), "batch: {why}");
        }
        // Rows go in `vectors`, and a single vector is not rows.
        for body in [
            json!({ "fields": { "tokens": [[1, 2, 3, 4]] } }),
            json!({ "vectors": { "embedding": [[1, 2, 3, 4]] } }),
        ] {
            let answer = refused(&router, "PUT", &path("mv", "documents/bad"), &body).await;
            assert_eq!(answer, (400, "invalid_request".into()), "{body}");
        }
    });
}

#[test]
fn a_rescore_over_several_shards_returns_the_exact_maxsim_order_of_the_fused_window() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        let (status, _) = call(
            &router,
            "POST",
            COLLECTIONS,
            &declaration("mv", 3).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        // (shard, seq) of each document, with its MaxSim when it has tokens.
        let mut written = Vec::new();
        for i in 0..DOCUMENTS {
            let at = path("mv", &format!("documents/doc-{i}"));
            let ack = ok(&router, "PUT", &at, &document(i)).await;
            let key = (ack["shard"].as_u64().unwrap(), ack["seq"].as_u64().unwrap());
            written.push((key, token_rows(i).map(|r| maxsim(&r))));
        }
        let shards: std::collections::BTreeSet<u64> = written.iter().map(|w| w.0 .0).collect();
        assert_eq!(shards.len(), 3, "the documents span every Shard");
        wait_indexed(&router, "mv", DOCUMENTS as usize).await;
        // Best first, ties by DocKey: the reference over the candidates `of`.
        let reference = |of: &dyn Fn(&(u64, u64)) -> bool| {
            let mut want: Vec<(u64, u64, f64)> = (written.iter())
                .filter(|(key, _)| of(key))
                .filter_map(|&((shard, seq), score)| Some((shard, seq, score?)))
                .collect();
            want.sort_by(|a, b| b.2.total_cmp(&a.2).then((a.0, a.1).cmp(&(b.0, b.1))));
            want
        };
        let rescore =
            |window: u64| json!({ "field": "tokens", "query_vectors": QUERY, "window": window });
        let search = |request: Value| {
            let router = router.clone();
            async move { ok(&router, "POST", &path("mv", "search"), &request).await }
        };
        let every = reference(&|_| true);
        let with_tokens = every.len();
        assert!(with_tokens < DOCUMENTS as usize);
        // A window of every document: whatever the clause, the exact MaxSim order, and fewer
        // than top_k hits, as the documents without tokens are dropped.
        let filter = json!({ "range": { "field": "year", "gte": 0 } });
        for clause in [
            json!({ "filter": filter }),
            json!({ "text": { "query": "token" } }),
        ] {
            let mut request = clause.clone();
            request["top_k"] = json!(DOCUMENTS);
            request["rescore"] = rescore(DOCUMENTS);
            let found = search(request.clone()).await;
            assert_eq!(found["score_kind"], "maxsim", "{clause}");
            assert_eq!(scored(&found), every, "{clause}");
            // The best 5, by pages too.
            request["top_k"] = json!(5);
            let found = search(request.clone()).await;
            assert_eq!(scored(&found), every[..5], "{clause}");
            request["page_size"] = json!(2);
            let mut paged = Vec::new();
            loop {
                let page = search(request.clone()).await;
                paged.extend(scored(&page));
                match page.get("pagination_token") {
                    Some(token) => request["pagination_token"] = token.clone(),
                    None => break,
                }
            }
            assert_eq!(paged, every[..5], "{clause} by pages");
        }
        // A smaller window rescores the best `window` of the clauses fused across the Shards,
        // the ones the same search without a rescore returns, and nothing else. Which documents
        // BM25 puts in it depends on the Shards' statistics, so on the routing (the Collection
        // id is new each run): a filter keeps the best MaxSim document out of it, so the
        // window's best 4 differ from the Collection's whatever the routing.
        let best = written
            .iter()
            .position(|(key, _)| *key == (every[0].0, every[0].1));
        let year = 2000 + best.expect("the best is written") as u64;
        let half = match year < 2000 + DOCUMENTS / 2 {
            true => json!({ "range": { "field": "year", "gt": year } }),
            false => json!({ "range": { "field": "year", "lt": year } }),
        };
        let text = json!({ "query": "token" });
        let window = json!({ "text": text, "filter": half, "top_k": 12 });
        let fused = scored(&search(window).await);
        let candidates: Vec<(u64, u64)> = fused.iter().map(|h| (h.0, h.1)).collect();
        let found = search(json!({ "text": text, "filter": half, "top_k": 4,
                                   "rescore": rescore(12), "return_vectors": ["tokens"] }))
        .await;
        let want = reference(&|key| candidates.contains(key));
        assert!(want.len() >= 4);
        assert_eq!(scored(&found), want[..4]);
        assert_ne!(
            want[..4],
            every[..4],
            "the window is not the whole Collection"
        );
        assert_eq!(
            found["hits"][0]["vectors"]["tokens"].as_array().unwrap()[0]
                .as_array()
                .unwrap()
                .len(),
            DIMS
        );
    });
}

#[test]
fn a_bad_rescore_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        let (status, _) = call(
            &router,
            "POST",
            COLLECTIONS,
            &declaration("mv", 2).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let search = path("mv", "search");
        let text = json!({ "query": "token" });
        let with = |rescore: Value| json!({ "text": text, "top_k": 5, "rescore": rescore });
        let rows = json!([[1, 0, 0, 0]]);
        let invalid = (400, "invalid_request".to_string());
        for (request, want, why) in [
            (
                with(json!({ "field": "ctokens", "query_vectors": [[1, 0, 0, 0], [0, 0, 0, 0]], "window": 5 })),
                &invalid,
                "a zero cosine row",
            ),
            (
                with(json!({ "field": "tokens", "query_vectors": rows, "window": 4 })),
                &invalid,
                "a window below top_k",
            ),
            (
                with(json!({ "field": "tokens", "query_vectors": rows, "window": 10_001 })),
                &invalid,
                "a window beyond max_top_k",
            ),
            (
                with(json!({ "field": "tokens", "query_vectors": [[1, 0, 0]], "window": 5 })),
                &invalid,
                "a row of the wrong dims",
            ),
            (
                with(json!({ "field": "tokens", "query_vectors": [], "window": 5 })),
                &invalid,
                "no rows",
            ),
            (
                with(json!({ "field": "tokens", "query_vectors": vec![[1, 0, 0, 0]; 513], "window": 5 })),
                &invalid,
                "more than 512 rows",
            ),
            (
                // 16-bit infinity.
                with(json!({ "field": "tokens", "query_vectors": base64(&[0, 0x7c, 0, 0, 0, 0, 0, 0]), "window": 5 })),
                &invalid,
                "a value that is not finite",
            ),
            (
                with(json!({ "field": "nope", "query_vectors": rows, "window": 5 })),
                &invalid,
                "an undeclared field",
            ),
            (
                with(json!({ "field": "tokens", "query_vectors": rows })),
                &invalid,
                "no window",
            ),
            (
                json!({ "top_k": 5, "rescore": { "field": "tokens", "query_vectors": rows, "window": 5 } }),
                &invalid,
                "no clause to rescore",
            ),
            (
                with(json!({ "field": "embedding", "query_vectors": rows, "window": 5 })),
                &(400, "not_indexed".to_string()),
                "a single-vector field",
            ),
            (
                with(json!({ "field": "title", "query_vectors": rows, "window": 5 })),
                &(400, "not_indexed".to_string()),
                "a text field",
            ),
        ] {
            assert_eq!(&refused(&router, "POST", &search, &request).await, want, "{why}");
        }
        // A multi-vector field is not a vector clause's.
        let clause = json!({ "vector": { "field": "tokens", "values": [1, 0, 0, 0] }, "top_k": 5 });
        let answer = refused(&router, "POST", &search, &clause).await;
        assert_eq!(answer, (400, "not_indexed".into()));
        // Nor is a cosine vector clause of zero length, without a direction, as a zero row is
        // not a rescore's (thoth-ng-5eyq.64: before, the engine refused it as its own fault, 500,
        // and a search of a replicated Shard asked every Replica in turn).
        let zero = json!({ "vector": { "field": "embedding", "values": [0, 0, 0, 0] }, "top_k": 5 });
        assert_eq!(refused(&router, "POST", &search, &zero).await, invalid);
    });
}

/// Standard base64 with padding.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - chunk.len()));
        for i in 0..=chunk.len() {
            out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
        }
        out.push_str(&"=".repeat(3 - chunk.len()));
    }
    out
}

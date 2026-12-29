//! The vector clause's rerank, once per search whatever its Shards (thoth-ng-s2ev.2): a search
//! of several Shards reranks the best `top_k` × `vector.rerank_factor` approximate candidates of
//! them all, not that many per Shard. Its own binary: the rerank counter is process-wide.
mod common;
use axum::http::StatusCode;
use common::*;
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use thoth_engine::search::metric_names::VECTOR_RERANK_CANDIDATES;

/// The documents of distinct embeddings, then those of one embedding, all tied.
const DISTINCT: u64 = 240;
const DOCUMENTS: u64 = DISTINCT + 30;
const RERANK_FACTOR: u32 = 2;

/// Document `i` of the distinct: its embedding's squared L2 distance to [`QUERY`] is `i / 32`, so
/// the nearest are in `i` order whatever the Shards; every other one is `en`, every third `disk`.
/// Four dimensions each add a base-4 digit of `i`: four values each, which the 16 PQ centroids of a
/// dimension tell apart, so the nearest are the best by code too. (With `i` along one dimension, up
/// to 38 documents shared one code distance, more than are reranked, and those kept were the
/// lowest Shards': thoth-ng-5eyq.96.) The tied are at [`TIED`], farther from [`QUERY`] than any.
fn document(i: u64) -> Value {
    if i >= DISTINCT {
        return json!({ "fields": { "title": "tied" }, "vectors": { "embedding": TIED } });
    }
    let digit = |d: u32| ((i & (3 << (2 * d))) as f64 / 32.0).sqrt();
    let word = if i.is_multiple_of(3) {
        "disk"
    } else {
        "memory"
    };
    json!({
        "fields": {
            "title": format!("{word} search {i}"),
            "lang": if i.is_multiple_of(2) { "en" } else { "fr" },
        },
        "vectors": { "embedding": [1.0, digit(0), digit(1), digit(2), digit(3), 0.0, 0.0, 0.0] }
    })
}

const QUERY: [f64; 8] = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
const TIED: [f64; 8] = [1.0, 0.0, 0.0, 0.0, 0.0, 3.0, 0.0, 0.0];

fn reranked() -> u64 {
    let snapshot = global_telemetry().snapshot();
    snapshot.counter(VECTOR_RERANK_CANDIDATES, &[]).unwrap_or(0)
}

fn pks(found: &Value) -> Vec<String> {
    let hits = found["hits"].as_array().unwrap();
    hits.iter()
        .map(|h| h["pk"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn a_search_of_several_shards_reranks_its_best_candidates_once() {
    global_telemetry();
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    // Four lists, all probed, so every live document is an approximate candidate.
    let v = &mut config.engine.vector;
    (v.ivf_list_count, v.max_ivf_lists, v.nprobe, v.max_nprobe) = (4, 4, 4, 4);
    (v.training_sample_vectors, v.rerank_factor) = (64, RERANK_FACTOR);
    // The `en` filter probes the lists rather than comparing its matches exactly.
    v.exact_filter_max_docs = 8;
    config.validate().unwrap();
    let (coordinator, router) = open(&config);
    // Its Codebook thread trains each Collection's, as the Server's does (thoth-ng-yyyx.22).
    coordinator.follow();
    let rt = runtime();
    rt.block_on(async {
        for (name, shards) in [("one", 1), ("many", 4)] {
            let decl = json!({
                "name": name,
                "shards": shards,
                "fields": {
                    "title": { "text": {} },
                    "lang": { "filter": true },
                    "embedding": { "vector": { "dims": 8, "metric": "l2" } }
                }
            });
            let (status, created) = call(&router, "POST", COLLECTIONS, &decl.to_string()).await;
            assert_eq!(status, StatusCode::CREATED, "{created}");
            // Out of order, so that the first documents, which may train the Codebook alone, hold
            // every value of every dimension.
            for i in (0..DOCUMENTS).map(|n| n * 97 % DOCUMENTS) {
                let path = format!("{COLLECTIONS}/{name}/documents/doc-{i}");
                let (status, body) = call(&router, "PUT", &path, &document(i).to_string()).await;
                assert_eq!(status, StatusCode::OK, "{body}");
            }
            // Dead revisions are never candidates.
            for i in [1, 4] {
                let path = format!("{COLLECTIONS}/{name}/documents/doc-{i}");
                let (status, body) = call(&router, "DELETE", &path, "").await;
                assert!(status.is_success(), "{body}");
            }
        }
        let search = |name: &'static str, request: Value| {
            let router = router.clone();
            async move {
                let path = format!("{COLLECTIONS}/{name}/search");
                let before = reranked();
                let (status, found) = call(&router, "POST", &path, &request.to_string()).await;
                assert_eq!(status, StatusCode::OK, "{request}: {found}");
                (found, reranked() - before)
            }
        };
        let vector = json!({ "field": "embedding", "values": QUERY });
        let top_k = 10;
        let cap = top_k as u64 * u64::from(RERANK_FACTOR);
        // Until the trainer's Codebook is installed and every Segment has lists, some documents
        // are compared exactly: a search reranking up to every live one reranks fewer. Reranked
        // per Shard, four Shards would rerank four times `cap`.
        let live = DOCUMENTS - 2;
        let every = live.div_ceil(RERANK_FACTOR.into());
        // The deletes are searched once indexed and visible: until each Shard's visibility
        // catches up with its log, a deleted document still ranks (thoth-ng-yyyx.133).
        let started = Instant::now();
        for name in ["one", "many"] {
            loop {
                let (found, count) =
                    search(name, json!({ "vector": vector, "top_k": every })).await;
                let indexed = (found["freshness"].as_array().unwrap().iter()).all(|f| {
                    f["indexed_seq"] == f["committed_seq"]
                        && f["visibility_seq"].as_u64() >= f["committed_seq"].as_u64()
                });
                if count == live && indexed {
                    break;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(60),
                    "lists of {name}"
                );
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        let nearest: Vec<String> = (0..DISTINCT)
            .filter(|i| ![1, 4].contains(i))
            .map(|i| format!("doc-{i}"))
            .collect();
        let en: Vec<String> = (0..DISTINCT)
            .filter(|i| i.is_multiple_of(2) && *i != 4)
            .map(|i| format!("doc-{i}"))
            .collect();
        let filter = json!({ "eq": { "field": "lang", "value": "en" } });
        for (request, want) in [
            (json!({ "vector": vector, "top_k": top_k }), &nearest),
            (
                json!({ "vector": vector, "filter": filter, "top_k": top_k }),
                &en,
            ),
        ] {
            for name in ["one", "many"] {
                let (found, count) = search(name, request.clone()).await;
                assert_eq!(count, cap, "{name}: {request}");
                assert_eq!(pks(&found), want[..top_k], "{name}: {request}");
            }
        }
        // Tied, by code and exactly, more than are reranked: those of the lowest DocKeys are, and
        // come first, whatever their Shards (INVARIANTS.md V4).
        let tied = json!({ "field": "embedding", "values": TIED });
        for name in ["one", "many"] {
            let of = |found: &Value| -> Vec<(u64, u64)> {
                let hits = found["hits"].as_array().unwrap().iter();
                hits.map(|h| (h["shard"].as_u64().unwrap(), h["seq"].as_u64().unwrap()))
                    .collect()
            };
            let all = json!({ "vector": tied, "top_k": DOCUMENTS - DISTINCT });
            let (all, _) = search(name, all).await;
            let titles = all["hits"].as_array().unwrap().iter();
            assert!(
                titles.clone().all(|h| h["fields"]["title"] == "tied"),
                "{all}"
            );
            let mut lowest = of(&all);
            lowest.sort_unstable();
            let (found, count) = search(name, json!({ "vector": tied, "top_k": top_k })).await;
            assert_eq!(count, cap, "{name}: tied");
            assert_eq!(of(&found), lowest[..top_k], "{name}: tied");
        }
        // A hybrid search's vector clause is reranked once too, and fused with the text.
        let text = json!({ "query": "disk" });
        for filter in [None, Some(filter)] {
            let filter = &filter;
            let request =
                json!({ "text": text, "vector": vector, "filter": filter, "top_k": top_k });
            let (found, count) = search("many", request.clone()).await;
            assert_eq!(count, cap, "{request}");
            assert_eq!(found["score_kind"], "rrf");
            let hits = found["hits"].as_array().unwrap();
            assert_eq!(hits.len(), top_k, "{found}");
            if filter.is_some() {
                assert!(hits.iter().all(|h| h["fields"]["lang"] == "en"), "{found}");
            }
        }
    });
}

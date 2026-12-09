//! Search through the API router, against a real Engine: the merge across Shards, pagination,
//! what a hit carries and the refusals.
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;

const COLLECTIONS: &str = "/v1/tenants/default/collections";
const DOCUMENTS: u64 = 60;

/// A Server whose Packs seal, and whose Segments are built from them, within a moment.
fn open(dir: &Path) -> (Arc<Coordinator>, Router) {
    open_with(dir, |_| {})
}

fn open_with(dir: &Path, edit: impl FnOnce(&mut Config)) -> (Arc<Coordinator>, Router) {
    let mut config = config(dir);
    config.engine.log.seal_age = Duration::from_millis(100);
    config.engine.log.maintenance_interval = Duration::from_millis(50);
    edit(&mut config);
    common::open(&config)
}

fn search_path(collection: &str) -> String {
    format!("{COLLECTIONS}/{collection}/search")
}

/// Document `i`: its embedding's cosine distance to [`AXIS`] grows with `i`, so the nearest
/// are in `i` order whatever the Shards.
fn article(i: u64) -> Value {
    let word = if i.is_multiple_of(3) {
        "disk"
    } else {
        "memory"
    };
    json!({
        "fields": {
            "title": format!("{word} first search number {i}"),
            "body": ["one paragraph", "another"],
            "lang": if i.is_multiple_of(2) { "en" } else { "fr" },
            "year": 2000 + i,
            "author": { "name": "A. Writer" }
        },
        "vectors": { "embedding": [1.0, i as f64 * 0.125, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0] }
    })
}

const AXIS: [f64; 8] = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];

async fn ok(router: &Router, method: &str, path: &str, body: &Value) -> Value {
    let (status, answer) = call(router, method, path, &body.to_string()).await;
    assert_eq!(status, StatusCode::OK, "{method} {path} {body}: {answer}");
    answer
}

async fn search(router: &Router, collection: &str, request: &Value) -> Value {
    ok(router, "POST", &search_path(collection), request).await
}

/// The status and code of a refused search.
async fn refused(router: &Router, collection: &str, request: &Value) -> (u16, String) {
    let (status, body) = call(
        router,
        "POST",
        &search_path(collection),
        &request.to_string(),
    )
    .await;
    let code = body["error"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("{request}: {body}"));
    (status.as_u16(), code.to_owned())
}

fn pks(found: &Value) -> Vec<String> {
    let hits = found["hits"].as_array().unwrap();
    hits.iter()
        .map(|h| h["pk"].as_str().unwrap().to_owned())
        .collect()
}

/// Waits until the Segments of `collection` cover all its documents.
async fn wait_indexed(router: &Router, collection: &str) {
    let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 1000 });
    let started = Instant::now();
    while search(router, collection, &every).await["hits"]
        .as_array()
        .unwrap()
        .len()
        < DOCUMENTS as usize
    {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "waiting for {collection}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The pages of `request` at `page_size`, joined.
async fn paged(router: &Router, collection: &str, request: &Value, page_size: usize) -> Vec<Value> {
    let mut request = request.clone();
    request["page_size"] = json!(page_size);
    let mut hits = Vec::new();
    loop {
        let page = search(router, collection, &request).await;
        let got = page["hits"].as_array().unwrap();
        assert!(got.len() <= page_size, "{page}");
        hits.extend(got.iter().cloned());
        match page.get("pagination_token") {
            Some(token) => {
                assert_eq!(got.len(), page_size, "a page before the last is full");
                request["pagination_token"] = token.clone();
            }
            None => return hits,
        }
    }
}

#[test]
fn several_shards_answer_as_one_and_pages_join_into_the_whole_ranking() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        for (name, shards) in [("one", 1), ("many", 3)] {
            let mut decl = articles(shards);
            decl["name"] = json!(name);
            let (status, created) = call(&router, "POST", COLLECTIONS, &decl.to_string()).await;
            assert_eq!(status, StatusCode::CREATED, "{created}");
            for i in 0..DOCUMENTS {
                let path = format!("{COLLECTIONS}/{name}/documents/doc-{i}");
                ok(&router, "PUT", &path, &article(i)).await;
            }
        }
        wait_indexed(&router, "one").await;
        wait_indexed(&router, "many").await;

        // Over the same documents, several Shards return the same vector hits as one: the
        // nearest overall, not the best of each Shard.
        let vector = json!({ "vector": { "field": "embedding", "values": AXIS }, "top_k": 10 });
        let one = search(&router, "one", &vector).await;
        let many = search(&router, "many", &vector).await;
        let nearest: Vec<String> = (0..10).map(|i| format!("doc-{i}")).collect();
        assert_eq!(pks(&one), nearest);
        assert_eq!(pks(&many), nearest);
        assert_eq!(
            (&many["score_kind"], &many["incomplete"]),
            (&json!("rrf"), &json!(false))
        );
        let shards: Vec<&Value> = many["freshness"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| &f["shard"])
            .collect();
        assert_eq!(shards, [&json!(1), &json!(2), &json!(3)]);

        // The pages of a search joined together equal the same search without page_size.
        let text = json!({ "query": "disk search" });
        let filter = json!({ "eq": { "field": "lang", "value": "en" } });
        for (request, kind) in [
            (json!({ "text": text, "top_k": 25 }), "bm25"),
            (json!({ "vector": vector["vector"], "top_k": 25 }), "rrf"),
            (
                json!({ "text": text, "vector": vector["vector"], "top_k": 25 }),
                "rrf",
            ),
            (
                json!({ "text": text, "vector": vector["vector"], "filter": filter, "top_k": 25 }),
                "rrf",
            ),
            (json!({ "filter": filter, "top_k": 25 }), "unscored"),
        ] {
            let whole = search(&router, "many", &request).await;
            assert_eq!(whole["score_kind"], kind, "{request}");
            assert_eq!(whole.get("pagination_token"), None);
            let hits = whole["hits"].as_array().unwrap();
            assert_eq!(hits.len(), 25, "{request}");
            for page_size in [1, 7, 25, 100] {
                assert_eq!(
                    &paged(&router, "many", &request, page_size).await,
                    hits,
                    "{request} by {page_size}"
                );
            }
        }
        // A filter alone takes an equal share of each Shard, one from each in turn, as far as
        // each has matches: how many each holds depends on the routing (BLAKE3 of the
        // Collection id, new each run), so the shares are judged against what each holds.
        let shares = |top_k: usize| {
            let request = json!({ "filter": filter, "top_k": top_k });
            let router = router.clone();
            async move {
                let mut of_shard = [0usize; 3];
                for hit in search(&router, "many", &request).await["hits"]
                    .as_array()
                    .unwrap()
                {
                    assert_eq!(hit["fields"]["lang"], "en");
                    of_shard[hit["shard"].as_u64().unwrap() as usize - 1] += 1;
                }
                of_shard
            }
        };
        let held = shares(1000).await;
        assert_eq!(
            held.iter().sum::<usize>(),
            DOCUMENTS as usize / 2,
            "every match, {held:?}"
        );
        let (mut want, mut taken) = ([0usize; 3], 0);
        'deal: loop {
            for s in 0..3 {
                if taken == 9 {
                    break 'deal;
                }
                if want[s] < held[s] {
                    (want[s], taken) = (want[s] + 1, taken + 1);
                }
            }
        }
        assert_eq!(shares(9).await, want, "held {held:?}");

        // A token sent with other parameters, or not issued at all, is refused.
        let first = json!({ "text": text, "top_k": 25, "page_size": 5 });
        let token = search(&router, "many", &first).await["pagination_token"].clone();
        let invalid = (400, "invalid_request".to_string());
        for (member, other) in [
            ("top_k", json!(24)),
            ("page_size", json!(6)),
            ("return_fields", json!([])),
        ] {
            let mut changed = first.clone();
            changed[member] = other;
            changed["pagination_token"] = token.clone();
            assert_eq!(
                refused(&router, "many", &changed).await,
                invalid,
                "{member}"
            );
        }
        let mut elsewhere = first.clone();
        elsewhere["pagination_token"] = token.clone();
        assert_eq!(
            refused(&router, "one", &elsewhere).await,
            invalid,
            "another Collection"
        );
        for forged in [json!("nope"), json!("0".repeat(40)), json!(1)] {
            let mut sent = first.clone();
            sent["pagination_token"] = forged.clone();
            assert_eq!(refused(&router, "many", &sent).await, invalid, "{forged}");
        }
    });
}

/// A search holds one turn whatever its Shards, its Shard searches on the rerank readers
/// inside it (thoth-ng-eili): on one searching core and one reader, concurrent searches of
/// four Shards, whose hybrid clauses fan out on that reader again, all finish, and answer as
/// the same search alone does, and as one Shard does.
#[test]
fn concurrent_searches_of_several_shards_on_one_core_and_one_reader_all_finish() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open_with(dir.path(), |config| {
        config.engine.cpu.max_searching_cores = 1;
        config.engine.cpu.rerank_readers = 1;
        config.server.max_searches_in_flight = 32;
    });
    rt.block_on(async {
        for (name, shards) in [("one", 1), ("many", 4)] {
            let mut decl = articles(shards);
            decl["name"] = json!(name);
            let (status, created) = call(&router, "POST", COLLECTIONS, &decl.to_string()).await;
            assert_eq!(status, StatusCode::CREATED, "{created}");
            for i in 0..DOCUMENTS {
                let path = format!("{COLLECTIONS}/{name}/documents/doc-{i}");
                ok(&router, "PUT", &path, &article(i)).await;
            }
        }
        wait_indexed(&router, "one").await;
        wait_indexed(&router, "many").await;
        let vector = json!({ "field": "embedding", "values": AXIS });
        let text = json!({ "query": "disk search" });
        let filter = json!({ "eq": { "field": "lang", "value": "en" } });
        let requests = [
            json!({ "vector": vector, "top_k": 10 }),
            json!({ "text": text, "top_k": 25 }),
            json!({ "text": text, "vector": vector, "top_k": 25 }),
            json!({ "text": text, "vector": vector, "filter": filter, "top_k": 25 }),
            json!({ "filter": filter, "top_k": 25 }),
        ];
        let one = search(&router, "one", &requests[0]).await;
        assert_eq!(pks(&search(&router, "many", &requests[0]).await), pks(&one));
        let mut alone = Vec::new();
        for request in &requests {
            alone.push(pks(&search(&router, "many", request).await));
        }
        let mut searches = tokio::task::JoinSet::new();
        for round in 0..4 {
            for (at, request) in requests.iter().enumerate() {
                let (router, request) = (router.clone(), request.clone());
                searches.spawn(async move {
                    (at, round, pks(&search(&router, "many", &request).await))
                });
            }
        }
        let started = Instant::now();
        while let Some(done) = searches.join_next().await {
            let (at, round, got) = done.unwrap();
            assert_eq!(got, alone[at], "{} in round {round}", requests[at]);
        }
        assert!(started.elapsed() < Duration::from_secs(60), "they finished");
    });
}

#[test]
fn a_hit_carries_the_fields_and_vectors_asked_for_and_bad_searches_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        let (status, _) = call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED);
        for i in 0..DOCUMENTS {
            ok(&router, "PUT", &format!("{COLLECTIONS}/articles/documents/doc-{i}"), &article(i)).await;
        }
        wait_indexed(&router, "articles").await;
        let nearest = json!({ "field": "embedding", "values": AXIS });

        // All fields and no vectors by default; the ones named otherwise.
        let hit = |found: Value| found["hits"][0].clone();
        let default = hit(search(&router, "articles", &json!({ "vector": nearest, "top_k": 1 })).await);
        assert_eq!(default["pk"], "doc-0");
        assert_eq!(default["fields"], article(0)["fields"]);
        assert_eq!(default.get("vectors"), None);
        let some = json!({ "vector": nearest, "top_k": 1, "return_fields": ["title"], "return_vectors": ["embedding"] });
        let some = hit(search(&router, "articles", &some).await);
        assert_eq!(some["fields"], json!({ "title": article(0)["fields"]["title"] }));
        assert_eq!(some["vectors"], article(0)["vectors"]);
        let none = json!({ "vector": nearest, "top_k": 1, "return_fields": [], "return_vectors": [] });
        let none = hit(search(&router, "articles", &none).await);
        assert_eq!((&none["fields"], &none["vectors"]), (&json!({}), &json!({})));
        // Every hit alike, whichever Shard holds it: spread, some are fetched from another Node,
        // which leaves the vectors out unless they are asked for (thoth-ng-yyyx.74).
        for vectors in [json!(null), json!(["embedding"])] {
            let all = json!({ "vector": nearest, "top_k": DOCUMENTS, "return_vectors": vectors });
            let all = search(&router, "articles", &all).await;
            let hits = all["hits"].as_array().unwrap();
            assert_eq!(hits.len(), DOCUMENTS as usize);
            for hit in hits {
                let i: u64 = hit["pk"].as_str().unwrap()["doc-".len()..].parse().unwrap();
                let want = (!vectors.is_null()).then(|| article(i)["vectors"].clone());
                assert_eq!(hit.get("vectors"), want.as_ref(), "{hit}");
            }
        }
        // A vector in base64 of 16-bit floats searches as the same array.
        let base64 = json!({ "field": "embedding", "values": "ADwAAAAAAAAAAAAAAAAAAA==" });
        let by_base64 = search(&router, "articles", &json!({ "vector": base64, "top_k": 5 })).await;
        let by_array = search(&router, "articles", &json!({ "vector": nearest, "top_k": 5 })).await;
        assert_eq!(by_base64["hits"], by_array["hits"]);
        // A probe width of the request's own, the widest `vector.max_nprobe` allows (thoth-ng-iji2).
        let probed = json!({ "field": "embedding", "values": AXIS, "nprobe": 512 });
        let probed = search(&router, "articles", &json!({ "vector": probed, "top_k": 5 })).await;
        assert_eq!(probed["hits"], by_array["hits"]);
        // Text in the fields named, with boosts.
        let titled = json!({ "text": { "query": "disk", "fields": [{ "field": "title", "boost": 2.0 }, { "field": "body" }] }, "top_k": 100 });
        let titled = search(&router, "articles", &titled).await;
        assert_eq!(titled["score_kind"], "bm25");
        assert_eq!(pks(&titled).len(), DOCUMENTS.div_ceil(3) as usize);

        let invalid = (400, "invalid_request".to_string());
        let not_indexed = (400, "not_indexed".to_string());
        for (request, expected) in [
            (json!({ "top_k": 10001 }), &invalid),
            (json!({ "top_k": 10, "page_size": 0 }), &invalid),
            (json!({ "top_k": -1 }), &invalid),
            (json!({}), &invalid),
            (json!({ "top_k": 10, "nope": 1 }), &invalid),
            (json!({ "text": { "query": "x", "fields": [{ "field": "nope" }] }, "top_k": 10 }), &invalid),
            (json!({ "text": { "query": "x", "fields": [{ "field": "title", "boost": 0 }] }, "top_k": 10 }), &invalid),
            (json!({ "text": { "query": "x", "fields": [{ "field": "lang" }] }, "top_k": 10 }), &not_indexed),
            (json!({ "vector": { "field": "title", "values": AXIS }, "top_k": 10 }), &not_indexed),
            (json!({ "vector": { "field": "embedding", "values": [1.0] }, "top_k": 10 }), &invalid),
            (json!({ "vector": { "field": "embedding", "values": AXIS, "nprobe": 0 }, "top_k": 10 }), &invalid),
            (json!({ "vector": { "field": "embedding", "values": AXIS, "nprobe": 513 }, "top_k": 10 }), &invalid),
            (json!({ "vector": { "field": "embedding", "values": AXIS, "nprobe": -1 }, "top_k": 10 }), &invalid),
            (json!({ "filter": { "eq": { "field": "author", "value": "x" } }, "top_k": 10 }), &not_indexed),
            (json!({ "filter": { "eq": { "field": "nope", "value": "x" } }, "top_k": 10 }), &invalid),
            (json!({ "filter": { "all": true }, "top_k": 10 }), &invalid),
            (json!({ "top_k": 10, "return_fields": ["embedding"] }), &invalid),
            (json!({ "top_k": 10, "return_vectors": ["title"] }), &invalid),
            (json!({ "top_k": 10, "return_fields": ["nope"] }), &invalid),
        ] {
            assert_eq!(&refused(&router, "articles", &request).await, expected, "{request}");
        }
        let missing = refused(&router, "nope", &json!({ "top_k": 1 })).await;
        assert_eq!(missing, (404, "not_found".to_string()));

        // A vector field an alter declares is searchable at once, without a restart.
        let alter = json!({ "put_fields": { "flat": { "vector": { "dims": 2, "metric": "l2" } } } });
        ok(&router, "PATCH", &format!("{COLLECTIONS}/articles"), &alter).await;
        let flat = json!({ "vectors": { "flat": [3.0, 4.0] } });
        ok(&router, "PUT", &format!("{COLLECTIONS}/articles/documents/flat"), &flat).await;
        let near = json!({ "vector": { "field": "flat", "values": [3.0, 4.0] }, "top_k": 1 });
        let started = Instant::now();
        while pks(&search(&router, "articles", &near).await) != ["flat"] {
            assert!(started.elapsed() < Duration::from_secs(60), "waiting for `flat`");
            std::thread::sleep(Duration::from_millis(20));
        }
    });
}

#[test]
fn an_empty_search_returns_random_live_documents_and_its_pages_repeat_none() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        let (status, _) = call(&router, "POST", COLLECTIONS, &articles(3).to_string()).await;
        assert_eq!(status, StatusCode::CREATED);
        let document = |i: u64| format!("{COLLECTIONS}/articles/documents/doc-{i}");
        for i in 0..DOCUMENTS {
            ok(&router, "PUT", &document(i), &article(i)).await;
        }
        let deleted: Vec<String> = (0..DOCUMENTS)
            .step_by(4)
            .map(|i| format!("doc-{i}"))
            .collect();
        for i in (0..DOCUMENTS).step_by(4) {
            ok(&router, "DELETE", &document(i), &Value::Null).await;
        }
        // Until the Segments cover the documents and the deletes are applied. The set, not its
        // size: while both catch up, unindexed live documents and unapplied deletes can match
        // in number. And each Shard's visibility caught up with its log: until then a deleted
        // document whose Put was compacted away still ranks, though no fetch finds it, so a
        // search ranks it and returns a hit short (thoth-ng-yyyx.133).
        let every = json!({ "filter": { "range": { "field": "year", "gte": 0 } }, "top_k": 1000 });
        let mut live: Vec<String> = (0..DOCUMENTS).map(|i| format!("doc-{i}")).collect();
        live.retain(|pk| !deleted.contains(pk));
        live.sort();
        let sorted = |mut pks: Vec<String>| {
            pks.sort();
            pks
        };
        let visible = |found: &Value| {
            let mut shards = found["freshness"].as_array().unwrap().iter();
            shards.all(|s| s["visibility_seq"].as_u64() >= s["committed_seq"].as_u64())
        };
        let started = Instant::now();
        loop {
            let found = search(&router, "articles", &every).await;
            if visible(&found) && sorted(pks(&found)) == live {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "waiting for the deletes: {}",
                found["freshness"]
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        // Live documents, none twice, an equal share of each Shard, unscored.
        let empty = json!({ "top_k": 12 });
        let first = search(&router, "articles", &empty).await;
        assert_eq!(first["score_kind"], "unscored");
        let mut of_shard = [0; 3];
        for hit in first["hits"].as_array().unwrap() {
            assert_eq!(hit["score"], 0.0);
            of_shard[hit["shard"].as_u64().unwrap() as usize - 1] += 1;
        }
        assert_eq!(of_shard, [4, 4, 4]);
        let sets: Vec<Vec<String>> = {
            let mut sets = vec![pks(&first)];
            for _ in 0..4 {
                sets.push(pks(&search(&router, "articles", &empty).await));
            }
            sets
        };
        for set in &sets {
            let mut distinct = set.clone();
            distinct.sort();
            distinct.dedup();
            assert_eq!(distinct.len(), 12, "{set:?}");
            assert!(set.iter().all(|pk| !deleted.contains(pk)), "{set:?}");
        }
        // Two empty searches return different sets (five equal ones: 1 in 10^40 or so).
        let mut sorted: Vec<Vec<String>> = (sets.iter().cloned())
            .map(|mut s| {
                s.sort();
                s
            })
            .collect();
        sorted.dedup();
        assert!(sorted.len() > 1, "{sets:?}");

        // The pages of one empty search, joined, hold every live document once.
        let joined = paged(&router, "articles", &json!({ "top_k": 1000 }), 7).await;
        let mut pks: Vec<&str> = joined.iter().map(|h| h["pk"].as_str().unwrap()).collect();
        pks.sort_unstable();
        pks.dedup();
        assert_eq!(joined.len(), live.len());
        assert_eq!(pks, live);
    });
}

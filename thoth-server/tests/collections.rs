//! Create, get and list Collections through the API router, against a real Engine.
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fs::RealFs;
use thoth_server::catalog::shard_ranges;
use thoth_server::coordinator::Coordinator;
use thoth_server::http;

const COLLECTIONS: &str = "/v1/tenants/default/collections";

#[test]
fn a_method_a_path_does_not_serve_is_405_with_allow_and_an_encoded_body_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_coordinator, router) = open(dir.path());
    runtime().block_on(async {
        let (status, _) = call(&router, "POST", COLLECTIONS, &articles(1).to_string()).await;
        assert_eq!(status, StatusCode::CREATED);
        for (method, path, allow) in [
            ("PUT", COLLECTIONS.to_owned(), "POST,GET,HEAD"),
            (
                "POST",
                format!("{COLLECTIONS}/articles"),
                "GET,HEAD,PATCH,DELETE",
            ),
            ("PATCH", document("doc-1"), "PUT,GET,HEAD,DELETE"),
        ] {
            let (status, headers, answer) = send(&router, method, &path, &[], "").await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
            assert_eq!(answer["error"]["code"], "method_not_allowed");
            assert_eq!(headers["allow"], allow, "{method} {path}");
        }

        let put = article(1).to_string();
        for coding in ["gzip", "br", "identity, gzip"] {
            let encoded = [("content-encoding", coding)];
            let (status, refused) =
                call_with(&router, "PUT", &document("doc-1"), &encoded, &put).await;
            assert_eq!(
                (status, &refused["error"]["code"]),
                (StatusCode::BAD_REQUEST, &json!("invalid_request")),
                "{coding}"
            );
        }
        let (status, _) = call(&router, "GET", &document("doc-1"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "nothing was written");
        let identity = [("content-encoding", "Identity")];
        let (status, answer) = call_with(&router, "PUT", &document("doc-1"), &identity, &put).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
    });
}

fn open(dir: &Path) -> (Arc<Coordinator>, Router) {
    let coordinator = Arc::new(Coordinator::open(Arc::new(RealFs), &config(dir)).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    (coordinator, router)
}

#[test]
fn a_collection_of_several_shards_is_created_read_back_listed_and_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (coordinator, router) = open(dir.path());
    let created = rt.block_on(async {
        let (status, created) = call(&router, "POST", COLLECTIONS, &articles(3).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        assert_eq!(created["name"], "articles");
        assert_eq!(created["state"], "active");
        assert_eq!(created["shards"], 3);
        assert_eq!(created["version"], 1);
        let id: uuid::Uuid = created["id"].as_str().unwrap().parse().unwrap();
        assert_eq!(id.get_version_num(), 7);
        let fields = &created["fields"];
        // `{}` is the Analyzer's English default; every definition is on every Shard.
        assert_eq!(fields["title"]["text"]["stemmer"], "english");
        assert_eq!(fields["body"]["text"]["stemmer"], Value::Null);
        assert_eq!(
            fields["lang"],
            json!({ "filter": true, "index_state": "active" })
        );
        assert_eq!(
            fields["embedding"],
            json!({ "vector": { "dims": 8, "metric": "cosine" }, "index_state": "active" })
        );
        for indexed in ["title", "body", "year"] {
            assert_eq!(fields[indexed]["index_state"], "active", "{indexed}");
        }
        assert_eq!(fields["author"], json!({}), "stored, not indexed");

        let (status, got) = call(&router, "GET", &format!("{COLLECTIONS}/articles"), "").await;
        assert_eq!((status, &got), (StatusCode::OK, &created));
        let (status, notes) = call(&router, "POST", COLLECTIONS, r#"{"name":"notes"}"#).await;
        assert_eq!(status, StatusCode::CREATED, "{notes}");
        assert_eq!(
            (&notes["shards"], &notes["version"]),
            (&json!(1), &json!(2))
        );
        let (status, listed) = call(&router, "GET", COLLECTIONS, "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listed, json!({ "collections": [created, notes] }));
        created
    });
    // The hash range of each Shard is recorded at creation, and its Placement: the one Node.
    let catalog = coordinator.catalog();
    let mut shards = shard_ranges(3);
    let node = *catalog.nodes.keys().next().unwrap();
    shards.iter_mut().for_each(|s| s.place(node));
    assert_eq!(catalog.collections[0].shards, shards);
    let root = (dir.path().join("collections")).join(created["id"].as_str().unwrap());
    for shard in ["shard-1", "shard-2", "shard-3"] {
        assert!(root.join(shard).is_dir(), "{shard}");
    }
    drop((coordinator, router));

    let (coordinator, router) = open(dir.path());
    assert_eq!(coordinator.not_open(), []);
    assert_eq!(coordinator.catalog(), catalog);
    rt.block_on(async {
        let (status, got) = call(&router, "GET", &format!("{COLLECTIONS}/articles"), "").await;
        assert_eq!((status, &got), (StatusCode::OK, &created));
        let (_, listed) = call(&router, "GET", COLLECTIONS, "").await;
        assert_eq!(listed["collections"].as_array().unwrap().len(), 2);
        // The same declaration again is the existing Collection, after a restart too.
        let (status, again) = call(&router, "POST", COLLECTIONS, &articles(3).to_string()).await;
        assert_eq!((status, &again), (StatusCode::CREATED, &created));
    });
}

#[test]
fn create_get_and_list_refuse_with_the_one_error_shape() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (_coordinator, router) = open(dir.path());
    rt.block_on(async {
        let refused = |method: &'static str, path: String, body: String| {
            let router = router.clone();
            async move {
                let (status, body) = call(&router, method, &path, &body).await;
                let error = &body["error"];
                assert!(error["message"].is_string(), "{path}: {body}");
                (status.as_u16(), error["code"].as_str().unwrap().to_owned())
            }
        };
        let create = |body: Value| refused("POST", COLLECTIONS.into(), body.to_string());
        let invalid = (400, "invalid_request".to_string());
        for bad in [
            json!({ "name": "Articles" }),
            json!({ "name": "x".repeat(64) }),
            json!({ "name": "a", "shards": 0 }),
            json!({ "name": "a", "shards": 5 }),
            // An unknown field; `replicas` is known from 0.0.4, 0 refused.
            json!({ "name": "a", "copies": 2 }),
            json!({ "name": "a", "replicas": 0 }),
            json!({ "name": "a", "fields": { "_id": {} } }),
            json!({ "name": "a", "fields": { "": {} } }),
            json!({ "name": "a", "fields": { "x".repeat(257): {} } }),
            json!({ "name": "a", "fields": { "f": { "keyword": true } } }),
            json!({ "name": "a", "fields": { "f": { "text": { "stemmer": "klingon" } } } }),
            json!({ "name": "a", "fields": { "v": { "vector": { "dims": 0, "metric": "l2" } } } }),
            json!({ "name": "a", "fields": { "v": { "vector": { "dims": 4, "metric": "hamming" } } } }),
            json!({ "name": "a", "fields": { "v": { "filter": true, "vector": { "dims": 4, "metric": "l2" } } } }),
        ] {
            assert_eq!(create(bad.clone()).await, invalid, "{bad}");
        }
        assert_eq!(refused("POST", COLLECTIONS.into(), "{not json".into()).await, invalid);
        let huge = json!({ "name": "a", "fields": { "f": { "text": { "stop_words": ["x".repeat(3 << 20)] } } } });
        assert_eq!(create(huge).await, (413, "too_large".into()));
        let (_, listed) = call(&router, "GET", COLLECTIONS, "").await;
        assert_eq!(listed, json!({ "collections": [] }), "a refused create changes nothing");

        let not_found = (404, "not_found".to_string());
        let elsewhere = "/v1/tenants/acme/collections";
        assert_eq!(refused("POST", elsewhere.into(), r#"{"name":"a"}"#.into()).await, not_found);
        assert_eq!(refused("GET", elsewhere.into(), String::new()).await, not_found);
        assert_eq!(refused("GET", format!("{elsewhere}/a"), String::new()).await, not_found);
        assert_eq!(refused("GET", format!("{COLLECTIONS}/a"), String::new()).await, not_found);
        assert_eq!(refused("GET", "/v2/nothing".into(), String::new()).await, not_found);

        // A name that exists: the same declaration, however it is spelled, is the existing
        // Collection; another declaration is refused.
        let (status, first) = call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED);
        let mut spelled = articles(2);
        spelled["fields"]["title"]["text"] = json!({ "lowercase": true, "stemmer": "english" });
        spelled["fields"]["author"] = json!({ "filter": false });
        let (status, same) = call(&router, "POST", COLLECTIONS, &spelled.to_string()).await;
        assert_eq!((status, &same), (StatusCode::CREATED, &first));
        let exists = (409, "collection_exists".to_string());
        assert_eq!(create(articles(3)).await, exists);
        let mut other = articles(2);
        other["fields"]["author"] = json!({ "filter": true });
        assert_eq!(create(other).await, exists);

        // The Tenant's limit, 2 in these tests.
        assert_eq!(call(&router, "POST", COLLECTIONS, r#"{"name":"b"}"#).await.0, StatusCode::CREATED);
        assert_eq!(create(json!({ "name": "c" })).await, (409, "collection_limit".into()));
        let (status, _) = call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "an existing Collection is still returned at the limit");
    });
}

#[test]
fn a_data_directory_of_before_keeps_its_collections_and_is_converted_once() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (coordinator, router) = open(dir.path());
    let created = rt.block_on(async {
        let (status, created) = call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        ok(&router, "PUT", &document("doc-1"), &article(1)).await;
        created
    });
    let catalog = coordinator.catalog();
    drop((coordinator, router));
    // What a Server of before left for the same Collections: no Raft state, and its catalog
    // as a file, its CRC-32C on a line then its JSON. `raft-committed` is left: it names an
    // entry of no log here, as after a join by a release that knew no such file, and the start
    // applies no log through it (RG5).
    for name in ["node-id", "raft-log", "raft-snapshot"] {
        let _ = std::fs::remove_file(dir.path().join(name));
    }
    // Nor Nodes, nor Placements.
    let mut before = (*catalog).clone();
    for s in before.collections.iter_mut().flat_map(|c| &mut c.shards) {
        (s.placement, s.primary_replica, s.in_sync) = Default::default();
    }
    let mut json = serde_json::to_value(&before).unwrap();
    json.as_object_mut().unwrap().remove("nodes");
    let json = serde_json::to_vec(&json).unwrap();
    let mut file = format!("{:08x}\n", crc32c::crc32c(&json)).into_bytes();
    file.extend_from_slice(&json);
    std::fs::write(dir.path().join("catalog-000001"), file).unwrap();

    let (coordinator, router) = open(dir.path());
    assert_eq!(coordinator.not_open(), []);
    // Its Collections, placed on the Node the conversion records.
    let mut placed = catalog.collections.clone();
    for s in placed.iter_mut().flat_map(|c| &mut c.shards) {
        s.place(coordinator.node_id());
    }
    assert_eq!(coordinator.catalog().collections, placed);
    assert!(!dir.path().join("catalog-000001").exists());
    rt.block_on(async {
        let articles = format!("{COLLECTIONS}/articles");
        assert_eq!(ok(&router, "GET", &articles, &Value::Null).await, created);
        let got = ok(&router, "GET", &document("doc-1"), &Value::Null).await;
        assert_eq!(got["fields"]["title"], article(1)["fields"]["title"]);
        let (status, notes) = call(&router, "POST", COLLECTIONS, r#"{"name":"notes"}"#).await;
        assert_eq!(
            (status, &notes["version"]),
            (StatusCode::CREATED, &json!(2))
        );
    });
    drop((coordinator, router));
    // Once: the next start applies the log and finds no catalog file to convert.
    let (coordinator, _router) = open(dir.path());
    let catalog = coordinator.catalog();
    let names: Vec<&str> = catalog
        .collections
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(
        (catalog.version, &names[..]),
        (2, &["articles", "notes"][..])
    );
}

/// Copies the files under `from` to `to`, directories included.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let target = to.join(path.file_name().unwrap());
        match path.is_dir() {
            true => copy_dir(&path, &target),
            false => drop(std::fs::copy(&path, &target).unwrap()),
        }
    }
}

/// A data directory the published v0.0.1 image wrote (`tests/fixtures/v0.0.1`): the README's
/// Collection and its two documents, found by get and by search once it is converted. On a
/// copy, as the conversion removes the `catalog-*` file.
#[test]
fn a_data_directory_v0_0_1_wrote_opens_with_its_collection_and_documents() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v0.0.1/data");
    copy_dir(&fixture, dir.path());
    let (coordinator, router) = open(dir.path());
    assert_eq!(coordinator.not_open(), []);
    assert!(!dir.path().join("catalog-000001").exists(), "converted");
    runtime().block_on(async {
        let articles = format!("{COLLECTIONS}/articles");
        let got = ok(&router, "GET", &articles, &Value::Null).await;
        assert_eq!(got["id"], "01a2571c-1034-7586-a2a1-a8bb6f080fce");
        assert_eq!(
            got["fields"]["embedding"]["vector"],
            json!({ "dims": 4, "metric": "cosine" })
        );
        for (pk, title, lang) in [
            ("a1", "Disk-first search engines", "en"),
            ("a2", "Moteurs de recherche hybrides", "fr"),
        ] {
            let doc = ok(&router, "GET", &document(pk), &Value::Null).await;
            assert_eq!(
                doc["fields"],
                json!({ "title": title, "lang": lang }),
                "{pk}"
            );
        }
        // The README's search, and one finding the other document by its text alone.
        let search = format!("{articles}/search");
        for (query, found) in [
            (
                json!({
                    "text": { "query": "disk search" },
                    "vector": { "field": "embedding", "values": [0.8, 0.2, 0.0, 0.1] },
                    "filter": { "eq": { "field": "lang", "value": "en" } },
                    "top_k": 10
                }),
                "a1",
            ),
            (json!({ "text": { "query": "moteurs" }, "top_k": 10 }), "a2"),
        ] {
            let answer = ok(&router, "POST", &search, &query).await;
            let hits = answer["hits"].as_array().unwrap();
            let pks: Vec<&Value> = hits.iter().map(|h| &h["pk"]).collect();
            assert_eq!(pks, [found], "{query}: {answer}");
        }
    });
}

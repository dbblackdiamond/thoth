//! Alter Collection through the API router, against a real Engine: fields declared, declared
//! anew and dropped, the three rules of what an alter may do, and power cuts during one.
//! (That a new definition is backfilled over stored documents is tested beside the
//! coordinator, which can search a Shard: `src/coordinator/alter.rs`.)
mod common;
use axum::http::StatusCode;
use axum::Router;
use common::*;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_server::coordinator::{CollectionInfo, Coordinator};
use thoth_server::http;

const ARTICLES: &str = "/v1/tenants/default/collections/articles";

fn open(dir: &Path) -> (Arc<Coordinator>, Router) {
    let coordinator = Arc::new(Coordinator::open(Arc::new(RealFs), &config(dir)).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    (coordinator, router)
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

/// The status and code of a refused call.
async fn refused(router: &Router, method: &str, path: &str, body: &str) -> (u16, String) {
    let (status, body) = call(router, method, path, body).await;
    assert!(body["error"]["message"].is_string(), "{path}: {body}");
    let code = body["error"]["code"].as_str().unwrap().to_owned();
    (status.as_u16(), code)
}

#[test]
fn an_alter_declares_and_drops_fields_and_the_document_calls_follow_it() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let (coordinator, router) = open(dir.path());
    let document = |pk: &str| format!("{ARTICLES}/documents/{pk}");
    let altered = rt.block_on(async {
        let collections = "/v1/tenants/default/collections";
        let (status, created) = call(&router, "POST", collections, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        let first = json!({
            "fields": { "title": "Disk-first", "lang": "en", "author": { "name": "A. Writer" } },
            "vectors": { "embedding": [0.5, -1.0, 0.25, 2.0, 0.0, 1.5, -0.125, 1.0] }
        });
        ok(&router, "PUT", &document("first"), &first).await;

        // A new text field, a new vector field, a stored field that gains a filter
        // definition, a text field that loses its definition, and a dropped field.
        let alter = json!({
            "put_fields": {
                "summary": { "text": {} },
                "cover": { "vector": { "dims": 4, "metric": "l2" } },
                "author": { "filter": true },
                "body": {}
            },
            "drop_fields": ["lang"]
        });
        let altered = ok(&router, "PATCH", ARTICLES, &alter).await;
        // The alter, then the Catalog change that activates its definitions: the Shards hold
        // no Segment, so the Node reports them Active at once.
        assert_eq!(altered["version"], 3);
        assert_eq!((&altered["id"], &altered["shards"]), (&created["id"], &json!(2)));
        let fields = altered["fields"].as_object().unwrap();
        let names: Vec<&str> = fields.keys().map(String::as_str).collect();
        assert_eq!(
            names,
            ["author", "body", "cover", "embedding", "summary", "title", "year"]
        );
        assert_eq!(fields["body"], json!({}), "stored, not indexed");
        assert_eq!(fields["author"]["filter"], true);
        assert_eq!(fields["cover"]["vector"], json!({ "dims": 4, "metric": "l2" }));
        for indexed in ["author", "cover", "embedding", "summary", "title", "year"] {
            assert!(fields[indexed]["index_state"].is_string(), "{indexed}");
        }
        assert_eq!(ok(&router, "GET", ARTICLES, &Value::Null).await["fields"], altered["fields"]);

        // The stored document keeps its bytes, and a get stops returning the dropped field.
        // Its `author` does not fit the new filter definition: stored documents are not
        // checked.
        let got = ok(&router, "GET", &document("first"), &Value::Null).await;
        assert_eq!(
            got["fields"],
            json!({ "title": "Disk-first", "author": { "name": "A. Writer" } })
        );
        // Documents written from now on are checked against the new declaration.
        let invalid = (400, "invalid_request".to_string());
        for unfit in [
            json!({ "fields": { "lang": "en" } }),
            json!({ "fields": { "author": { "name": "A. Writer" } } }),
            json!({ "vectors": { "cover": [1, 2, 3] } }),
        ] {
            let (path, body) = (document("second"), unfit.to_string());
            assert_eq!(refused(&router, "PUT", &path, &body).await, invalid, "{unfit}");
        }
        let second = json!({
            "fields": { "summary": "short", "author": ["A. Writer", 7], "body": { "any": [1] } },
            "vectors": { "cover": [1, 2, 3, 4] }
        });
        ok(&router, "PUT", &document("second"), &second).await;
        let path = format!("{}?vectors=true", document("second"));
        let got = ok(&router, "GET", &path, &Value::Null).await;
        assert_eq!(
            (&got["fields"], &got["vectors"]),
            (&second["fields"], &json!({ "cover": [1.0, 2.0, 3.0, 4.0] }))
        );

        // The three rules, and what an alter cannot say. A refused alter changes nothing.
        let alter = |body: Value| {
            let router = router.clone();
            async move { refused(&router, "PATCH", ARTICLES, &body.to_string()).await }
        };
        let field_dropped = (409, "field_dropped".to_string());
        assert_eq!(alter(json!({ "put_fields": { "lang": {} } })).await, field_dropped);
        let both = json!({ "put_fields": { "lang": { "filter": true }, "extra": {} } });
        assert_eq!(alter(both).await, field_dropped);
        let vector_fixed = (409, "vector_fixed".to_string());
        for decl in [
            json!({ "embedding": { "vector": { "dims": 16, "metric": "cosine" } } }),
            json!({ "embedding": { "vector": { "dims": 8, "metric": "l2" } } }),
            json!({ "embedding": {} }),
            json!({ "embedding": { "text": {} } }),
            json!({ "title": { "vector": { "dims": 8, "metric": "cosine" } } }),
        ] {
            assert_eq!(alter(json!({ "put_fields": decl })).await, vector_fixed, "{decl}");
        }
        for bad in [
            json!({ "drop_fields": ["never"] }),
            json!({ "put_fields": { "title": {} }, "drop_fields": ["title"] }),
            json!({ "put_fields": { "_id": {} } }),
            json!({ "put_fields": { "f": { "keyword": true } } }),
            json!({ "put_fields": { "v": { "vector": { "dims": 0, "metric": "l2" } } } }),
            json!({ "put_fields": { "v": { "filter": true, "vector": { "dims": 4, "metric": "l2" } } } }),
            json!({ "drop_fields": "title" }),
            json!({ "name": "notes" }),
            json!({ "shards": 3 }),
        ] {
            assert_eq!(alter(bad.clone()).await, invalid, "{bad}");
        }
        assert_eq!(refused(&router, "PATCH", ARTICLES, "{not json").await, invalid);
        let not_found = (404, "not_found".to_string());
        for path in [
            "/v1/tenants/default/collections/notes",
            "/v1/tenants/acme/collections/articles",
        ] {
            assert_eq!(refused(&router, "PATCH", path, "{}").await, not_found, "{path}");
        }
        // An alter that changes nothing, a retry among them, is the Collection as it is.
        for same in [
            json!({}),
            json!({ "drop_fields": ["lang"] }),
            json!({ "put_fields": { "embedding": { "vector": { "dims": 8, "metric": "cosine" } } } }),
            json!({ "put_fields": { "summary": { "text": { "lowercase": true, "stemmer": "english" } } } }),
        ] {
            assert_eq!(ok(&router, "PATCH", ARTICLES, &same).await, altered, "{same}");
        }
        altered
    });
    assert_eq!(coordinator.catalog().version, 3);
    drop((coordinator, router));

    // After a restart the Collection is as altered, and the dropped name is still taken.
    let (coordinator, router) = open(dir.path());
    assert_eq!(coordinator.not_open(), []);
    rt.block_on(async {
        assert_eq!(ok(&router, "GET", ARTICLES, &Value::Null).await, altered);
        let again = refused(&router, "PATCH", ARTICLES, r#"{"put_fields":{"lang":{}}}"#);
        assert_eq!(again.await, (409, "field_dropped".to_string()));
        let got = ok(&router, "GET", &document("first"), &Value::Null).await;
        assert!(got["fields"].get("lang").is_none(), "{got}");
    });
}

fn alter() -> thoth_server::coordinator::CollectionAlter {
    let alter = json!({
        "put_fields": { "summary": { "text": {} }, "author": { "filter": true }, "body": {} },
        "drop_fields": ["lang"]
    });
    serde_json::from_value(alter).unwrap()
}

/// Starts a Server's coordinator on `fs`, where `articles` is created if it is not there.
fn start(fs: Arc<dyn Fs>, dir: &Path) -> Arc<Coordinator> {
    let coordinator = Arc::new(Coordinator::open(fs, &config(dir)).unwrap());
    assert_eq!(coordinator.not_open(), []);
    let decl = serde_json::from_value(articles(2)).unwrap();
    let created = runtime().block_on(coordinator.create_collection("default", decl));
    assert!(
        created.is_ok() || coordinator.catalog().version > 1,
        "{created:?}"
    );
    coordinator
}

/// The Collection once altered: every definition it declares is registered on both Shards,
/// which hold no document, so each is Active at once there, and active for the Collection from
/// the Catalog change after the alter's.
fn check_altered(info: &CollectionInfo, what: &str) {
    let fields: Vec<_> = (info.fields.iter())
        .map(|(name, field)| (name.as_str(), field.index_state))
        .collect();
    let active = Some("active");
    let expected = [
        ("author", active),
        ("body", None),
        ("embedding", active),
        ("summary", active),
        ("title", active),
        ("year", active),
    ];
    assert_eq!(
        (info.version, fields.as_slice()),
        (3, &expected[..]),
        "{what}"
    );
}

/// An alter cut at the crash point `point`, hit `nth` after the Collection was created, then
/// a restart on what the cut left: the reconcile at start reaches the committed state, the
/// Collection as it was or as altered. A cut in the second catalog write, the report that
/// activates the definitions, leaves the alter done: it returns, and the reconcile at start
/// reports again.
fn cut_then_restart(point: &str, nth: u64) {
    let what = format!("{point} #{nth}");
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let coordinator = start(fault.clone(), dir.path());
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + nth);
    let cut = runtime().block_on(coordinator.alter_collection("default", "articles", alter()));
    assert!(fault.crashed(), "{what}");
    let report = point.starts_with("catalog.") && nth == 2;
    assert_eq!(cut.is_err(), !report, "{what}: {cut:?}");
    drop(coordinator);
    let fs = fault.recover();

    let coordinator = Coordinator::open(Arc::clone(&fs), &config(dir.path()))
        .unwrap_or_else(|e| panic!("{what}: restart: {e}"));
    assert_eq!(coordinator.not_open(), [], "{what}");
    let held = runtime()
        .block_on(coordinator.get_collection("default", "articles"))
        .unwrap();
    // The catalog write committed it or not; nothing in between.
    match held.version {
        1 => assert_eq!(held.fields.len(), 6, "{what}: as created"),
        _ => check_altered(&held, &what),
    }
    assert_eq!(
        held.version > 1,
        report || !point.starts_with("catalog.") || point == "catalog.dir_synced",
        "{what}"
    );
    // The same alter again applies it, or finds it applied.
    let again =
        runtime().block_on(Arc::new(coordinator).alter_collection("default", "articles", alter()));
    check_altered(
        &again.unwrap_or_else(|e| panic!("{what}: alter again: {e}")),
        &what,
    );
}

#[test]
fn an_alter_cut_at_each_write_point_is_finished_by_the_reconcile_at_the_next_start() {
    // The points of one alter, in order: the catalog write, the reconcile's field dictionary
    // write for the new name, then a manifest publish on each Shard, then the catalog write of
    // the report that activates the new definitions.
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let coordinator = start(fault.clone(), dir.path());
    let before: Vec<(String, u64)> = (fault.crash_points_seen().into_iter())
        .map(|p| (p.clone(), fault.crash_point_hits(&p)))
        .collect();
    let altered = runtime().block_on(coordinator.alter_collection("default", "articles", alter()));
    check_altered(&altered.unwrap(), "no cut");
    // A Shard's background work (a Deriver promoting a definition, say) may publish in the same
    // window, more so on a loaded machine: the alter's own writes are at least two catalog
    // writes, one field dictionary write and one publish per Shard, and only those are cut.
    let own = |point: &str| match point.split('.').next() {
        Some("manifest" | "current" | "catalog") => 2,
        _ => 1,
    };
    let mut cuts = Vec::new();
    let mut seen = Vec::new();
    for point in fault.crash_points_seen() {
        let was = before
            .iter()
            .find(|(p, _)| *p == point)
            .map_or(0, |(_, n)| *n);
        let hits = fault.crash_point_hits(&point) - was;
        seen.push((point.clone(), hits));
        cuts.extend((1..=hits.min(own(&point))).map(|nth| (point.clone(), nth)));
    }
    let hits = |point: &str| cuts.iter().filter(|(p, _)| p == point).count();
    assert_eq!(
        ["catalog.dir_synced", "fields.dir_synced", "current.renamed"].map(hits),
        [2, 1, 2],
        "two catalog writes, one field dictionary write, one publish per Shard: {seen:?}"
    );
    drop(coordinator);
    // Creating a Shard syncs its fjall keyspaces for real, about two seconds each: in parallel.
    std::thread::scope(|s| {
        for (point, nth) in &cuts {
            s.spawn(move || cut_then_restart(point, *nth));
        }
    });
}

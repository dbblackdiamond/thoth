//! Failure paths through the API router: a filesystem that fails one operation under a batch,
//! a read and a drop, the refusals at the engine's limits, and a Node out of reach, on the
//! in-memory transport and on the real one.
mod common;
use axum::http::StatusCode;
use common::network::*;
use common::*;
use serde_json::{json, Map, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_format::limits::{MAX_ACTIVE_FIELDS, MAX_VECTOR_FIELDS_PER_RECORD};
use thoth_server::coordinator::{Coordinator, Stop, IN_MEMORY_NODES};
use thoth_server::http;
use thoth_server::transport::http2::Http2;
use thoth_server::transport::{CallError, Network};

/// A Coordinator over `fs` and its API router.
fn open_on(fs: Arc<dyn Fs>, dir: &std::path::Path) -> (Arc<Coordinator>, axum::Router) {
    let coordinator = Arc::new(Coordinator::open(fs, &config(dir)).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    (coordinator, router)
}

#[test]
fn a_batch_part_whose_shard_fails_reports_each_shards_outcome_and_the_server_stops() {
    let dir = tempfile::tempdir().unwrap();
    let telemetry = global_telemetry();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let (coordinator, router) = open_on(fault.clone(), dir.path());
    let rt = runtime();
    rt.block_on(async {
        let (status, created) = call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED);
        let id = created["id"].as_str().unwrap();
        let open = |shard_id| shard_open(telemetry, id, shard_id);
        assert_eq!((open(1), open(2)), (Some(1.0), Some(1.0)));
        // Enough documents that both Shards get a part.
        let documents: Vec<Value> = (0..16).map(batch_article).collect();
        let body = json!({ "documents": documents }).to_string();
        // The next append fails: the first part to reach its log fails its Shard.
        fault.fail_at(OpKind::Append, fault.op_count(OpKind::Append) + 1);
        let batch = format!("{COLLECTIONS}/articles/documents");
        let (status, answer) = call(&router, "POST", &batch, &body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["error"]["code"], "shard_unavailable");
        let shards = answer["shards"].as_array().unwrap();
        assert_eq!(shards.len(), 2, "{answer}");
        let failed: Vec<&Value> = shards.iter().filter(|s| s.get("error").is_some()).collect();
        assert_eq!(failed.len(), 1, "{answer}");
        assert_eq!(failed[0]["error"]["code"], "shard_unavailable");
        let committed = shards.iter().find(|s| s.get("error").is_none()).unwrap();
        assert!(committed["first_seq"].as_u64().is_some(), "{answer}");
        let parts: u64 = shards
            .iter()
            .map(|s| s["documents"].as_u64().unwrap())
            .sum();
        assert_eq!(parts, 16);

        // The failed Shard takes the Server out of readiness and stops it.
        assert_eq!(coordinator.stopping(), Some(Stop::ShardFailed));
        let not_open = coordinator.not_open();
        assert_eq!(not_open.len(), 1, "{not_open:?}");
        let failed_shard = failed[0]["shard"].as_u64().unwrap() as u32;
        assert_eq!(not_open[0].shard, failed_shard);
        assert_eq!(open(failed_shard), Some(0.0));
        assert_eq!(open(3 - failed_shard), Some(1.0), "the other Shard serves");
        let (status, _) = call(&router, "GET", &document("doc-0"), "").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    });
}

#[test]
fn a_node_out_of_reach_is_answered_503_as_an_unavailable_shard_and_the_server_serves_on() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.server.shard_ops_through_transport = true;
    let coordinator = Arc::new(Coordinator::open(unsynced_fs(), &config).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    let network = Arc::clone(coordinator.in_memory_network().unwrap());
    let collection = format!("{COLLECTIONS}/articles");
    runtime().block_on(async {
        let (status, _) = call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED);
        ok(&router, "PUT", &document("doc-1"), &article(1)).await;
        let [coordinator_node, shards_node] = IN_MEMORY_NODES;
        network.partition(coordinator_node, shards_node);
        let batch = json!({ "documents": [batch_article(2), batch_article(3)] });
        let search = json!({ "text": { "query": "search" }, "top_k": 10 });
        let filter = json!({ "filter": { "all": true } });
        for (method, path, body) in [
            ("PUT", document("doc-1"), article(1)),
            ("GET", document("doc-1"), Value::Null),
            ("DELETE", document("doc-1"), Value::Null),
            ("POST", format!("{collection}/documents"), batch),
            ("POST", format!("{collection}/search"), search),
            ("GET", collection.clone(), Value::Null),
            ("POST", format!("{collection}/delete-jobs"), filter),
            ("GET", format!("{collection}/delete-jobs"), Value::Null),
        ] {
            let body = if body.is_null() {
                String::new()
            } else {
                body.to_string()
            };
            let (status, headers, answer) = send(&router, method, &path, &[], &body).await;
            let what = format!("{method} {path}: {answer}");
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{what}");
            assert_eq!(answer["error"]["code"], "shard_unavailable", "{what}");
            // As an unavailable Shard today: no Retry-After.
            assert!(headers.get("retry-after").is_none(), "{what}");
        }
        // Out of reach is not failed: the Server keeps serving, and once the partition heals
        // the calls succeed.
        assert_eq!(coordinator.stopping(), None);
        assert!(coordinator.not_open().is_empty());
        network.heal();
        let got = ok(&router, "GET", &document("doc-1"), &Value::Null).await;
        assert_eq!(got["fields"]["year"], 2001);
    });
}

/// thoth-ng-5jsm.4: on kind, a Node's calls to a Node whose pod had just stopped waited for a
/// connection to the pod's old address, which nothing answers, until nine tenths of the request
/// deadline, 27 s, before the search answered 503. Through the real transport, a search through
/// A of a Collection with a Shard on B answers 503 `shard_unavailable` well before that: once B
/// answers nothing more on the connection A keeps to it (the keep-alive's unanswered ping), and
/// once no connection to B's address is made (the connect timeout).
#[test]
fn a_search_needing_a_node_gone_silent_or_unreachable_is_answered_503_well_before_the_deadline() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let routes = Routes::default();
    let (a, a_at) = real_node(&rt, &config(dirs[0].path()), &routes);
    let (b, b_at) = real_node(&rt, &config(dirs[1].path()), &Routes::default());
    // A reaches B through a relay, which the test freezes.
    let relay = relay(&rt, b_at.clone());
    (routes.lock().unwrap()).insert(b_at.clone(), relay.at.clone());
    rt.block_on(b.join(a_at)).unwrap();
    let start = Instant::now();
    while a.catalog().nodes.len() < 2 || a.catalog() != b.catalog() {
        assert!(start.elapsed() < Duration::from_secs(60), "B joins A");
        std::thread::sleep(Duration::from_millis(10));
    }
    let router = http::router(Arc::clone(&a));
    let search = json!({ "text": { "query": "search" }, "top_k": 10 }).to_string();
    let path = format!("{COLLECTIONS}/articles/search");
    let searched = || {
        let asked = Instant::now();
        let (status, answer) = rt.block_on(call(&router, "POST", &path, &search));
        (status, answer, asked.elapsed())
    };
    let (status, created) =
        rt.block_on(call(&router, "POST", COLLECTIONS, &articles(2).to_string()));
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let on_b = (a.catalog().collections[0].shards.iter()).any(|s| s.in_sync.contains(&b.node_id()));
    assert!(on_b, "{:?}", a.catalog().collections[0].shards);
    let (status, answer, _) = searched();
    assert_eq!(status, StatusCode::OK, "{answer}");
    // Without the timeouts the call waited nine tenths of the request deadline, 27 s.
    let well_before = Duration::from_secs(15);
    assert!(a.settings().request_deadline * 9 / 10 > well_before * 3 / 2);
    // B answers nothing more on the connection A keeps to it, nor on a new one.
    relay.frozen.store(true, Ordering::SeqCst);
    let (status, answer, took) = searched();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    assert_eq!(answer["error"]["code"], "shard_unavailable", "{answer}");
    assert!(took < well_before, "B silent: answered in {took:?}");
    // No connection to B's address is made.
    let (nowhere, _listener, _queued) = rt.block_on(silent());
    routes.lock().unwrap().insert(b_at, nowhere);
    let (status, answer, took) = searched();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    assert_eq!(answer["error"]["code"], "shard_unavailable", "{answer}");
    assert!(took < well_before, "B unreachable: answered in {took:?}");
}

/// thoth-ng-5eyq.107: an address that answers no connection, over TCP, is told gone by the first call
/// to it, once the 2 s a connection may take passed, and the next fail at once: in time paused, so
/// however slow the machine. What else tells a Node gone or back is tested in `transport::http2`,
/// over connections a test scripts. Before, each call waited 2 s.
#[tokio::test]
async fn a_call_to_an_address_that_answers_no_connection_waits_for_it_once() {
    let (at, _listener, _queued) = silent().await;
    let transport = Http2::new("cluster-key-for-tests").unwrap().transport("");
    tokio::time::pause();
    for waits in [true, false, false] {
        let asked = tokio::time::Instant::now();
        let gone = transport.call(&at, vec![1]).await;
        assert_eq!(gone, Err(CallError::Unreachable(at.clone())));
        assert_eq!(asked.elapsed() >= Duration::from_secs(2), waits);
    }
}

#[test]
fn a_read_the_filesystem_fails_is_answered_500_internal_in_the_one_shape() {
    let dir = tempfile::tempdir().unwrap();
    {
        let (_coordinator, router) = open_on(unsynced_fs(), dir.path());
        runtime().block_on(async {
            let (status, _) = call(&router, "POST", COLLECTIONS, &articles(1).to_string()).await;
            assert_eq!(status, StatusCode::CREATED);
            ok(&router, "PUT", &document("doc-1"), &article(1)).await;
        });
    }
    // Reopened, the document is read from its file, and every read fails.
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let (coordinator, router) = open_on(fault.clone(), dir.path());
    let reads = fault.op_count(OpKind::ReadAt);
    for nth in reads + 1..=reads + 64 {
        fault.fail_at(OpKind::ReadAt, nth);
    }
    let (status, answer) = runtime().block_on(call(&router, "GET", &document("doc-1"), ""));
    assert_eq!(
        (status, &answer["error"]["code"]),
        (StatusCode::INTERNAL_SERVER_ERROR, &json!("internal")),
        "{answer}"
    );
    // The cause is logged, not sent.
    assert_eq!(answer["error"]["message"], "internal error");
    // A read error does not fail the Shard.
    assert_eq!(coordinator.stopping(), None);
    assert_eq!(coordinator.not_open(), []);
}

#[test]
fn a_drop_step_that_fails_leaves_the_collection_dropping_and_the_next_start_finishes_it() {
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let id = {
        let rt = runtime();
        let (coordinator, router) = open_on(fault.clone(), dir.path());
        let articles_path = format!("{COLLECTIONS}/articles");
        let id = rt.block_on(async {
            let (status, created) =
                call(&router, "POST", COLLECTIONS, &articles(2).to_string()).await;
            assert_eq!(status, StatusCode::CREATED);
            ok(&router, "PUT", &document("doc-1"), &article(1)).await;
            // Deleting the Collection's files fails at its Shards' `CURRENT`, which nothing but a
            // drop removes: the Shards' own threads remove other files meanwhile.
            fault.fail_removing("CURRENT");
            let (status, _) = call(&router, "DELETE", &articles_path, "").await;
            assert_eq!(status, StatusCode::ACCEPTED);
            let started = Instant::now();
            while fault.crash_point_hits("drop.keyspaces_removed") == 0 {
                assert!(started.elapsed() < Duration::from_secs(60), "the drop runs");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            created["id"].as_str().unwrap().to_owned()
        });
        // Dropping the runtime waits for the drop task, which gave up: the Collection stays
        // dropping and its name taken, and the Server stays ready.
        drop(rt);
        let rt = runtime();
        rt.block_on(async {
            let (status, got) = call(&router, "GET", &articles_path, "").await;
            assert_eq!(
                (status, &got["state"]),
                (StatusCode::OK, &json!("dropping"))
            );
            let (status, refused) =
                call(&router, "POST", COLLECTIONS, &articles(1).to_string()).await;
            assert_eq!(
                (status, &refused["error"]["code"]),
                (StatusCode::CONFLICT, &json!("collection_dropping"))
            );
            assert_eq!(coordinator.not_open(), []);
            assert_eq!(coordinator.stopping(), None);
        });
        drop((coordinator, router, rt));
        id
    };
    // The next start finishes the drop before it serves.
    let (_coordinator, router) = open_on(unsynced_fs(), dir.path());
    assert!(!dir.path().join("collections").join(&id).exists());
    runtime().block_on(async {
        let (status, _) = call(&router, "GET", &format!("{COLLECTIONS}/articles"), "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, again) = call(&router, "POST", COLLECTIONS, &articles(1).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "{again}");
        assert_ne!(again["id"], json!(id));
    });
}

#[test]
fn the_engines_limits_on_fields_and_vectors_are_refused_before_any_shard_is_touched() {
    let dir = tempfile::tempdir().unwrap();
    let (_coordinator, router) = open(&config(dir.path()));
    runtime().block_on(async {
        // More fields than the engine's Schema holds.
        let fields: Map<String, Value> = (0..=MAX_ACTIVE_FIELDS)
            .map(|i| (format!("f{i}"), json!({})))
            .collect();
        let decl = json!({ "name": "wide", "fields": fields }).to_string();
        let (status, refused) = call(&router, "POST", COLLECTIONS, &decl).await;
        assert_eq!(
            (status, &refused["error"]["code"]),
            (StatusCode::BAD_REQUEST, &json!("invalid_request")),
            "{refused}"
        );

        // More vectors in one document than a record holds. One field is inner product, the
        // metric no other test declares.
        let n = MAX_VECTOR_FIELDS_PER_RECORD + 1;
        let mut fields: Map<String, Value> = (0..n)
            .map(|i| {
                (
                    format!("v{i}"),
                    json!({ "vector": { "dims": 1, "metric": "l2" } }),
                )
            })
            .collect();
        fields.insert(
            "v0".into(),
            json!({ "vector": { "dims": 1, "metric": "inner_product" } }),
        );
        let decl = json!({ "name": "vectors", "fields": fields }).to_string();
        let (status, created) = call(&router, "POST", COLLECTIONS, &decl).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        assert_eq!(created["fields"]["v0"]["vector"]["metric"], "inner_product");
        let vectors: Map<String, Value> = (0..n).map(|i| (format!("v{i}"), json!([1.0]))).collect();
        let put = json!({ "vectors": vectors }).to_string();
        let path = format!("{COLLECTIONS}/vectors/documents/doc-1");
        let (status, refused) = call(&router, "PUT", &path, &put).await;
        assert_eq!(
            (status, &refused["error"]["code"]),
            (StatusCode::BAD_REQUEST, &json!("refused")),
            "{refused}"
        );
        let (status, _) = call(&router, "GET", &path, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "nothing was stored");
    });
}

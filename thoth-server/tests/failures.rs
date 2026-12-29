//! Failure paths through the API router: a filesystem that fails one operation under a batch,
//! a read and a drop, the refusals at the engine's limits, and a Node out of reach, on the
//! in-memory transport and on the real one.
mod common;
use axum::http::StatusCode;
use common::*;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::future::IntoFuture;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_format::limits::{MAX_ACTIVE_FIELDS, MAX_VECTOR_FIELDS_PER_RECORD};
use thoth_server::catalog::Cluster;
use thoth_server::coordinator::{Coordinator, Stop, IN_MEMORY_NODES};
use thoth_server::http;
use thoth_server::transport::http2::Http2;
use thoth_server::transport::{Answer, Handler, Network, Transport};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::runtime::Runtime;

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

/// Addresses a Node's calls go to in place of others, as a test sets them.
type Routes = Arc<Mutex<HashMap<String, String>>>;

/// A Node's side of the real network, each call to an address in `Routes` sent where it says.
struct Rerouted(Arc<Http2>, Routes);
struct ReroutedCalls(Arc<dyn Transport>, Routes);

impl Network for Rerouted {
    fn serve(&self, address: &str, handler: Handler) {
        self.0.serve(address, handler)
    }

    fn transport(&self, address: &str) -> Arc<dyn Transport> {
        Arc::new(ReroutedCalls(
            self.0.transport(address),
            Arc::clone(&self.1),
        ))
    }
}

impl ReroutedCalls {
    fn to(&self, to: &str) -> String {
        let routes = self.1.lock().unwrap();
        routes.get(to).cloned().unwrap_or_else(|| to.to_owned())
    }
}

impl Transport for ReroutedCalls {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
        self.0.call(&self.to(to), request)
    }

    fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer {
        self.0.call_fresh(&self.to(to), request, wait)
    }
}

/// A Node over `dir` on the real network, holding a cluster key, its cluster listener on a free
/// loopback port served on `rt`, its calls rerouted by `routes`: the Node, and its address.
fn real_node(rt: &Runtime, dir: &Path, routes: &Routes) -> (Arc<Coordinator>, String) {
    const KEY: &str = "cluster-key-for-tests";
    let (http2, address) = rt.block_on(async {
        let http2 = Http2::new(KEY).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(axum::serve(listener, http2.router()).into_future());
        (http2, address)
    });
    let cluster = Cluster {
        network: Arc::new(Rerouted(http2, Arc::clone(routes))),
        key: Some(blake3::hash(KEY.as_bytes())),
        offers: Arc::default(),
    };
    let config = config(dir);
    let node = Coordinator::open_in(Arc::new(RealFs), &config, cluster, Some(address.clone()));
    (node.unwrap(), address)
}

/// A listener on `rt` relaying each connection it takes to `to`, until `frozen`: from then it
/// relays nothing more, either way, and holds its connections open, as a host gone without
/// closing them. Its address.
fn relay(rt: &Runtime, to: String, frozen: Arc<AtomicBool>) -> String {
    let listener = rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let at = listener.local_addr().unwrap().to_string();
    rt.spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let (to, frozen) = (to.clone(), Arc::clone(&frozen));
            tokio::spawn(async move {
                let Ok(mut outbound) = TcpStream::connect(&to).await else {
                    return;
                };
                // Polled first each time a byte arriving on either side wakes the task: once
                // frozen, no byte is relayed.
                let freeze = std::future::poll_fn(|_| match frozen.load(Ordering::SeqCst) {
                    true => Poll::Ready(()),
                    false => Poll::Pending,
                });
                tokio::select! {
                    biased;
                    () = freeze => std::future::pending().await,
                    _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                }
            });
        }
    });
    at
}

/// An address to which no connection is made, its SYN never answered, as a stopped pod's old
/// address leaves it: on Linux, a listener whose accept queue is full, which drops a SYN; on
/// macOS, which resets one instead, 127.0.0.2, not an address of the machine there. Returned
/// with what keeps it so; checked.
async fn silent() -> (String, TcpListener, Vec<TcpStream>) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let mut at = listener.local_addr().unwrap().to_string();
    let (wait, mut queued) = (Duration::from_millis(500), Vec::new());
    loop {
        match tokio::time::timeout(wait, TcpStream::connect(&at)).await {
            Ok(Ok(stream)) if queued.len() < 1_000 => queued.push(stream),
            Ok(_) => {
                at = "127.0.0.2:9".to_owned();
                break;
            }
            Err(_) => break,
        }
    }
    let made = tokio::time::timeout(wait, TcpStream::connect(&at)).await;
    assert!(made.is_err(), "{at} answers a connection: {made:?}");
    (at, listener, queued)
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
    let (a, a_at) = real_node(&rt, dirs[0].path(), &routes);
    let (b, b_at) = real_node(&rt, dirs[1].path(), &Routes::default());
    // A reaches B through a relay, which the test freezes.
    let frozen = Arc::new(AtomicBool::new(false));
    let relayed = relay(&rt, b_at.clone(), Arc::clone(&frozen));
    routes.lock().unwrap().insert(b_at.clone(), relayed);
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
    frozen.store(true, Ordering::SeqCst);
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

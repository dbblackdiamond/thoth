//! Failure paths through the API router: a filesystem that fails one operation under a batch,
//! a read and a drop, the refusals at the engine's limits, and a Node out of reach, on the
//! in-memory transport and on the real one.
mod common;
use axum::http::StatusCode;
use common::*;
use openraft::async_runtime::WatchReceiver;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::future::IntoFuture;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_format::limits::{MAX_ACTIVE_FIELDS, MAX_VECTOR_FIELDS_PER_RECORD};
use thoth_server::catalog::Cluster;
use thoth_server::config::Config;
use thoth_server::coordinator::{Coordinator, Stop, IN_MEMORY_NODES};
use thoth_server::file_copy::{fetch, CopyError};
use thoth_server::http;
use thoth_server::transport::http2::Http2;
use thoth_server::transport::{Answer, CallError, Handler, Network, Transport};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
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
    real_node_of(rt, &config(dir), routes)
}

/// [`real_node`], configured `config`.
fn real_node_of(rt: &Runtime, config: &Config, routes: &Routes) -> (Arc<Coordinator>, String) {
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
    let node = Coordinator::open_in(Arc::new(RealFs), config, cluster, Some(address.clone()));
    (node.unwrap(), address)
}

/// A listener on `rt` relaying each connection it takes to `to`, but while `frozen`: then it relays
/// nothing, either way, and holds its connections open, as a host gone without closing them. Its
/// address, and the count of the connections it took.
fn relay(rt: &Runtime, to: String, frozen: Arc<AtomicBool>) -> (String, Arc<AtomicUsize>) {
    let listener = rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let at = listener.local_addr().unwrap().to_string();
    let taken = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&taken);
    rt.spawn(async move {
        while let Ok((inbound, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            let (to, frozen) = (to.clone(), Arc::clone(&frozen));
            tokio::spawn(async move {
                let Ok(outbound) = TcpStream::connect(&to).await else {
                    return;
                };
                let (from_in, to_in) = inbound.into_split();
                let (from_out, to_out) = outbound.into_split();
                tokio::join!(
                    relay_one_way(from_in, to_out, &frozen),
                    relay_one_way(from_out, to_in, &frozen)
                );
            });
        }
    });
    (at, taken)
}

/// What `from` reads, written to `to`, each byte held while `frozen`.
async fn relay_one_way(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, frozen: &AtomicBool) {
    let mut bytes = vec![0; 1 << 16];
    while let Ok(n @ 1..) = from.read(&mut bytes).await {
        while frozen.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if to.write_all(&bytes[..n]).await.is_err() {
            return;
        }
    }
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
    let (relayed, _) = relay(&rt, b_at.clone(), Arc::clone(&frozen));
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

/// The transport of a Node, and an address nothing answers at ([`silent`]), with what keeps it so;
/// time paused from here, so that what waits on a timer alone takes exactly its time.
async fn paused_beside_a_node_gone() -> (Arc<dyn Transport>, String, impl Sized) {
    let (at, listener, queued) = silent().await;
    let transport = Http2::new("cluster-key-for-tests").unwrap().transport("");
    tokio::time::pause();
    (transport, at, (listener, queued))
}

/// How `call` ends, and how long after it was made.
async fn timed(call: Answer) -> (Result<Vec<u8>, CallError>, Duration) {
    let asked = tokio::time::Instant::now();
    (call.await, asked.elapsed())
}

/// thoth-ng-5eyq.107: at an address nothing answers at, the calls made until the first tells so, in
/// the 2 s a connection may take, are told with it, and each one after fails at once. Before, each
/// waited 2 s, for as long as the Node was off.
#[tokio::test]
async fn a_node_gone_costs_its_callers_the_time_to_tell_so_once() {
    let (transport, at, _kept) = paused_beside_a_node_gone().await;
    let start = tokio::time::Instant::now();
    let mut calls = Vec::new();
    for _ in 0..40 {
        calls.push(tokio::spawn(timed(transport.call(&at, vec![1]))));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let told = Duration::from_millis(2_100);
    assert!(start.elapsed() > told * 3 / 2);
    for (i, call) in (0..).zip(calls) {
        let (answer, took) = call.await.unwrap();
        assert_eq!(answer, Err(CallError::Unreachable(at.clone())));
        let sent = Duration::from_millis(100) * i;
        let most = told.saturating_sub(sent);
        assert!(took <= most, "sent at {sent:?}: {took:?}");
    }
}

/// thoth-ng-5eyq.107: a call that waits for a connection another call was making, which gave up at
/// its own deadline, as a Raft message does after 375 ms, is not told that the Node is not reached
/// then: it waits for one attempt of the full time a connection may take. So the Node is found gone
/// though a Raft message begins each attempt, and the calls after fail at once. Before, the call
/// failed with the Raft message, and so did the next ones, again and again.
#[tokio::test]
async fn a_call_is_not_failed_by_the_deadline_of_another_that_was_making_its_connection() {
    let (transport, at, _kept) = paused_beside_a_node_gone().await;
    let raft = {
        let (transport, at) = (Arc::clone(&transport), at.clone());
        tokio::spawn(async move {
            loop {
                let message = transport.call(&at, vec![1]);
                let _ = tokio::time::timeout(Duration::from_millis(375), message).await;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (answer, took) = timed(transport.call(&at, vec![2])).await;
    assert_eq!(answer, Err(CallError::Unreachable(at.clone())));
    let full = Duration::from_secs(2);
    assert!(took >= full, "given up with another call: {took:?}");
    assert!(took < full * 3 / 2, "{took:?}");
    raft.abort();
    let (answer, took) = timed(transport.call(&at, vec![2])).await;
    assert_eq!(answer, Err(CallError::Unreachable(at)));
    assert_eq!(took, Duration::ZERO);
}

/// thoth-ng-5eyq.107: an address is looked for while calls ask for it, and no more once none did for
/// 10 minutes, as that of a Node that left the cluster: the next call waits for a connection again.
#[tokio::test]
async fn a_node_gone_no_call_asks_for_is_looked_for_no_more_after_ten_minutes() {
    let (transport, at, _kept) = paused_beside_a_node_gone().await;
    let took = || async { timed(transport.call(&at, vec![1])).await.1.as_secs() };
    let tasks = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    assert_eq!(took().await, 2);
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(590)).await;
        assert_eq!((took().await, tasks()), (0, 1), "asked for");
    }
    tokio::time::sleep(Duration::from_secs(605)).await;
    assert_eq!(tasks(), 0, "looked for still");
    assert_eq!(took().await, 2);
}

/// thoth-ng-5eyq.107: a Node's stop ends the task that looks for another gone, and lets go of what
/// it holds: once the last of its side of the network is dropped, in the middle of an attempt, no
/// task is left.
#[tokio::test]
async fn a_node_stopped_looks_for_no_other() {
    let (transport, at, _kept) = paused_beside_a_node_gone().await;
    let tasks = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    assert!(transport.call(&at, vec![1]).await.is_err());
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(tasks(), 1);
    drop(transport);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(tasks(), 0);
}

/// thoth-ng-5eyq.107: a file's copy goes on asking a source gone for as long as when each call to it
/// waited for a connection, about 16 s from the first here, as a Move's copy begun again loses all
/// it had; one whose source refuses the connection gives up in about 2 s, as before.
#[tokio::test]
async fn a_file_copy_waits_out_a_source_gone_as_long_as_before() {
    let (transport, gone, _kept) = paused_beside_a_node_gone().await;
    let dir = tempfile::tempdir().unwrap();
    let (fs, to): (Arc<dyn Fs>, _) = (Arc::new(RealFs), dir.path().join("copy"));
    let copy = async |from: &str| {
        let asked = tokio::time::Instant::now();
        let copied = fetch(&fs, &*transport, from, "f", (&[0; 32], 1), &to).await;
        let given_up = matches!(copied, Err(CopyError::Unreachable(_)));
        assert!(given_up, "{from}: {copied:?}");
        asked.elapsed().as_secs()
    };
    let took = copy(&gone).await;
    assert!((16..19).contains(&took), "{took} s");
    // In real time: a refusal is no timer, and time paused may pass it by.
    tokio::time::resume();
    let took = copy("127.0.0.1:1").await;
    assert!(took < 8, "{took} s");
}

/// A Node's side of the network that answers each request with itself, served on `listener`.
fn echo_on(listener: TcpListener) -> tokio::task::JoinHandle<()> {
    let network = Http2::new("cluster-key-for-tests").unwrap();
    network.serve("", Arc::new(|request| Box::pin(async move { request })));
    tokio::spawn(async move { axum::serve(listener, network.router()).await.unwrap() })
}

/// thoth-ng-5eyq.107: a Node whose host refuses connections, as while its process starts again, is
/// not gone: the first call once it listens is answered, none held back meanwhile.
#[tokio::test]
async fn a_node_that_refused_a_connection_is_called_again_at_once() {
    let transport = Http2::new("cluster-key-for-tests").unwrap().transport("");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap().to_string();
    drop(listener);
    for _ in 0..3 {
        let refused = transport.call(&at, vec![1]).await;
        assert_eq!(refused, Err(CallError::Unreachable(at.clone())));
        let node = echo_on(TcpListener::bind(&at).await.unwrap());
        assert_eq!(transport.call(&at, vec![1]).await, Ok(vec![1]));
        node.abort();
        let _ = node.await;
        // Its connection closed, the next call makes one, refused.
        while transport.call(&at, vec![1]).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// thoth-ng-5eyq.107: a Node that answers nothing more on the connection kept to it is gone once a
/// ping went unanswered, and each call after fails at once; once it goes on, it is called again
/// within a second, over the connection made to look for it: no call makes another.
#[test]
fn a_node_silent_on_its_connection_is_gone_until_it_answers_again() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let node = rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let to = node.local_addr().unwrap().to_string();
    let frozen = Arc::new(AtomicBool::new(false));
    let (at, taken) = relay(&rt, to, Arc::clone(&frozen));
    rt.block_on(async {
        echo_on(node);
        let transport = Http2::new("cluster-key-for-tests").unwrap().transport("");
        assert_eq!(transport.call(&at, vec![1]).await, Ok(vec![1]));
        frozen.store(true, Ordering::SeqCst);
        let silent = transport.call(&at, vec![2]).await;
        assert_eq!(silent, Err(CallError::Unanswered(at.clone())));
        for _ in 0..3 {
            let (gone, took) = timed(transport.call(&at, vec![3])).await;
            assert_eq!(gone, Err(CallError::Unreachable(at.clone())));
            assert!(took < Duration::from_millis(500), "{took:?}");
        }
        frozen.store(false, Ordering::SeqCst);
        let back = Instant::now();
        while transport.call(&at, vec![4]).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(back.elapsed() < Duration::from_secs(1), "{back:?}");
        for _ in 0..3 {
            assert_eq!(transport.call(&at, vec![5]).await, Ok(vec![5]));
        }
        assert_eq!(taken.load(Ordering::SeqCst), 2, "connections made");
    });
}

/// thoth-ng-5eyq.107: a call that waits beside one given up after 375 ms is answered by a Node whose
/// connection takes about a second to make, as when its first SYN is lost; and a Node gone, whose
/// address drops each SYN, is called again within two seconds of answering there. Before, the first
/// failed as not reached with the call given up. On Linux, which drops the SYN a full accept queue
/// has no room for ([`silent`]).
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_node_slow_to_connect_answers_the_call_that_waited_beside_one_given_up() {
    for gone_first in [false, true] {
        let (at, listener, queued) = silent().await;
        let transport = Http2::new("cluster-key-for-tests").unwrap().transport("");
        let given_up = tokio::spawn(tokio::time::timeout(
            Duration::from_millis(375),
            transport.call(&at, vec![1]),
        ));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let waits = tokio::spawn(timed(transport.call(&at, vec![2])));
        assert!(given_up.await.unwrap().is_err());
        let mut asked = Instant::now();
        if gone_first {
            let (gone, _) = waits.await.unwrap();
            assert_eq!(gone, Err(CallError::Unreachable(at.clone())));
            tokio::time::sleep(Duration::from_millis(1_300)).await;
            asked = Instant::now();
            drop(queued);
            echo_on(listener);
            while transport.call(&at, vec![3]).await.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        } else {
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(queued);
            echo_on(listener);
            let (answer, took) = waits.await.unwrap();
            assert_eq!(answer, Ok(vec![2]), "{took:?}");
            assert!(took > Duration::from_millis(600), "{took:?}");
        }
        println!(
            "gone first {gone_first}: answered {:?} after",
            asked.elapsed()
        );
        assert!(asked.elapsed() < Duration::from_secs(2), "{asked:?}");
    }
}

/// thoth-ng-5eyq.107: on 4 Nodes over the real network, a Shard's 3 Data Replicas on all but `d`: a
/// Node holding a Secondary Replica gone, searches through `d` wait on it in the first seconds only,
/// where one in six waited 2 s for as long as it was off. Then the other gone too, the majority
/// lost: as many searches by the default policy as `d` has places, each waiting for a Replica to
/// answer fresh, leave the places to those that allow stale results, where each held its own nearly
/// all the time, asking the two Nodes gone in turn, and the others were refused 429.
#[test]
fn searches_wait_on_a_node_gone_only_at_first_and_hold_no_place_for_it() {
    const PLACES: u32 = 30;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let dirs = [(); 4].map(|_| tempfile::tempdir().unwrap());
    let routes = [(); 4].map(|_| Routes::default());
    let nodes: Vec<(Arc<Coordinator>, String)> = (dirs.iter().zip(&routes))
        .map(|(dir, routes)| {
            let mut config = config(dir.path());
            config.engine.log.seal_age = Duration::from_millis(100);
            config.engine.log.maintenance_interval = Duration::from_millis(50);
            config.server.search_freshness_bound = Duration::from_secs(5);
            config.server.max_searches_in_flight = PLACES;
            real_node_of(&rt, &config, routes)
        })
        .collect();
    for (node, _) in &nodes[1..] {
        rt.block_on(node.join(nodes[0].1.clone())).unwrap();
    }
    let api: Vec<axum::Router> = (nodes.iter())
        .map(|(node, _)| http::router(Arc::clone(node)))
        .collect();
    let until = |what: &str, done: &mut dyn FnMut() -> bool| {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(60), "{what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let ok = |method: &str, path: &str, body: &Value, want: StatusCode| {
        let body = body.to_string();
        until(path, &mut || {
            rt.block_on(call(&api[0], method, path, &body)).0 == want
        });
    };
    let decl = json!({ "name": "fresh", "shards": 1, "data_replicas": 3,
        "fields": { "title": { "text": {} } } });
    ok("POST", COLLECTIONS, &decl, StatusCode::CREATED);
    for i in 0..5 {
        let path = format!("{COLLECTIONS}/fresh/documents/pk-{i}");
        let doc = json!({ "fields": { "title": "found" } });
        ok("PUT", &path, &doc, StatusCode::OK);
    }
    until("not on each Node", &mut || {
        (nodes.iter()).all(|(n, _)| n.catalog().collection(1, "fresh").is_some())
    });
    let catalog = nodes[0].0.catalog();
    let replicas = catalog.collection(1, "fresh").unwrap().shards[0].replicas();
    let holds = |n: usize| replicas.contains(&nodes[n].0.node_id());
    let d = (0..4).find(|n| !holds(*n)).unwrap();
    let leads = |n: usize| {
        let running = nodes[n].0.groups().running_replicas();
        running.into_iter().any(|(_, r)| {
            let m = r.raft().metrics().borrow_watched().clone();
            m.current_leader == Some(m.id)
        })
    };
    let path = format!("{COLLECTIONS}/fresh/search");
    let search = |options: Value| {
        let mut body = json!({ "text": { "query": "found" }, "top_k": 10 });
        for (name, value) in options.as_object().unwrap() {
            body[name] = value.clone();
        }
        let (api, path, asked) = (api[d].clone(), path.clone(), Instant::now());
        rt.spawn(async move {
            let (status, found) = call(&api, "POST", &path, &body.to_string()).await;
            let hits = found["hits"].as_array().map_or(0, Vec::len);
            (status, hits, asked.elapsed())
        })
    };
    let mut whole = 0;
    until("never settled", &mut || {
        let (_, hits, _) = rt.block_on(search(json!({}))).unwrap();
        whole = if hits == 5 { whole + 1 } else { 0 };
        whole == 60
    });
    let gone: Vec<usize> = (0..4).filter(|n| holds(*n) && !leads(*n)).collect();
    assert_eq!(gone.len(), 2, "one Primary Replica");
    let (nowhere, _listener, _queued) = rt.block_on(silent());
    let power_off = |gone: usize| {
        for n in (0..4).filter(|n| *n != gone) {
            for (from, to) in [(n, gone), (gone, n)] {
                let to = nodes[to].1.clone();
                routes[from].lock().unwrap().insert(to, nowhere.clone());
            }
        }
        Instant::now()
    };
    let every = |every: u64, lasts: u64, options: Value| {
        let start = Instant::now();
        let mut sent = Vec::new();
        while start.elapsed() < Duration::from_secs(lasts) {
            sent.push((start.elapsed(), search(options.clone())));
            std::thread::sleep(Duration::from_millis(every));
        }
        sent.into_iter()
            .map(|(at, task)| (at, rt.block_on(task).unwrap()))
            .collect::<Vec<_>>()
    };

    power_off(gone[0]);
    let first = Duration::from_secs(3);
    let answers = every(50, 9, json!({}));
    let waited = |(_, (.., took)): &&(Duration, (_, _, Duration))| *took > first / 3;
    for (at, (status, hits, _)) in &answers {
        assert_eq!((*status, *hits), (StatusCode::OK, 5), "sent at {at:?}");
    }
    let after: Vec<_> = (answers.iter())
        .filter(|(at, _)| *at > first)
        .filter(waited)
        .collect();
    assert!(after.is_empty(), "waited after {first:?}: {after:?}");

    power_off(gone[1]);
    // Past the Freshness bound, and the two found gone.
    std::thread::sleep(Duration::from_secs(8));
    let stale = json!({ "allow_stale": true });
    let waiting: Vec<_> = (0..PLACES)
        .map(|_| {
            // Apart, so that they do not all wake at once, and one finds no place left.
            std::thread::sleep(Duration::from_millis(30));
            search(json!({}))
        })
        .collect();
    let answers = every(100, 6, stale);
    let waited: Vec<_> = (waiting.into_iter())
        .map(|task| rt.block_on(task).unwrap())
        .filter(|(_, _, took)| *took > Duration::from_secs(7))
        .collect();
    let refused = |(status, ..): &(StatusCode, usize, Duration)| {
        assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE);
    };
    waited.iter().for_each(refused);
    let still = waited.len();
    assert!(still * 3 >= PLACES as usize * 2, "{still} waited on");
    let answered = (answers.iter()).filter(|(_, (status, ..))| *status == StatusCode::OK);
    let (answered, sent) = (answered.count(), answers.len());
    assert!(
        answered * 10 >= sent * 9,
        "{answered} of {sent} allowing stale results answered beside {still} waiting"
    );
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

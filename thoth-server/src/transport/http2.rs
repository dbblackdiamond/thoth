//! The cluster listener and its client: the [`Network`] between Nodes in separate processes
//! (clustering design section 4). A call is `POST /` over HTTP/2 without TLS (h2c), its body
//! the request's CBOR and the answer's. It carries the cluster key as
//! `Authorization: Bearer <key>`, and the listener answers one without it, or with another, 401
//! before it reads the body. The client keeps one connection per Node, each call a stream on it,
//! closed when it stops answering pings; a call over a new connection ([`Transport::call_fresh`])
//! makes one of its own, closed once answered. A call fails unreachable only when no connection
//! to the Node can be made, within `CONNECT_TIMEOUT`; once one is, a status other than 200 or
//! 401, a late answer or a failed one, as on a connection closed for a ping it did not answer,
//! is unanswered. An address from which nothing came back so, no connection made in that time or a
//! ping unanswered, is gone: every call to it fails unreachable at once, its request never sent,
//! while one task looks for it (`look`), until it answers or refuses a connection, as a host whose
//! Node is starting does. So a Node powered off costs its callers that time once, not at each call
//! (thoth-ng-5eyq.107). Every call runs on the runtime the Node's side was made on, whichever
//! runtime its caller runs on: a connection's socket and task live on the runtime that opened it,
//! and one driven only while its thread waits on a call, as the Codebook thread's, would leave the
//! connection kept to that Node unserved between two of its calls, every other call on it waiting
//! (thoth-ng-yyyx.67).
use super::{Answer, CallError, Handler, Network, Transport};
use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{self, connect::HttpConnector, pool, Client};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use std::collections::HashMap;
use std::error::Error;
use std::fmt::Display;
use std::future::Future;
use std::io::ErrorKind;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use thoth_format::limits::MAX_BATCH_BYTES;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::time::Instant;

/// The largest request the listener reads: a shard op's append carries up to a batch's bytes.
pub const MAX_MESSAGE_BYTES: usize = 2 * MAX_BATCH_BYTES;

/// How long a connection to another Node may take to be made, past which the call is
/// unreachable: under a millisecond within a cluster, and 2 seconds leave room for one lost SYN,
/// sent again after a second. Without it a call to the old address of a pod gone, which nothing
/// answers, waited until nine tenths of the request deadline (thoth-ng-5jsm.4).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// A connection to another Node that has read nothing for this long, idle or not, is pinged.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(2);

/// A ping not answered within this closes its connection, every call on it unanswered: a Node
/// gone without closing its connections, or a listener that takes a connection and never speaks
/// HTTP/2, is found within 7 seconds of its last frame, not left to the request deadline. Over
/// 13 times the 375 ms a Raft append already waits for the same Node's answer, so that a Node
/// only loaded is not taken for one gone.
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// The time from one attempt to reach an address looked for to the next, at least: one that fails
/// at once, as with no route to it, is not made again at once.
const LOOK_EVERY: Duration = Duration::from_millis(500);

/// An address no call asked for in this time is looked for no more, as that of a Node that left
/// the cluster: Raft, probes and searches ask for one in it all the time. The next call to a quiet
/// one waits [`CONNECT_TIMEOUT`] again, once.
const LOOK_UNASKED: Duration = Duration::from_secs(600);

/// A Node's side of the network between Nodes over HTTP/2: the handler its cluster listener
/// serves, and the client its calls go through. Both hold the cluster key.
pub struct Http2 {
    /// The hash of the cluster key, which every call received must hold.
    key: blake3::Hash,
    /// `None` until the Node serves: a call is answered 503 until then.
    handler: Mutex<Option<Handler>>,
    client: Http2Client,
}

#[derive(Clone)]
struct Http2Client {
    client: Client<HttpConnector, Full<Bytes>>,
    /// `Bearer <cluster key>`, sent on every call.
    bearer: HeaderValue,
    /// The runtime every call runs on; `None` when made outside one: the caller's.
    runtime: Option<Handle>,
    /// The addresses looked for ([`look`]).
    looked: Arc<watch::Sender<Looked>>,
}

/// Each address looked for: whether it is gone, or not known yet, and when a call last asked for it.
type Looked = HashMap<String, (bool, Instant)>;

impl Http2 {
    /// The side of a Node holding the cluster key `key`, its calls run on the runtime this
    /// runs on. Refused if a header cannot carry the key.
    pub fn new(key: &str) -> Result<Arc<Self>, String> {
        let bearer = HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|_| "the cluster key holds a character a header cannot carry")?;
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .timer(TokioTimer::new())
            .http2_keep_alive_interval(KEEP_ALIVE_INTERVAL)
            .http2_keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
            .http2_keep_alive_while_idle(true)
            .build(connector);
        Ok(Arc::new(Self {
            key: blake3::hash(key.as_bytes()),
            handler: Mutex::default(),
            client: Http2Client {
                client,
                bearer,
                runtime: Handle::try_current().ok(),
                looked: Arc::default(),
            },
        }))
    }

    /// The cluster listener's routes: a call, authenticated, answered by the handler served.
    pub fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/", post(call))
            .with_state(Arc::clone(self))
    }

    fn handler(&self) -> Option<Handler> {
        self.handler
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

impl Network for Http2 {
    /// One Node per process: whatever its address, the cluster listener serves its handler.
    fn serve(&self, _address: &str, handler: Handler) {
        *self.handler.lock().unwrap_or_else(|p| p.into_inner()) = Some(handler);
    }

    fn transport(&self, _address: &str) -> Arc<dyn Transport> {
        Arc::new(self.client.clone())
    }
}

/// `POST /`: 401 without the cluster key; 503 while the Node does not serve yet; otherwise the
/// handler's answer.
async fn call(State(network): State<Arc<Http2>>, request: Request) -> Response {
    let sent = request.headers().get(AUTHORIZATION).map(|v| v.as_bytes());
    // Compared in constant time, as `blake3::Hash` compares.
    if crate::coordinator::bearer(sent) != Some(network.key) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(handler) = network.handler() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let body = match axum::body::to_bytes(request.into_body(), MAX_MESSAGE_BYTES).await {
        Ok(body) => body,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let answer = handler(body.to_vec()).await;
    ([(CONTENT_TYPE, "application/cbor")], answer).into_response()
}

/// The call to the Node at `to` failing as `kind`, logged with why.
fn failed(to: &str, why: &dyn Display, kind: fn(String) -> CallError) -> CallError {
    tracing::debug!(to, error = %why, "a call to another Node failed");
    kind(to.to_owned())
}

/// What a call that failed tells of its Node.
#[derive(PartialEq)]
enum Told {
    /// Nothing came back from it: no connection was made in [`CONNECT_TIMEOUT`], or for an error of
    /// the network or of its name, or a ping on one went unanswered.
    Gone,
    /// Nothing: the call waited for a connection another was making, given up with that other, as a
    /// Raft message at its own deadline. It was not sent.
    Unsent,
    /// Its host answers: it refused the connection, or took it and closed it.
    Answers,
}

fn told(e: &legacy::Error) -> Told {
    let causes = || std::iter::successors(e.source(), |e| (**e).source());
    if causes().any(|e| e.is::<pool::Error>()) {
        return Told::Unsent;
    }
    let refused = |e: &std::io::Error| e.kind() == ErrorKind::ConnectionRefused;
    let refused = causes().any(|e| e.downcast_ref().is_some_and(refused));
    let unanswered = |e: &hyper::Error| e.is_timeout();
    let unanswered = causes().any(|e| e.downcast_ref().is_some_and(unanswered));
    match unanswered || e.is_connect() && !refused {
        true => Told::Gone,
        false => Told::Answers,
    }
}

/// The Node at `to`, if `looked` holds it, is gone: the calls that wait to know fail.
fn mark(looked: &watch::Sender<Looked>, to: &str) {
    let marked = looked.send_if_modified(|looked| {
        let of = looked.get_mut(to);
        of.is_some_and(|(gone, _)| !std::mem::replace(gone, true))
    });
    if marked {
        tracing::warn!(to, "a Node is gone: nothing answers at its cluster address, and each call to it fails at once until something does");
    }
}

/// Looks for the Node at `to`: asks it for a page it does not serve, answered 405 before any
/// handler, until something answers there or refuses the connection, or no call asks for it any
/// more ([`LOOK_UNASKED`]); it leaves `looked` then. Its connection is the one kept for the calls
/// after it.
async fn look(
    client: Client<HttpConnector, Full<Bytes>>,
    looked: Weak<watch::Sender<Looked>>,
    to: String,
) {
    loop {
        let next = Instant::now() + LOOK_EVERY;
        let page = axum::http::Request::get(format!("http://{to}/")).body(Full::default());
        let asked = client.request(page.expect("a call was made to it")).await;
        let told = asked.map_or_else(|e| told(&e), |_| Told::Answers);
        let Some(looked) = looked.upgrade() else {
            return;
        };
        if told == Told::Gone {
            mark(&looked, &to);
        }
        let unasked = |(_, asked): &(bool, Instant)| asked.elapsed() >= LOOK_UNASKED;
        if told == Told::Answers || looked.borrow().get(&to).is_none_or(unasked) {
            let mut was = None;
            looked.send_modify(|looked| was = looked.remove(&to));
            if told == Told::Answers && was.is_some_and(|(gone, _)| gone) {
                tracing::info!(to, "a Node gone is back: its cluster address answers, or refuses a connection, and calls to it are made again");
            }
            return;
        }
        drop(looked);
        tokio::time::sleep_until(next).await;
    }
}

impl Http2Client {
    /// Whether the Node at `to` is gone: known at once, but for one looked for and not known yet,
    /// waited for.
    async fn gone(&self, to: &str) -> bool {
        self.looked.send_if_modified(|looked| {
            if let Some((_, asked)) = looked.get_mut(to) {
                *asked = Instant::now();
            }
            false
        });
        let mut looked = self.looked.subscribe();
        let known = looked.wait_for(|looked| looked.get(to).is_none_or(|(gone, _)| *gone));
        known.await.is_ok_and(|looked| looked.contains_key(to))
    }

    /// Has the Node at `to` looked for ([`look`]), unless it is already, until the last client of
    /// this Node's side of the network is dropped: the task then ends, and lets go of the
    /// connections.
    fn look_for(&self, to: &str) {
        let mut new = false;
        self.looked.send_if_modified(|looked| {
            looked.entry(to.to_owned()).or_insert_with(|| {
                new = true;
                (false, Instant::now())
            });
            false
        });
        if !new {
            return;
        }
        let (looked, mut held) = (Arc::downgrade(&self.looked), self.looked.subscribe());
        let look = look(self.client.clone(), looked, to.to_owned());
        tokio::spawn(async move {
            tokio::select! {
                () = look => {}
                () = async { while held.changed().await.is_ok() {} } => {}
            }
        });
    }

    /// `request` as a call to the Node at `to`; unreachable when `to` makes no URI.
    fn post(
        &self,
        to: &str,
        request: impl Into<Bytes>,
    ) -> Result<axum::http::Request<Full<Bytes>>, CallError> {
        axum::http::Request::post(format!("http://{to}/"))
            .header(AUTHORIZATION, self.bearer.clone())
            .header(CONTENT_TYPE, "application/cbor")
            .body(Full::new(request.into()))
            .map_err(|e| failed(to, &e, CallError::Unreachable))
    }

    /// `call` to the Node at `to`, run on [`Http2Client::runtime`], and stopped once dropped
    /// as it would be on the caller's.
    fn run(&self, to: &str, call: impl Future<Output = Answered> + Send + 'static) -> Answer {
        let Some(runtime) = &self.runtime else {
            return Box::pin(call);
        };
        let (mut task, to) = (Task(runtime.spawn(call)), to.to_owned());
        Box::pin(async move {
            let answered = (&mut task.0).await;
            answered.unwrap_or_else(|e| Err(failed(&to, &e, CallError::Unanswered)))
        })
    }
}

type Answered = Result<Vec<u8>, CallError>;

/// A call's task, aborted when its caller drops the call.
struct Task(tokio::task::JoinHandle<Answered>);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The answer `response` brings from the Node at `to`, reached: 401 is a refusal, and any
/// status but 200 no answer.
async fn answer(to: &str, response: axum::http::Response<Incoming>) -> Result<Vec<u8>, CallError> {
    match response.status() {
        StatusCode::OK => {}
        StatusCode::UNAUTHORIZED => return Err(CallError::Refused(to.to_owned())),
        status => return Err(failed(to, &status, CallError::Unanswered)),
    }
    let body = response.into_body().collect().await;
    let body = body.map_err(|e| failed(to, &e, CallError::Unanswered))?;
    Ok(body.to_bytes().to_vec())
}

impl Transport for Http2Client {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
        let (this, at, request) = (self.clone(), to.to_owned(), Bytes::from(request));
        self.run(to, async move {
            let to = at;
            loop {
                if this.gone(&to).await {
                    return Err(failed(&to, &"it is gone", CallError::Unreachable));
                }
                let call = this.post(&to, request.clone())?;
                let e = match this.client.request(call).await {
                    Ok(response) => return answer(&to, response).await,
                    Err(e) => e,
                };
                match told(&e) {
                    // Sent once the Node is found in the full time a connection may take, where
                    // before it failed as if that time had passed.
                    Told::Unsent => {
                        this.look_for(&to);
                        continue;
                    }
                    Told::Gone => {
                        this.look_for(&to);
                        mark(&this.looked, &to);
                    }
                    Told::Answers => {}
                }
                return Err(match e.is_connect() {
                    true => failed(&to, &e, CallError::Unreachable),
                    false => failed(&to, &e, CallError::Unanswered),
                });
            }
        })
    }

    fn while_gone(&self, to: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let (mut looked, to) = (self.looked.subscribe(), to.to_owned());
        Box::pin(async move {
            let back = looked.wait_for(|looked| looked.get(&to).is_none_or(|(gone, _)| !gone));
            let _ = tokio::time::timeout(CONNECT_TIMEOUT, back).await;
        })
    }

    fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer {
        let (this, at) = (self.clone(), to.to_owned());
        self.run(to, async move {
            let to = at;
            let request = this.post(&to, request)?;
            let stream = match tokio::time::timeout(wait, tokio::net::TcpStream::connect(&to)).await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(e)) => return Err(failed(&to, &e, CallError::Unreachable)),
                Err(_) => {
                    let why = format!("no connection within {wait:?}");
                    return Err(failed(&to, &why, CallError::Unreachable));
                }
            };
            let _ = stream.set_nodelay(true);
            let unanswered = |e: &dyn Display| failed(&to, e, CallError::Unanswered);
            let answered = async {
                let io = TokioIo::new(stream);
                let handshake = hyper::client::conn::http2::handshake(TokioExecutor::new(), io);
                let (mut sender, connection) = handshake.await.map_err(|e| unanswered(&e))?;
                // Closes the connection once `sender` is dropped and the answer read.
                tokio::spawn(connection);
                let response = sender.send_request(request).await;
                answer(&to, response.map_err(|e| unanswered(&e))?).await
            };
            let late = |_| Err(unanswered(&format!("no answer within {wait:?}")));
            tokio::time::timeout(wait, answered)
                .await
                .unwrap_or_else(late)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::serve::ListenerExt;
    use std::future::IntoFuture;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A listener on a free loopback port holding `key`, serving an echo once `serving`; with the
    /// count of the connections it accepted.
    async fn listener(key: &str, serving: bool) -> (String, Arc<AtomicUsize>) {
        let network = Http2::new(key).unwrap();
        if serving {
            let echo: Handler = Arc::new(|request| Box::pin(async move { request }));
            network.serve("", echo);
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&accepted);
        let listener = listener.tap_io(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        tokio::spawn(axum::serve(listener, network.router()).into_future());
        (address, accepted)
    }

    #[tokio::test]
    async fn a_call_without_the_cluster_key_or_with_another_is_refused() {
        let (to, _) = listener("the-key", true).await;
        let call = |key: &str| Http2::new(key).unwrap().transport("").call(&to, vec![1, 2]);
        assert_eq!(call("the-key").await, Ok(vec![1, 2]));
        assert_eq!(call("another").await, Err(CallError::Refused(to.clone())));
        // Without a key: a request without the header.
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .build_http::<Full<Bytes>>();
        let request = axum::http::Request::post(format!("http://{to}/"))
            .body(Full::new(Bytes::from_static(&[1])))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        // Over a new connection too.
        let fresh = Http2::new("another").unwrap().transport("");
        let refused = fresh.call_fresh(&to, vec![], Duration::from_secs(10)).await;
        assert_eq!(refused, Err(CallError::Refused(to.clone())));
        assert!(Http2::new("a\nkey").is_err());
    }

    #[tokio::test]
    async fn a_node_no_connection_reaches_is_unreachable_and_one_reached_without_an_answer_is_not()
    {
        let transport = Http2::new("the-key").unwrap().transport("");
        let wait = Duration::from_secs(10);
        // No Node at all: no connection is made.
        let nowhere = "127.0.0.1:1".to_owned();
        let unreachable = Err(CallError::Unreachable(nowhere.clone()));
        assert_eq!(transport.call(&nowhere, vec![]).await, unreachable);
        assert_eq!(
            transport.call_fresh(&nowhere, vec![], wait).await,
            unreachable
        );
        // A Node not serving yet answers 503: reached.
        let (starting, _) = listener("the-key", false).await;
        let unanswered = Err(CallError::Unanswered(starting.clone()));
        assert_eq!(transport.call(&starting, vec![]).await, unanswered);
        assert_eq!(
            transport.call_fresh(&starting, vec![], wait).await,
            unanswered
        );
        // A process that takes the connection and never answers: reached, past the wait.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = silent.local_addr().unwrap().to_string();
        let late = transport
            .call_fresh(&at, vec![], Duration::from_millis(200))
            .await;
        assert_eq!(late, Err(CallError::Unanswered(at)));
        // A call takes the connection kept; one over a new connection makes its own each time.
        let (to, accepted) = listener("the-key", true).await;
        for _ in 0..2 {
            assert_eq!(transport.call(&to, vec![1]).await, Ok(vec![1]));
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        for _ in 0..2 {
            assert_eq!(transport.call_fresh(&to, vec![2], wait).await, Ok(vec![2]));
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 3);
    }

    /// thoth-ng-yyyx.67: a Node's Codebook thread copied the Codebook from the Node training it
    /// over a first connection, on its own runtime, which runs only while the thread waits on a
    /// call; every search through the Node then waited on that connection until the deadline.
    #[test]
    fn a_connection_a_call_opens_from_a_runtime_that_then_stands_still_serves_the_calls_after() {
        let node = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let ((to, accepted), transport) = node.block_on(async {
            let at = listener("the-key", true).await;
            (at, Http2::new("the-key").unwrap().transport(""))
        });
        let thread = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(thread.block_on(transport.call(&to, vec![1])), Ok(vec![1]));
        // The Node's runtime calls again, over the connection kept.
        let again = async {
            let call = transport.call(&to, vec![2]);
            tokio::time::timeout(Duration::from_secs(5), call).await
        };
        assert_eq!(node.block_on(again), Ok(Ok(vec![2])));
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
    }
}

//! The cluster listener and its client: the [`Network`] between Nodes in separate processes
//! (clustering design section 4). A call is `POST /` over HTTP/2 without TLS (h2c), its body
//! the request's CBOR and the answer's. It carries the cluster key as
//! `Authorization: Bearer <key>`, and the listener answers one without it, or with another, 401
//! before it reads the body. The client keeps one connection per Node, each call a stream on it,
//! closed when it stops answering pings; a call over a new connection ([`Transport::call_fresh`])
//! makes one of its own, closed once answered. A call fails unreachable only when no connection
//! to the Node can be made, within `CONNECT_TIMEOUT`; once one is, a status other than 200 or
//! 401, a late answer or a failed one, as on a connection closed for a ping it did not answer,
//! is unanswered. An address from which nothing came back so, no connection made in that time, no
//! route to it or a ping unanswered, is gone: every call to it fails unreachable at once, its
//! request never sent, while one task looks for it (`Http2Client::look`), until it answers or
//! refuses a connection, as a host whose Node is starting does. So a Node powered off costs its
//! callers that time once, not at each call (thoth-ng-5eyq.107). Every call runs on the runtime the
//! Node's side was made on, whichever runtime its caller runs on: a connection's socket and task
//! live on the runtime that opened it, and one driven only while its thread waits on a call, as the
//! Codebook thread's, would leave the connection kept to that Node unserved between two of its
//! calls, every other call on it waiting (thoth-ng-yyyx.67).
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
use hyper::service::service_fn;
use hyper_util::client::legacy::connect::{Connect, HttpConnector};
use hyper_util::client::legacy::{self, pool, Client};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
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
use tower::ServiceExt;

/// The largest request the listener reads: a shard op's append carries up to a batch's bytes.
pub const MAX_MESSAGE_BYTES: usize = 2 * MAX_BATCH_BYTES;

/// How long a connection to another Node may take to be made, past which the call is
/// unreachable: under a millisecond within a cluster, and 2 seconds leave room for one lost SYN,
/// sent again after a second. Without it a call to the old address of a pod gone, which nothing
/// answers, waited until nine tenths of the request deadline (thoth-ng-5jsm.4). Public for a
/// test's own connections, which may take as long.
#[doc(hidden)]
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// How many calls from another Node a connection carries at once. Its calls share one, Raft's
/// among them, and some wait here: a write for the Ingest throttle or its group's commit, a get
/// for a majority. At hyper's own limit, 200, as many waiting hold up every call behind them, a
/// heartbeat too, past an election timeout if they wait as long (thoth-ng-5eyq.129). The bytes of the
/// writes among them are bounded by what the Node that sends them may hold of its clients'
/// (`server.request_bytes`), as they were; a call's own state, some 10 KiB at the two ends, by this
/// alone: 0.7 GB at most a connection.
const MAX_CALLS: u32 = 1 << 16;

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
/// serves, and the client its calls go through. Both hold the cluster key. Its calls go over
/// `C`'s connections: TCP's, or a test's own ([`Http2::over`]).
pub struct Http2<C = HttpConnector> {
    /// The hash of the cluster key, which every call received must hold.
    key: blake3::Hash,
    /// `None` until the Node serves: a call is answered 503 until then.
    handler: Mutex<Option<Handler>>,
    client: Http2Client<C>,
}

/// Its connections are `C`'s: a test's own, or TCP's.
#[derive(Clone)]
struct Http2Client<C = HttpConnector> {
    client: Client<C, Full<Bytes>>,
    /// `Bearer <cluster key>`, sent on every call.
    bearer: HeaderValue,
    /// The runtime every call runs on; `None` when made outside one: the caller's.
    runtime: Option<Handle>,
    /// The addresses looked for ([`Self::look`]).
    looked: Arc<watch::Sender<Looked>>,
}

/// Each address looked for: whether it is gone, or not known yet, and when a call last asked for it.
type Looked = HashMap<String, (bool, Instant)>;

impl Http2 {
    /// The side of a Node holding the cluster key `key`, its calls run on the runtime this
    /// runs on. Refused if a header cannot carry the key.
    pub fn new(key: &str) -> Result<Arc<Self>, String> {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
        Self::over(key, connector)
    }
}

impl<C: Connect + Clone + Send + Sync + 'static> Http2<C> {
    /// [`Http2::new`], its connections made by `connector`, but for that of a call over a new one
    /// ([`Transport::call_fresh`]), TCP's always. Public for tests only.
    #[doc(hidden)]
    pub fn over(key: &str, connector: C) -> Result<Arc<Self>, String> {
        let bearer = HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|_| "the cluster key holds a character a header cannot carry")?;
        Ok(Arc::new(Self {
            key: blake3::hash(key.as_bytes()),
            handler: Mutex::default(),
            client: Http2Client::over(connector, bearer),
        }))
    }

    /// The cluster listener's routes: a call, authenticated, answered by the handler served.
    pub fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/", post(call::<C>))
            .with_state(Arc::clone(self))
    }

    /// Serves the calls that come to `listener`, for ever. As [`axum::serve`] does, but for the
    /// calls a connection carries at once ([`MAX_CALLS`]), which it has no setting for.
    pub async fn listen<L>(self: Arc<Self>, mut listener: L) -> std::io::Result<()>
    where
        L: axum::serve::Listener,
    {
        let router = self.router();
        loop {
            let (io, _) = listener.accept().await;
            let router = router.clone();
            tokio::spawn(async move {
                let answer = move |request: axum::http::Request<Incoming>| {
                    router.clone().oneshot(request.map(axum::body::Body::new))
                };
                let mut builder = auto::Builder::new(TokioExecutor::new());
                builder.http2().max_concurrent_streams(MAX_CALLS);
                let served = builder.serve_connection(TokioIo::new(io), service_fn(answer));
                // A connection closed or broken: its calls are unanswered at the other end.
                let _ = served.await;
            });
        }
    }

    fn handler(&self) -> Option<Handler> {
        self.handler
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

impl<C: Connect + Clone + Send + Sync + 'static> Network for Http2<C> {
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
async fn call<C>(State(network): State<Arc<Http2<C>>>, request: Request) -> Response
where
    C: Connect + Clone + Send + Sync + 'static,
{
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
    /// Nothing comes back from it: no connection was made in [`CONNECT_TIMEOUT`], its host or its
    /// network is not reached, or a ping on a connection went unanswered.
    Gone,
    /// Its host answers: it refused the connection, or took it and closed it.
    Answers,
    /// Nothing: the call waited for a connection another was making, which that other gave up, as a
    /// Raft message at its own deadline, or which failed it. It was not sent.
    Unsent,
    /// Nothing: no connection was made for an error of this Node, out of files or of ports, of the
    /// Node's name, or another that does not say whether its host is there.
    Nothing,
}

fn told(e: &legacy::Error) -> Told {
    let causes = || std::iter::successors(e.source(), |e| (**e).source());
    if causes().any(|e| e.is::<pool::Error>()) {
        return Told::Unsent;
    }
    if !e.is_connect() {
        let unanswered = |e: &hyper::Error| e.is_timeout();
        return match causes().any(|e| e.downcast_ref().is_some_and(unanswered)) {
            true => Told::Gone,
            false => Told::Answers,
        };
    }
    let mut kinds = causes().filter_map(|e| Some(e.downcast_ref::<std::io::Error>()?.kind()));
    match kinds.next() {
        Some(ErrorKind::TimedOut | ErrorKind::HostUnreachable | ErrorKind::NetworkUnreachable) => {
            Told::Gone
        }
        Some(ErrorKind::ConnectionRefused) => Told::Answers,
        _ => Told::Nothing,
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

impl<C: Connect + Clone + Send + Sync + 'static> Http2Client<C> {
    /// A client whose connections `connector` makes, its calls run on the runtime this runs on.
    fn over(connector: C, bearer: HeaderValue) -> Self {
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .timer(TokioTimer::new())
            .http2_keep_alive_interval(KEEP_ALIVE_INTERVAL)
            .http2_keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
            .http2_keep_alive_while_idle(true)
            .build(connector);
        Self {
            client,
            bearer,
            runtime: Handle::try_current().ok(),
            looked: Arc::default(),
        }
    }

    /// Looks for the Node at `to`: asks it for a page it does not serve, answered 405 before any
    /// handler, until something answers there or refuses the connection, or no call asks for it any
    /// more ([`LOOK_UNASKED`]); it leaves `looked` then. Its connection is the one kept for the
    /// calls after it. An attempt that tells nothing, as one held past [`KEEP_ALIVE_TIMEOUT`] by a
    /// proxy that answers pings for a Node gone, neither marks nor clears it: the next is made. Not
    /// known gone yet, it is looked for no more then, and the calls that waited try for themselves.
    async fn look(client: Client<C, Full<Bytes>>, looked: Weak<watch::Sender<Looked>>, to: String) {
        loop {
            let next = Instant::now() + LOOK_EVERY;
            let page = axum::http::Request::get(format!("http://{to}/")).body(Full::default());
            let asked = client.request(page.expect("a call was made to it"));
            let told = match tokio::time::timeout(KEEP_ALIVE_TIMEOUT, asked).await {
                Ok(Ok(_)) => Told::Answers,
                Ok(Err(e)) => told(&e),
                Err(_) => Told::Nothing,
            };
            let Some(looked) = looked.upgrade() else {
                return;
            };
            if told == Told::Gone {
                mark(&looked, &to);
            }
            let over = |(gone, asked): &(bool, Instant)| match told {
                Told::Answers => true,
                Told::Nothing if !gone => true,
                _ => asked.elapsed() >= LOOK_UNASKED,
            };
            if looked.borrow().get(&to).is_none_or(over) {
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

    /// Has the Node at `to` looked for ([`Self::look`]), unless it is already, until the last client
    /// of this Node's side of the network is dropped: the task then ends, and lets go of the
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
        let look = Self::look(self.client.clone(), looked, to.to_owned());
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

impl<C: Connect + Clone + Send + Sync + 'static> Transport for Http2Client<C> {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
        let (this, at, request) = (self.clone(), to.to_owned(), Bytes::from(request));
        self.run(to, async move {
            let (to, mut again) = (at, false);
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
                    // Once more, the Node looked for meanwhile in the full time a connection may
                    // take, where the call failed as if that had passed; not again, as at an address
                    // that refuses connections each try would fail all but one of those waiting.
                    Told::Unsent if !again => {
                        this.look_for(&to);
                        again = true;
                        continue;
                    }
                    Told::Gone => {
                        this.look_for(&to);
                        mark(&this.looked, &to);
                    }
                    Told::Unsent | Told::Answers | Told::Nothing => {}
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
    use crate::file_copy::{fetch, CopyError};
    use axum::serve::ListenerExt;
    use futures_util::future::join_all;
    use hyper_util::client::legacy::connect::{Connected, Connection};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use thoth_engine::fs::{Fs, RealFs};
    use tokio::io::DuplexStream;
    use tower::ServiceExt;

    /// What becomes of a connection to a [`Script`]'s Node, and of what is sent on one.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Host {
        /// The Node answers each call with itself.
        Serves,
        /// As [`Host::Serves`], a connection taking a second to make, as when its first SYN is lost.
        Slow,
        /// Gone: no connection is made, and nothing comes back on one made before.
        Silent,
        /// Takes connections and answers their pings, and no request, as a proxy before a Node gone.
        Holds,
        /// No connection is made, for this error, or for this one of the operating system.
        Fails(ErrorKind),
        FailsOs(i32),
    }

    /// A Node as a test has it, its connections in this process: with time paused, each wait takes
    /// exactly its time, however slow the machine.
    struct Script {
        host: watch::Sender<Host>,
        /// The connections begun to it.
        attempts: AtomicUsize,
        /// The calls that reached it.
        calls: AtomicUsize,
    }

    /// One end of a connection to a [`Script`]'s Node.
    struct Wire(TokioIo<DuplexStream>);

    impl Connection for Wire {
        fn connected(&self) -> Connected {
            Connected::new()
        }
    }

    impl hyper::rt::Read for Wire {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            into: hyper::rt::ReadBufCursor<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, into)
        }
    }

    impl hyper::rt::Write for Wire {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, bytes)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    impl Script {
        async fn connect(self: Arc<Self>) -> std::io::Result<Wire> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            let host = *self.host.borrow();
            tokio::time::sleep(match host {
                Host::Silent => CONNECT_TIMEOUT,
                Host::Slow => Duration::from_secs(1),
                _ => Duration::from_millis(1),
            })
            .await;
            match host {
                Host::Silent => return Err(ErrorKind::TimedOut.into()),
                Host::Fails(kind) => return Err(kind.into()),
                Host::FailsOs(code) => return Err(std::io::Error::from_raw_os_error(code)),
                Host::Serves | Host::Slow | Host::Holds => {}
            }
            let (here, there) = tokio::io::duplex(1 << 16);
            tokio::spawn(self.serve(there));
            Ok(Wire(TokioIo::new(here)))
        }

        /// The cluster listener's side of the connection `wire`, which stands still while the host
        /// is silent.
        async fn serve(self: Arc<Self>, wire: DuplexStream) {
            let network = Http2::new("the-key").unwrap();
            network.serve("", Arc::new(|request| Box::pin(async move { request })));
            let (router, this) = (network.router(), Arc::clone(&self));
            let answer = move |request: axum::http::Request<Incoming>| {
                let (router, this) = (router.clone(), Arc::clone(&this));
                async move {
                    let call = request.method() == axum::http::Method::POST;
                    this.calls.fetch_add(usize::from(call), Ordering::SeqCst);
                    let holds = *this.host.borrow() == Host::Holds;
                    if holds {
                        std::future::pending::<()>().await;
                    }
                    router.oneshot(request.map(axum::body::Body::new)).await
                }
            };
            let served = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(wire), hyper::service::service_fn(answer));
            tokio::pin!(served);
            let mut host = self.host.subscribe();
            loop {
                let silent = *host.borrow_and_update() == Host::Silent;
                tokio::select! {
                    _ = &mut served, if !silent => return,
                    changed = host.changed() => changed.unwrap(),
                }
            }
        }

        fn attempts(&self) -> usize {
            self.attempts.load(Ordering::SeqCst)
        }
    }

    /// Where a [`Script`]'s Node is.
    const AT: &str = "node:1";

    /// A Node whose host does `host`, and another's side of the network, which calls it.
    fn scripted(
        host: Host,
    ) -> (
        Arc<Script>,
        Http2Client<impl Connect + Clone + Send + Sync + 'static>,
    ) {
        let script = Arc::new(Script {
            host: watch::Sender::new(host),
            attempts: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
        });
        let of = Arc::clone(&script);
        let connector =
            tower::service_fn(move |_: axum::http::Uri| Box::pin(Arc::clone(&of).connect()));
        let bearer = HeaderValue::from_static("Bearer the-key");
        (script, Http2Client::over(connector, bearer))
    }

    /// How `call` ends, and how long after it was made.
    async fn timed(call: Answer) -> (Answered, Duration) {
        let asked = Instant::now();
        (call.await, asked.elapsed())
    }

    fn unreachable() -> Answered {
        Err(CallError::Unreachable(AT.into()))
    }

    /// The tasks of this test's runtime, itself not counted.
    fn tasks() -> usize {
        Handle::current().metrics().num_alive_tasks()
    }

    /// thoth-ng-5eyq.107: a Node is gone by an error that says its host is not there: no connection
    /// made in time, no route to it. By no other: a connection refused or reset, no file (EMFILE,
    /// ENFILE) or port left here, or one that says neither, each call tries, and the next is
    /// answered once the Node serves.
    #[tokio::test(start_paused = true)]
    async fn a_node_is_gone_by_an_error_that_speaks_of_its_host_alone() {
        for (host, gone) in [
            (Host::Fails(ErrorKind::TimedOut), true),
            (Host::Fails(ErrorKind::HostUnreachable), true),
            (Host::Fails(ErrorKind::NetworkUnreachable), true),
            (Host::Fails(ErrorKind::ConnectionRefused), false),
            (Host::Fails(ErrorKind::ConnectionReset), false),
            (Host::Fails(ErrorKind::AddrNotAvailable), false),
            (Host::Fails(ErrorKind::Other), false),
            (Host::FailsOs(24), false),
            (Host::FailsOs(23), false),
        ] {
            let (script, client) = scripted(host);
            for n in 1..=3 {
                assert_eq!(client.call(AT, vec![1]).await, unreachable(), "{host:?}");
                assert_eq!(client.looked.borrow().contains_key(AT), gone, "{host:?}");
                if !gone {
                    assert_eq!(script.attempts(), n, "{host:?}");
                }
            }
            script.host.send_replace(Host::Serves);
            if !gone {
                assert_eq!(client.call(AT, vec![1]).await, Ok(vec![1]), "{host:?}");
            }
        }
    }

    /// The same of errors a machine makes: a refused connection, and a name no resolver takes, longer
    /// than one may be.
    #[tokio::test]
    async fn a_node_that_refuses_connections_or_whose_name_does_not_resolve_is_not_gone() {
        let network = Http2::new("the-key").unwrap();
        for to in ["127.0.0.1:1", &format!("{}.invalid:1", "x".repeat(64))] {
            let failed = network.client.call(to, vec![1]).await;
            assert_eq!(failed, Err(CallError::Unreachable(to.into())));
            assert!(network.client.looked.borrow().is_empty(), "{to}");
        }
    }

    /// thoth-ng-5eyq.107: the calls that waited for a connection its host refused fail together, a few
    /// attempts later: each tries once more, not until it makes the attempt itself, one at a time.
    #[tokio::test(start_paused = true)]
    async fn many_calls_to_a_node_that_refuses_connections_make_a_handful_of_attempts() {
        let (script, client) = scripted(Host::Fails(ErrorKind::ConnectionRefused));
        let calls = (0..100).map(|_| client.call(AT, vec![1]));
        for failed in join_all(calls).await {
            assert_eq!(failed, unreachable());
        }
        assert!(script.attempts() <= 5, "{} attempts", script.attempts());
    }

    /// thoth-ng-5eyq.107: a call that waits for a connection another call was making, which gave up at
    /// its own deadline, as a Raft message does after 375 ms, is not failed with it: an attempt of
    /// the full time a connection may take is made for it. A Node slow to connect answers it, and one
    /// gone is found so, though a Raft message begins each attempt. Before, the call failed with the
    /// message, and so did the next, again and again.
    #[tokio::test(start_paused = true)]
    async fn a_call_is_not_failed_by_the_deadline_of_another_that_was_making_its_connection() {
        for (host, answer, takes) in [
            (Host::Slow, Ok(vec![2]), Duration::from_secs(1)),
            (Host::Silent, unreachable(), CONNECT_TIMEOUT),
        ] {
            let (_script, client) = scripted(host);
            let raft = {
                let client = client.clone();
                tokio::spawn(async move {
                    loop {
                        let message = client.call(AT, vec![1]);
                        let _ = tokio::time::timeout(Duration::from_millis(375), message).await;
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                })
            };
            tokio::time::sleep(Duration::from_millis(50)).await;
            let (answered, took) = timed(client.call(AT, vec![2])).await;
            assert_eq!(answered, answer, "{host:?}: {took:?}");
            // From where the message gave up.
            let after = took - Duration::from_millis(325);
            assert!(after >= takes, "{host:?}: {took:?}");
            assert!(
                after < takes + Duration::from_millis(50),
                "{host:?}: {took:?}"
            );
            raft.abort();
            let (again, took) = timed(client.call(AT, vec![2])).await;
            assert_eq!((again, took), (answer, Duration::ZERO), "{host:?}");
        }
    }

    /// thoth-ng-5eyq.107: a Node that answers nothing more on the connection kept to it is gone once a
    /// ping went unanswered, and each call after fails at once; once its host is back, it is called
    /// again within an attempt to reach it, over the connection that made: no call makes another.
    #[tokio::test(start_paused = true)]
    async fn a_node_silent_on_its_connection_is_gone_until_it_answers_again() {
        let (script, client) = scripted(Host::Serves);
        assert_eq!(client.call(AT, vec![1]).await, Ok(vec![1]));
        script.host.send_replace(Host::Silent);
        let (silent, took) = timed(client.call(AT, vec![2])).await;
        assert_eq!(silent, Err(CallError::Unanswered(AT.into())));
        assert!(took <= KEEP_ALIVE_INTERVAL + KEEP_ALIVE_TIMEOUT, "{took:?}");
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let gone = timed(client.call(AT, vec![3])).await;
            assert_eq!(gone, (unreachable(), Duration::ZERO));
        }
        script.host.send_replace(Host::Serves);
        let back = Instant::now();
        while client.call(AT, vec![4]).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (took, made) = (back.elapsed(), script.attempts());
        assert!(took <= CONNECT_TIMEOUT + LOOK_EVERY, "{took:?}");
        for _ in 0..3 {
            assert_eq!(client.call(AT, vec![5]).await, Ok(vec![5]));
        }
        assert_eq!(script.attempts(), made);
        assert!(client.looked.borrow().is_empty());
    }

    /// thoth-ng-5eyq.107: an attempt to reach a Node gone that a proxy before it takes, answering its
    /// pings and holding its request, ends by itself and tells nothing: the Node is gone still, and
    /// called again once an attempt after is answered. A Node not known gone, whose attempt ends so,
    /// is called: the call that waited is sent, as it would have been without an attempt. Without
    /// that end, the first held, no other was made and neither came.
    #[tokio::test(start_paused = true)]
    async fn an_attempt_to_reach_a_node_that_a_proxy_holds_tells_nothing_and_ends() {
        let (script, client) = scripted(Host::Silent);
        assert_eq!(client.call(AT, vec![1]).await, unreachable());
        script.host.send_replace(Host::Holds);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let gone = timed(client.call(AT, vec![1])).await;
        assert_eq!(gone, (unreachable(), Duration::ZERO));
        script.host.send_replace(Host::Serves);
        tokio::time::sleep(KEEP_ALIVE_TIMEOUT + LOOK_EVERY).await;
        assert_eq!(client.call(AT, vec![1]).await, Ok(vec![1]));

        let (script, client) = scripted(Host::Silent);
        let given_up = tokio::time::timeout(Duration::from_millis(375), client.call(AT, vec![1]));
        let given_up = tokio::spawn(given_up);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let waits = tokio::spawn(client.call(AT, vec![2]));
        script.host.send_replace(Host::Holds);
        assert!(given_up.await.unwrap().is_err());
        tokio::time::sleep(KEEP_ALIVE_TIMEOUT + LOOK_EVERY).await;
        assert_eq!(script.calls.load(Ordering::SeqCst), 1, "never sent");
        assert!(client.looked.borrow().is_empty() && !waits.is_finished());
    }

    /// thoth-ng-5eyq.107: an address is looked for while calls ask for it, and no more once none did
    /// for 10 minutes, as that of a Node that left the cluster: the next waits for a connection again.
    #[tokio::test(start_paused = true)]
    async fn a_node_gone_no_call_asks_for_is_looked_for_no_more_after_ten_minutes() {
        let (_script, client) = scripted(Host::Silent);
        let took = || async { timed(client.call(AT, vec![1])).await.1.as_secs() };
        assert_eq!(took().await, 2);
        for _ in 0..3 {
            tokio::time::sleep(LOOK_UNASKED - Duration::from_secs(10)).await;
            assert_eq!((took().await, tasks()), (0, 1), "asked for");
        }
        tokio::time::sleep(LOOK_UNASKED + Duration::from_secs(5)).await;
        assert_eq!(tasks(), 0, "looked for still");
        assert_eq!(took().await, 2);
    }

    /// thoth-ng-5eyq.107: a Node's stop ends the task that looks for another gone, and lets go of what
    /// it holds: once the last of its side of the network is dropped, in the middle of an attempt, no
    /// task is left.
    #[tokio::test(start_paused = true)]
    async fn a_node_stopped_looks_for_no_other() {
        let (_script, client) = scripted(Host::Silent);
        assert_eq!(client.call(AT, vec![1]).await, unreachable());
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(tasks(), 1);
        drop(client);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(tasks(), 0);
    }

    /// thoth-ng-5eyq.107: a file's copy goes on asking a source gone for as long as when each call to
    /// it waited for a connection, about 18 s, or 23 s from when a connection kept to it went silent,
    /// as a Move's copy begun again loses all it had; one whose source refuses connections gives up
    /// after about 2 s, as before. Exact, as nothing but its waits takes time paused.
    #[tokio::test(start_paused = true)]
    async fn a_file_copy_waits_out_a_source_gone_as_long_as_before() {
        let refuses = Host::Fails(ErrorKind::ConnectionRefused);
        for (kept, host, takes) in [
            (false, Host::Silent, 18),
            (true, Host::Silent, 23),
            (false, refuses, 2),
        ] {
            let (script, client) = scripted(if kept { Host::Serves } else { host });
            if kept {
                assert_eq!(client.call(AT, vec![1]).await, Ok(vec![1]));
                script.host.send_replace(host);
            }
            let dir = tempfile::tempdir().unwrap();
            let (fs, to): (Arc<dyn Fs>, _) = (Arc::new(RealFs), dir.path().join("copy"));
            let asked = Instant::now();
            let copied = fetch(&fs, &client, AT, "f", (&[0; 32], 1), &to).await;
            let given_up = matches!(copied, Err(CopyError::Unreachable(_)));
            assert!(given_up, "{host:?}: {copied:?}");
            assert_eq!(asked.elapsed().as_secs(), takes, "{host:?}, kept {kept}");
        }
    }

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
        tokio::spawn(network.listen(listener));
        (address, accepted)
    }

    /// thoth-ng-5eyq.129: calls that wait on the Node they reach, as writes do for its Ingest
    /// throttle, hold up no other on the connection they share, a heartbeat of a Replication group
    /// among them, however many they are. Fails with hyper's own limit, 200 calls at once: the
    /// next waits until one of those is answered.
    #[tokio::test]
    async fn three_hundred_calls_waiting_on_a_node_hold_up_no_other_to_it() {
        let network = Http2::new("the-key").unwrap();
        let (waiting, done) = (Arc::new(AtomicUsize::new(0)), watch::Sender::new(false));
        let (counted, until) = (Arc::clone(&waiting), done.subscribe());
        let handler: Handler = Arc::new(move |request: Vec<u8>| {
            let (counted, mut until) = (Arc::clone(&counted), until.clone());
            Box::pin(async move {
                if request == [0] {
                    counted.fetch_add(1, Ordering::SeqCst);
                    until.wait_for(|done| *done).await.unwrap();
                }
                request
            })
        });
        network.serve("", handler);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = listener.local_addr().unwrap().to_string();
        tokio::spawn(network.listen(listener));
        let transport = Http2::new("the-key").unwrap().transport("");
        let held: Vec<_> = (0..300)
            .map(|_| tokio::spawn(transport.call(&to, vec![0])))
            .collect();
        let all = async {
            while waiting.load(Ordering::SeqCst) < held.len() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            transport.call(&to, vec![1]).await
        };
        let other = tokio::time::timeout(Duration::from_secs(10), all).await;
        let waited = waiting.load(Ordering::SeqCst);
        assert_eq!(other, Ok(Ok(vec![1])), "{waited} waiting");
        done.send_replace(true);
        for call in held {
            assert_eq!(call.await.unwrap(), Ok(vec![0]));
        }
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

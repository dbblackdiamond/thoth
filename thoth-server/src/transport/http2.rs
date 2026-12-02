//! The cluster listener and its client: the [`Network`] between Nodes in separate processes
//! (clustering design section 4). A call is `POST /` over HTTP/2 without TLS (h2c), its body
//! the request's CBOR and the answer's. It carries the cluster key as
//! `Authorization: Bearer <key>`, and the listener answers one without it, or with another, 401
//! before it reads the body. The client keeps one connection per Node, each call a stream on it;
//! a call over a new connection ([`Transport::call_fresh`]) makes one of its own, closed once
//! answered. A call fails unreachable only when no connection to the Node can be made; once one
//! is, a status other than 200 or 401, a late answer or a failed one is unanswered.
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
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::fmt::Display;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thoth_format::limits::MAX_BATCH_BYTES;

/// The largest request the listener reads: a shard op's append carries up to a batch's bytes.
pub const MAX_MESSAGE_BYTES: usize = 2 * MAX_BATCH_BYTES;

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
}

impl Http2 {
    /// The side of a Node holding the cluster key `key`. Refused if a header cannot carry it.
    pub fn new(key: &str) -> Result<Arc<Self>, String> {
        let bearer = HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|_| "the cluster key holds a character a header cannot carry")?;
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .build(connector);
        Ok(Arc::new(Self {
            key: blake3::hash(key.as_bytes()),
            handler: Mutex::default(),
            client: Http2Client { client, bearer },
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

impl Http2Client {
    /// `request` as a call to the Node at `to`; unreachable when `to` makes no URI.
    fn post(
        &self,
        to: &str,
        request: Vec<u8>,
    ) -> Result<axum::http::Request<Full<Bytes>>, CallError> {
        axum::http::Request::post(format!("http://{to}/"))
            .header(AUTHORIZATION, self.bearer.clone())
            .header(CONTENT_TYPE, "application/cbor")
            .body(Full::new(Bytes::from(request)))
            .map_err(|e| failed(to, &e, CallError::Unreachable))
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
        let (this, to) = (self.clone(), to.to_owned());
        Box::pin(async move {
            let request = this.post(&to, request)?;
            match this.client.request(request).await {
                Ok(response) => answer(&to, response).await,
                Err(e) if e.is_connect() => Err(failed(&to, &e, CallError::Unreachable)),
                Err(e) => Err(failed(&to, &e, CallError::Unanswered)),
            }
        })
    }

    fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer {
        let (this, to) = (self.clone(), to.to_owned());
        Box::pin(async move {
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
}

//! The cluster listener and its client: the [`Network`] between Nodes in separate processes
//! (clustering design section 4). A call is `POST /` over HTTP/2 without TLS (h2c), its body
//! the request's CBOR and the answer's. It carries the cluster key as
//! `Authorization: Bearer <key>`, and the listener answers one without it, or with another, 401
//! before it reads the body. The client keeps one connection per Node, each call a stream on it.
use super::{Answer, CallError, Handler, Network, Transport};
use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use std::sync::{Arc, Mutex};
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

impl Transport for Http2Client {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
        let (this, to) = (self.clone(), to.to_owned());
        Box::pin(async move {
            let unreachable = |e: &dyn std::fmt::Display| {
                tracing::debug!(to, error = %e, "a call to another Node failed");
                CallError::Unreachable(to.clone())
            };
            let request = axum::http::Request::post(format!("http://{to}/"))
                .header(AUTHORIZATION, this.bearer)
                .header(CONTENT_TYPE, "application/cbor")
                .body(Full::new(Bytes::from(request)))
                .map_err(|e| unreachable(&e))?;
            let response = this.client.request(request).await;
            let response = response.map_err(|e| unreachable(&e))?;
            match response.status() {
                StatusCode::OK => {}
                StatusCode::UNAUTHORIZED => return Err(CallError::Refused(to)),
                status => return Err(unreachable(&status)),
            }
            let body = response.into_body().collect().await;
            Ok(body.map_err(|e| unreachable(&e))?.to_bytes().to_vec())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::IntoFuture;

    /// A listener on a free loopback port holding `key`, serving an echo once `serving`.
    async fn listener(key: &str, serving: bool) -> String {
        let network = Http2::new(key).unwrap();
        if serving {
            let echo: Handler = Arc::new(|request| Box::pin(async move { request }));
            network.serve("", echo);
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(axum::serve(listener, network.router()).into_future());
        address
    }

    #[tokio::test]
    async fn a_call_without_the_cluster_key_or_with_another_is_refused() {
        let to = listener("the-key", true).await;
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
        // A Node not serving yet, and no Node at all, are unreachable.
        let starting = listener("the-key", false).await;
        let unreachable = Err(CallError::Unreachable(starting.clone()));
        assert_eq!(
            Http2::new("the-key")
                .unwrap()
                .transport("")
                .call(&starting, vec![])
                .await,
            unreachable
        );
        let nowhere = "127.0.0.1:1".to_owned();
        assert_eq!(
            Http2::new("the-key")
                .unwrap()
                .transport("")
                .call(&nowhere, vec![])
                .await,
            Err(CallError::Unreachable(nowhere))
        );
        assert!(Http2::new("a\nkey").is_err());
    }
}

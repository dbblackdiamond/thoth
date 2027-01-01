//! Nodes over the real network, HTTP/2 on loopback, and what comes between them.
use std::collections::HashMap;
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thoth_engine::fs::RealFs;
use thoth_server::catalog::Cluster;
use thoth_server::config::Config;
use thoth_server::coordinator::Coordinator;
use thoth_server::transport::http2::Http2;
use thoth_server::transport::{Answer, Handler, Network, Transport};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::runtime::Runtime;

/// Addresses a Node's calls go to in place of others, as a test sets them.
pub type Routes = Arc<Mutex<HashMap<String, String>>>;

/// Counts the calls a Node makes, by where they go and what they carry, before each is sent.
pub type Count = Arc<dyn Fn(&str, &[u8]) + Send + Sync>;

/// A Node's side of the real network, each call to an address in `Routes` sent where it says, and
/// counted.
struct Rerouted(Arc<Http2>, Routes, Count);
struct ReroutedCalls(Arc<dyn Transport>, Routes, Count);

impl Network for Rerouted {
    fn serve(&self, address: &str, handler: Handler) {
        self.0.serve(address, handler)
    }

    fn transport(&self, address: &str) -> Arc<dyn Transport> {
        Arc::new(ReroutedCalls(
            self.0.transport(address),
            Arc::clone(&self.1),
            Arc::clone(&self.2),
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
        (self.2)(to, &request);
        self.0.call(&self.to(to), request)
    }

    fn while_gone(&self, to: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.0.while_gone(&self.to(to))
    }

    fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer {
        self.0.call_fresh(&self.to(to), request, wait)
    }
}

/// A Node configured `config` on the real network, holding a cluster key, its cluster listener on a
/// free loopback port served on `rt`, its calls rerouted by `routes`: the Node, and its address.
pub fn real_node(rt: &Runtime, config: &Config, routes: &Routes) -> (Arc<Coordinator>, String) {
    counted_node(rt, config, routes, Arc::new(|_, _| {}))
}

/// [`real_node`], its calls counted by `count`.
pub fn counted_node(
    rt: &Runtime,
    config: &Config,
    routes: &Routes,
    count: Count,
) -> (Arc<Coordinator>, String) {
    const KEY: &str = "cluster-key-for-tests";
    let (http2, address) = rt.block_on(async {
        let http2 = Http2::new(KEY).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(axum::serve(listener, http2.router()).into_future());
        (http2, address)
    });
    let cluster = Cluster {
        network: Arc::new(Rerouted(http2, Arc::clone(routes), count)),
        key: Some(blake3::hash(KEY.as_bytes())),
        offers: Arc::default(),
    };
    let node = Coordinator::open_in(Arc::new(RealFs), config, cluster, Some(address.clone()));
    (node.unwrap(), address)
}

/// A listener relaying each connection it takes ([`relay`]).
pub struct Relay {
    /// Its address.
    pub at: String,
    /// Set, it relays nothing more, either way, and holds its connections open, taking others, as
    /// a host gone without closing them whose listener's queue has room.
    pub frozen: Arc<AtomicBool>,
    /// The bytes a second each connection carries each way, at most; 0 for no limit.
    pub rate: Arc<AtomicUsize>,
    /// The searches' rounds sent to it.
    pub searches: Arc<AtomicUsize>,
}

/// A [`Relay`] to `to`, on `rt`.
pub fn relay(rt: &Runtime, to: String) -> Relay {
    let listener = rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let relay = Relay {
        at: listener.local_addr().unwrap().to_string(),
        frozen: Arc::default(),
        rate: Arc::default(),
        searches: Arc::default(),
    };
    let (frozen, searches) = (Arc::clone(&relay.frozen), Arc::clone(&relay.searches));
    let rate = Arc::clone(&relay.rate);
    rt.spawn(async move {
        while let Ok((inbound, _)) = listener.accept().await {
            let (to, searches) = (to.clone(), Arc::clone(&searches));
            let (frozen, rate) = (Arc::clone(&frozen), Arc::clone(&rate));
            tokio::spawn(async move {
                let Ok(outbound) = TcpStream::connect(&to).await else {
                    return;
                };
                let answers = AtomicUsize::new(0);
                let (from_in, to_in) = inbound.into_split();
                let (from_out, to_out) = outbound.into_split();
                tokio::join!(
                    one_way(from_in, to_out, (&frozen, &rate), &searches),
                    one_way(from_out, to_in, (&frozen, &rate), &answers)
                );
            });
        }
    });
    relay
}

/// What `from` sends, written to `to` unless `frozen`, at `rate` bytes a second; the searches'
/// rounds in it counted, each a shard op whose CBOR names it `Search`.
async fn one_way(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    (frozen, rate): (&AtomicBool, &AtomicUsize),
    searches: &AtomicUsize,
) {
    let mut bytes = vec![0; 1 << 16];
    let mut free = tokio::time::Instant::now();
    while let Ok(n @ 1..) = from.read(&mut bytes).await {
        if let rate @ 1.. = rate.load(Ordering::SeqCst) {
            let takes = Duration::from_secs_f64(n as f64 / rate as f64);
            free = free.max(tokio::time::Instant::now()) + takes;
            tokio::time::sleep_until(free).await;
        }
        let rounds = bytes[..n].windows(7).filter(|w| w == b"\x66Search");
        searches.fetch_add(rounds.count(), Ordering::SeqCst);
        if !frozen.load(Ordering::SeqCst) && to.write_all(&bytes[..n]).await.is_err() {
            return;
        }
    }
    if frozen.load(Ordering::SeqCst) {
        // Neither side sees the other close.
        std::future::pending::<()>().await;
    }
}

/// An address to which no connection is made, its SYN never answered, as a stopped pod's old
/// address leaves it: on Linux, a listener whose accept queue is full, which drops a SYN; on
/// macOS, which resets one instead, 127.0.0.2, not an address of the machine there. Returned
/// with what keeps it so; checked.
pub async fn silent() -> (String, TcpListener, Vec<TcpStream>) {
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

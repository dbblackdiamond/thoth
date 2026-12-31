//! The Nodes of one process over the real network code (thoth-ng-5eyq.107): each Node's calls go
//! through [`Http2`]'s client and its cluster listener's routes, on a runtime of its own as a
//! Server's, over connections carried here as TCP carries them. The [`InMemoryNetwork`] the
//! simulation drives still says which messages are lost, cut off or delayed, and holds each Node's
//! handler; here a message is what a socket was written at once, a flight.
//!
//! - A flight lost, or sent into a cut, is sent again [`RESEND`] later, then after twice as long
//!   each time: loss is delay, and what a cut held arrives after it ended, late. Flights arrive in
//!   the order they were sent, each no sooner than its own delay, [`WINDOW`] bytes under way each
//!   way at most.
//! - A connection takes a message each way to make, sent again [`REOPEN`] later, and fails as one
//!   over TCP past [`CONNECT_TIMEOUT`]. So a cut one way lets none be made, though what the other way
//!   carries on one made before still arrives.
//! - A process that ends closes its connections, and its host refuses others. One whose power is cut
//!   ([`Process::end`], its Node cut off first) says nothing: what it sent that had not arrived is
//!   gone, and once its host is back it closes each connection it hears on.
use super::*;
use axum::http::Uri;
use hyper_util::rt::TokioIo;
use std::future::{pending, Future, IntoFuture};
use std::io;
use std::os::unix::net::UnixStream as Socket;
use std::pin::Pin;
use std::sync::{LazyLock, OnceLock};
use thoth_server::transport::http2::{Http2, CONNECT_TIMEOUT};
use thoth_server::transport::{Answer, CallError, Handler, Network, Transport};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::UnixStream;
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

/// As Linux sends a segment again, at the least.
const RESEND: Duration = Duration::from_millis(200);
/// As it sends what opens a connection again.
const REOPEN: Duration = Duration::from_secs(1);
const WINDOW: usize = 256 << 10;
/// The most bytes of a flight.
const FLIGHT: usize = 16 << 10;
/// A Node marked gone was not heard for this long: the 2 s a connection to it may take, less what a
/// timer may be early by. Not read from the product, whose marks it judges ([`Wire::silence`]).
pub const SILENT: Duration = Duration::from_millis(1_900);

/// What carries every connection: it outlives the Nodes at both ends.
static CARRIER: LazyLock<Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("wire")
        .enable_all()
        .build()
        .unwrap()
});

/// Two Nodes, `(by, of)`: the first makes the connections.
type Pair = (String, String);

pub struct Wire {
    network: Arc<InMemoryNetwork>,
    /// The process last started at each address.
    nodes: Mutex<HashMap<String, Listener>>,
    /// When each Node `(by, of)` was brought something of the other on a connection it made, its
    /// making and its end among them.
    heard: Mutex<HashMap<Pair, Vec<Instant>>>,
    /// From when to when something was under way [`SILENT`] or longer, either way, on a connection
    /// each Node `(by, of)` made to the other, or the connection itself was being made.
    stuck: Mutex<HashMap<Pair, Vec<[Instant; 2]>>>,
    start: Instant,
}

/// Something under way since then, on a connection the first Node makes or made to the second, until
/// it is dropped: arrived, or its connection over ([`Wire::stuck`]).
struct UnderWay<'a>(&'a Wire, (&'a str, &'a str), Instant);

impl Drop for UnderWay<'_> {
    fn drop(&mut self) {
        let UnderWay(wire, (by, of), since) = self;
        let now = Instant::now();
        if now.duration_since(*since) >= SILENT {
            let mut stuck = lock(&wire.stuck);
            let times = stuck.entry(((*by).to_owned(), (*of).to_owned()));
            times.or_default().push([*since, now]);
        }
    }
}

/// Where a Node's process takes connections, and whether its power was cut.
#[derive(Clone)]
struct Listener(UnboundedSender<Socket>, Arc<AtomicBool>);

/// A connection's end: its Node's address, its process's power, and its socket.
struct End(String, Arc<AtomicBool>, Socket);

/// A Node's process on the wire: its runtime, which its calls and its listener run on.
pub struct Process {
    runtime: Option<Runtime>,
    dark: Arc<AtomicBool>,
}

impl Process {
    /// It ends, its connections with it: closed, or, its power cut, silent.
    pub fn end(self, power_cut: bool) {
        self.dark.store(power_cut, Ordering::SeqCst);
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Wire {
    pub fn new(network: Arc<InMemoryNetwork>) -> Arc<Self> {
        Arc::new(Self {
            network,
            nodes: Mutex::default(),
            heard: Mutex::default(),
            stuck: Mutex::default(),
            start: Instant::now(),
        })
    }

    /// The process of a Node that starts, its threads named `name`, and its side of the network: it
    /// is reached at the address it serves on.
    pub fn node(self: &Arc<Self>, name: String) -> (Arc<dyn Network>, Process) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name(name)
            .enable_all()
            .build()
            .unwrap();
        let (taken, takes) = unbounded_channel();
        let (dark, at) = (
            Arc::<AtomicBool>::default(),
            Arc::<OnceLock<String>>::default(),
        );
        let connector = {
            let (wire, at, dark) = (Arc::clone(self), Arc::clone(&at), Arc::clone(&dark));
            tower::service_fn(move |to: Uri| {
                let from = (at.get().cloned().unwrap_or_default(), Arc::clone(&dark));
                Box::pin(Arc::clone(&wire).connect(from, to))
            })
        };
        let http2 = {
            let _on = runtime.enter();
            Http2::over(CLUSTER_KEY, connector).unwrap()
        };
        runtime.spawn(axum::serve(Takes(takes), http2.router()).into_future());
        let side = Side {
            wire: Arc::clone(self),
            http2,
            at,
            listener: Listener(taken, Arc::clone(&dark)),
        };
        let runtime = Some(runtime);
        (Arc::new(side), Process { runtime, dark })
    }

    /// A message from `from` to `to`, sent now: resolves as it arrives, sent again each time it is
    /// lost, first after `again`.
    fn message(&self, from: &str, to: &str, mut again: Duration) -> impl Future<Output = ()> {
        let (network, from, to) = (Arc::clone(&self.network), from.to_owned(), to.to_owned());
        let (mut sent, mut delay) = (tokio::time::Instant::now(), network.send(&from, &to));
        async move {
            while delay.is_none() {
                tokio::time::sleep_until(sent + again).await;
                again *= 2;
                (sent, delay) = (tokio::time::Instant::now(), network.send(&from, &to));
            }
            if let Some(delay) = delay.filter(|d| !d.is_zero()) {
                tokio::time::sleep_until(sent + delay).await;
            }
        }
    }

    async fn connect(
        self: Arc<Self>,
        (from, dark): (String, Arc<AtomicBool>),
        to: Uri,
    ) -> io::Result<TokioIo<UnixStream>> {
        let to = to.host().unwrap_or_default().to_owned();
        let made = async {
            self.message(&from, &to, REOPEN).await;
            let node = lock(&self.nodes).get(&to).cloned();
            self.message(&to, &from, REOPEN).await;
            node
        };
        let made = async {
            let _under_way = UnderWay(&self, (&from, &to), Instant::now());
            tokio::time::timeout(CONNECT_TIMEOUT, made).await
        };
        let node = made.await?;
        self.hears(&from, &to);
        let refused = || io::Error::from(io::ErrorKind::ConnectionRefused);
        let Listener(takes, its_dark) = node.ok_or_else(refused)?;
        let ((own, near), (far, its)) = (sockets()?, sockets()?);
        takes.send(its).map_err(|_| refused())?;
        CARRIER.spawn(self.carry(End(from, dark, near), End(to, its_dark, far)));
        UnixStream::from_std(own).map(TokioIo::new)
    }

    /// Carries a connection `near` made to `far` until one's end of it arrives at the other.
    async fn carry(self: Arc<Self>, near: End, far: End) {
        let halves = |s: Socket| UnixStream::from_std(s).unwrap().into_split();
        let (End(near, near_dark, a), End(far, far_dark, b)) = (near, far);
        let ((from_near, to_near), (from_far, to_far)) = (halves(a), halves(b));
        let hears = || self.hears(&near, &far);
        let since = || UnderWay(&self, (&near, &far), Instant::now());
        tokio::select! {
            closed = self.one_way((&near, &near_dark), &far, (from_near, to_far), since, || {}) => {
                if closed {
                    hears();
                }
            }
            _ = self.one_way((&far, &far_dark), &near, (from_far, to_near), since, hears) => {}
        }
    }

    /// Brings `to` what `from` writes to a connection, and its end of it, `arrived` called at each;
    /// or, no process holding `to`'s end any more, tells `from` so: whether it did. Each flight holds
    /// what `since` makes as it is sent, until it arrives.
    async fn one_way<U>(
        &self,
        (from, dark): (&str, &AtomicBool),
        to: &str,
        (mut read, mut write): (OwnedReadHalf, OwnedWriteHalf),
        since: impl Fn() -> U,
        arrived: impl Fn(),
    ) -> bool {
        let (sent, mut under_way) = unbounded_channel();
        let window = Arc::new(tokio::sync::Semaphore::new(WINDOW));
        let sends = async {
            loop {
                let mut bytes = vec![0; FLIGHT];
                let n = read.read(&mut bytes).await.unwrap_or(0);
                bytes.truncate(n);
                let room = Arc::clone(&window).acquire_many_owned(n as u32).await;
                let _ = sent.send((bytes, self.message(from, to, RESEND), (room, since())));
                if n == 0 {
                    return pending().await;
                }
            }
        };
        let arrives = async {
            while let Some((bytes, message, _held)) = under_way.recv().await {
                message.await;
                if dark.load(Ordering::SeqCst) {
                    return pending().await;
                }
                if !bytes.is_empty() && write.write_all(&bytes).await.is_err() {
                    self.message(to, from, RESEND).await;
                    return true;
                }
                arrived();
                if bytes.is_empty() {
                    break;
                }
            }
            false
        };
        tokio::select! {
            () = sends => unreachable!("it ends with the other"),
            closed = arrives => closed,
        }
    }

    fn hears(&self, by: &str, of: &str) {
        let mut heard = lock(&self.heard);
        let times = heard.entry((by.to_owned(), of.to_owned())).or_default();
        times.push(Instant::now());
    }

    /// The longest Node `by` was brought nothing of Node `of`, on the connections it made, up to `at`
    /// or to a second before it, as it may have reached it again before it logged that it was gone;
    /// and how often it was brought something in the 7 s before `at`, for a report. Or, if longer,
    /// how long something was under way between the two in those 7 s ([`Wire::stuck`]): a ping goes
    /// unanswered too while what a cut held before it or its answer arrives, late
    /// (thoth-ng-5eyq.122).
    pub fn silence(&self, by: &str, of: &str, at: Instant) -> (Duration, usize) {
        let heard = lock(&self.heard);
        let times = heard.get(&(by.to_owned(), of.to_owned()));
        let times = times.map_or(&[][..], |t| &t[..t.partition_point(|t| *t <= at)]);
        let since = |s: u64| {
            let from = at.checked_sub(Duration::from_secs(s)).unwrap_or(at);
            times.partition_point(|t| *t < from)
        };
        let before = match since(1) {
            0 => self.start,
            k => times[k - 1],
        };
        let mut silence = Duration::ZERO;
        let mut last = before;
        for t in times[since(1)..].iter().chain([&at]) {
            silence = silence.max(t.saturating_duration_since(last));
            last = *t;
        }
        let stuck = lock(&self.stuck);
        let stuck = stuck.get(&(by.to_owned(), of.to_owned()));
        let lately = at.checked_sub(Duration::from_secs(7)).unwrap_or(at);
        for [from, until] in stuck.into_iter().flatten().filter(|[_, u]| *u >= lately) {
            silence = silence.max((*until).min(at).saturating_duration_since(*from));
        }
        (silence, times.len() - since(7))
    }
}

/// Two ends of a socket, each for the runtime that takes it to register.
fn sockets() -> io::Result<(Socket, Socket)> {
    let (a, b) = Socket::pair()?;
    a.set_nonblocking(true)?;
    b.set_nonblocking(true)?;
    Ok((a, b))
}

/// The connections made to a Node, as its cluster listener takes them.
struct Takes(UnboundedReceiver<Socket>);

impl axum::serve::Listener for Takes {
    type Io = UnixStream;
    type Addr = ();

    async fn accept(&mut self) -> (UnixStream, ()) {
        match self.0.recv().await {
            Some(socket) => (UnixStream::from_std(socket).unwrap(), ()),
            None => pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<()> {
        Ok(())
    }
}

/// A Node's side of the network, at the address it learns once it serves or calls.
struct Side {
    wire: Arc<Wire>,
    http2: Arc<dyn Network>,
    at: Arc<OnceLock<String>>,
    listener: Listener,
}

impl Network for Side {
    fn serve(&self, address: &str, handler: Handler) {
        self.at.get_or_init(|| address.to_owned());
        let (network, at) = (Arc::clone(&self.wire.network), address.to_owned());
        network.serve(address, handler);
        // The handler as a test wrapped it since; none once the Node stopped, its process to end.
        let answers: Handler = Arc::new(move |request| {
            let mut serves = None;
            network.wrap(&at, |handler| {
                serves = Some(Arc::clone(&handler));
                handler
            });
            serves.map_or_else(|| Box::pin(pending()) as _, |handler| handler(request))
        });
        self.http2.serve(address, answers);
        lock(&self.wire.nodes).insert(address.to_owned(), self.listener.clone());
    }

    fn transport(&self, address: &str) -> Arc<dyn Transport> {
        self.at.get_or_init(|| address.to_owned());
        let fresh = self.wire.network.transport(address);
        Arc::new(Calls(self.http2.transport(address), fresh))
    }
}

/// A Node's calls, and those over a new connection.
struct Calls(Arc<dyn Transport>, Arc<dyn Transport>);

impl Transport for Calls {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
        self.0.call(to, request)
    }

    // shortcut: over the in-memory network, as `Http2`'s makes a TCP connection of its own; carried
    // here once a simulation that makes such a call, as a recovery does, runs on the wire
    // (thoth-ng-5eyq.121).
    fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer {
        self.1.call_fresh(to, request, wait)
    }

    fn while_gone(&self, to: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.0.while_gone(to)
    }
}

/// A Node of a test, which answers each request with itself.
struct Echo {
    calls: Arc<dyn Transport>,
    /// The first byte of each request it was sent.
    sent: Arc<Mutex<Vec<u8>>>,
    process: Process,
}

fn echo(wire: &Arc<Wire>, at: &str) -> Echo {
    let (network, process) = wire.node(format!("wire-{at}"));
    let sent = Arc::<Mutex<Vec<u8>>>::default();
    let log = Arc::clone(&sent);
    let answers: Handler = Arc::new(move |request| {
        lock(&log).push(request[0]);
        Box::pin(async move { request })
    });
    network.serve(at, answers);
    Echo {
        calls: network.transport(at),
        sent,
        process,
    }
}

fn wire() -> (Arc<InMemoryNetwork>, Arc<Wire>) {
    let network = InMemoryNetwork::new(1, Faults::default());
    (Arc::clone(&network), Wire::new(network))
}

/// How a call from `from` to `to` ends, and how long after it was made.
fn timed(from: &Echo, to: &str, request: u8) -> (Result<Vec<u8>, CallError>, Duration) {
    let asked = Instant::now();
    let answer = runtime().block_on(from.calls.call(to, vec![request]));
    (answer, asked.elapsed())
}

/// `done` within 20 s, or `what` is not.
fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(ms(5));
    }
}

/// `from` calls `to`, answered. A process of `to`'s ended before: a call sent on the connection made to
/// it, before its close arrived, is unanswered, and the next is made again.
fn answered(from: &Echo, to: &str, request: u8) {
    until("a call is answered", || match timed(from, to, request).0 {
        Err(CallError::Unanswered(_)) => false,
        answer => {
            assert_eq!(answer, Ok(vec![request]));
            true
        }
    });
}

/// thoth-ng-5eyq.122: what is stuck on a connection for [`SILENT`] is a silence too, though other
/// answers arrive on it meanwhile: a ping behind it goes unanswered, and the Node is marked gone.
#[test]
fn what_a_cut_holds_on_a_connection_is_a_silence_while_answers_sent_before_it_arrive() {
    let (network, wire) = wire();
    let (a, b) = (echo(&wire, "a"), echo(&wire, "b"));
    // Each request is answered after as many tenths of a second as it says.
    network.serve(
        "b",
        Arc::new(|request| {
            Box::pin(async move {
                tokio::time::sleep(ms(100) * u32::from(request[0])).await;
                request
            })
        }),
    );
    answered(&a, "b", 0);
    let calls = &a.calls;
    let call = |tenths: u8| calls.call("b", vec![tenths]);
    runtime().block_on(async {
        let answers = futures_util::future::join_all([5, 10, 15, 20, 25].map(call));
        let cut = async {
            tokio::time::sleep(ms(200)).await;
            network.cut_one_way("a", "b");
            let since = Instant::now();
            let held = async { assert_eq!(call(0).await, Ok(vec![0])) };
            let heals = async {
                tokio::time::sleep(ms(2_200)).await;
                network.uncut_one_way("a", "b");
            };
            tokio::join!(held, heals);
            since
        };
        let (answers, since) = tokio::join!(answers, cut);
        assert!(answers.iter().all(Result::is_ok), "{answers:?}");
        let silence = |after: u64| wire.silence("a", "b", since + ms(after)).0;
        assert!(silence(1_000) < SILENT, "{:?}", silence(1_000));
        assert!(silence(2_100) >= SILENT, "{:?}", silence(2_100));
    });
    drop(b);
}

/// Messages lost are sent again, so no call fails; and a delay is a latency: 2 MiB each way under up
/// to 200 ms a flight take seconds, not the 25 s or more each way of one flight at a time.
#[test]
fn what_the_wire_loses_or_delays_arrives_late_and_a_delay_is_no_limit_on_what_is_under_way() {
    let (network, wire) = wire();
    let (a, _b) = (echo(&wire, "a"), echo(&wire, "b"));
    network.set_faults(Faults {
        drop: 0.2,
        max_delay: ms(20),
    });
    let calls = (0..50).map(|k| a.calls.call("b", vec![k]));
    for (k, answer) in (runtime()
        .block_on(futures_util::future::join_all(calls))
        .into_iter())
    .enumerate()
    {
        assert_eq!(answer, Ok(vec![k as u8]));
    }
    network.set_faults(Faults {
        drop: 0.0,
        max_delay: ms(200),
    });
    let (asked, large) = (Instant::now(), vec![7; 2 << 20]);
    let answer = runtime().block_on(a.calls.call("b", large.clone()));
    assert!(answer == Ok(large), "2 MiB come back");
    let took = asked.elapsed();
    assert!(took < Duration::from_secs(20), "{took:?}");
    until("a Node that answers is heard", || {
        let _ = timed(&a, "b", 1);
        wire.silence("a", "b", Instant::now()).0 < SILENT
    });
}

/// A cut holds what is sent on a connection made before it, either way, until it ends, and lets none
/// be made: a Node that has none finds the other gone past the time one may take, then at once.
#[test]
fn a_cut_holds_what_a_connection_carries_and_lets_none_be_made() {
    let (network, wire) = wire();
    let (a, b) = (echo(&wire, "a"), echo(&wire, "b"));
    assert_eq!(timed(&a, "b", 1).0, Ok(vec![1]));
    // One way: the request arrives, its answer once the cut ended.
    let rt = client_runtime();
    network.cut_one_way("b", "a");
    let waits = rt.spawn(a.calls.call("b", vec![2]));
    until("a request arrives", || *lock(&b.sent) == [1, 2]);
    std::thread::sleep(ms(500));
    assert!(!waits.is_finished(), "answered through a cut");
    network.uncut_one_way("b", "a");
    assert_eq!(rt.block_on(waits).unwrap(), Ok(vec![2]));
    // Nodes with no connection, cut off one way each: the cut lasts past the attempt to make one.
    let (c, d) = (echo(&wire, "c"), echo(&wire, "d"));
    network.cut_one_way("c", "b");
    network.cut_one_way("b", "d");
    let gone = || Err(CallError::Unreachable("b".into()));
    for (node, at) in [(&c, "c"), (&d, "d")] {
        let (answer, took) = timed(node, "b", 3);
        assert_eq!(answer, gone(), "{at}");
        assert!(took >= CONNECT_TIMEOUT, "{at}: {took:?}");
        let (answer, took) = timed(node, "b", 3);
        assert_eq!(answer, gone(), "{at}");
        assert!(took < CONNECT_TIMEOUT, "{at}: {took:?}");
        assert!(wire.silence(at, "b", Instant::now()).0 >= SILENT, "{at}");
    }
    network.heal();
    until("a Node gone is back", || timed(&c, "b", 4).0.is_ok());
    assert_eq!(*lock(&b.sent), [1, 2, 4], "what was sent to a Node gone");
}

/// A process that ends closes its connections, once what it had sent on them arrived, and its host
/// refuses others at once. One whose power is cut says nothing, and what it had sent that a cut held
/// never arrives, though it starts again: its host, back, knows nothing of the connection, and says
/// so once it hears on it.
#[test]
fn a_process_that_ends_refuses_and_one_whose_power_is_cut_is_silent_for_good() {
    let (network, wire) = wire();
    let (a, mut b) = (echo(&wire, "a"), echo(&wire, "b"));
    let rt = client_runtime();
    for power_cut in [false, true] {
        answered(&a, "b", 1);
        network.cut_one_way("b", "a");
        let waits = rt.spawn(a.calls.call("b", vec![2]));
        until("a request arrives", || *lock(&b.sent) == [1, 2]);
        // For its answer to be sent, and held.
        std::thread::sleep(ms(200));
        if power_cut {
            network.partition("a", "b");
        }
        b.process.end(power_cut);
        b = echo(&wire, "b");
        std::thread::sleep(ms(200));
        assert!(!waits.is_finished(), "told through a cut");
        network.heal();
        let answer = match power_cut {
            false => Ok(vec![2]),
            true => Err(CallError::Unanswered("b".into())),
        };
        assert_eq!(rt.block_on(waits).unwrap(), answer, "{power_cut}");
    }
    answered(&a, "b", 3);
    b.process.end(false);
    let refused = Err(CallError::Unreachable("b".into()));
    until("a process ended is refused", || {
        timed(&a, "b", 4).0 == refused
    });
    // Refused, not marked gone.
    let _b = echo(&wire, "b");
    assert_eq!(timed(&a, "b", 5).0, Ok(vec![5]));
}

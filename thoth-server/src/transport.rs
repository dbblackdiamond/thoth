//! The transport between Nodes, behind a seam as the disk is behind `Fs` (clustering design
//! section 4): one trait carries a request's bytes to the Node at a cluster address and brings
//! its answer back, and a Node serves the others' requests on its [`Network`]. Every call
//! carries the cluster key, and a Node refuses one that does not hold its own.
//! [`InMemoryNetwork`] is the in-process implementation, which delays, drops, reorders and
//! partitions messages, each message's fate drawn from a seed, and hangs Nodes; [`http2::Http2`] is the real
//! one, the cluster listener and its client. A shard op on the Coordinator's own Node takes no
//! transport: it is a function call (`shard_ops`).
pub mod http2;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use thoth_engine::vector::kmeans::Rng;

/// A request's answer, on its way back.
pub type Answer = Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send>>;

/// Node-to-Node messages: a request to the Node at a cluster address, and its answer.
pub trait Transport: Send + Sync {
    /// Sends `request` to the Node at `to`; resolves to its answer, or to why there is none.
    fn call(&self, to: &str, request: Vec<u8>) -> Answer;
    /// Sends `request` over a connection made for this call alone, so that a connection made
    /// before the Node's host stopped is never taken for the Node running: waits up to `wait`
    /// for the connection, [`CallError::Unreachable`] past it, then up to `wait` again for the
    /// answer, [`CallError::Unanswered`] past it.
    fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer;
    /// Waits while the Node at `to` is gone, each call to it failing at once ([`http2`]), no longer
    /// than a connection to it may take; not at all where no Node is told gone. For a caller with no
    /// other Node to turn to, between two tries. A transport over another passes it on.
    fn while_gone(&self, to: &str) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

/// [`Transport::call`] for a sender that sends again soon after each failure, as openraft does: one
/// to a Node gone fails no sooner than when it waited for a connection to it
/// ([`Transport::while_gone`]), or once the Node is back, so that it is not sent more often than
/// that. Its caller's own deadline ends both.
pub(crate) async fn call_paced(
    transport: &dyn Transport,
    to: &str,
    request: Vec<u8>,
) -> Result<Vec<u8>, CallError> {
    let answer = transport.call(to, request).await;
    if answer.is_err() {
        transport.while_gone(to).await;
    }
    answer
}

/// The slowest the bytes of an openraft message are taken to be sent, synced and answered, a
/// second ([`deadline`]). Of the sizes that leave the largest Batch (`MAX_BATCH_BYTES`, 64 MiB)
/// time to commit within a request's 30 s, the lowest power of two: 16 s and the rest. So two Data
/// Replicas are sent one at once over 100 Mbit/s, and the eleven other Replicas of the largest group
/// designed for over 1 Gbit/s, with room for other traffic. Over a link slower still, one of more
/// than a few MiB never commits.
const SLOWEST: u64 = 4 << 20;

/// How long an openraft message of `bytes` waits for its answer, where one that carries nothing
/// waits `least`, openraft's `RPCOption::soft_ttl`: and for its bytes to travel at [`SLOWEST`].
/// Under one deadline whatever the size, an entry too large for it is sent again and again, never
/// commits, and its Shard takes no write after it (thoth-ng-5eyq.128). openraft ends no message
/// sooner. Heartbeats are messages of their own, and a stop, a Membership change and a change of
/// Primary Replica close a stream without waiting for its message. A purge waits for it.
pub(crate) fn deadline(least: Duration, bytes: usize) -> Duration {
    least + Duration::from_millis(bytes as u64 * 1_000 / SLOWEST)
}

/// Why a call has no answer.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CallError {
    /// No connection to the Node was made: nothing listens at its address, or the address is not
    /// reached or not resolved. The request was not served.
    #[error("Node `{0}` cannot be reached")]
    Unreachable(String),
    /// A connection to the Node was made, so a process listens at its address, and no answer
    /// came back: late, lost on the way back, or a status in its place, as the 503 of a Node
    /// that does not serve yet. The request may have been served.
    #[error("Node `{0}` was reached and did not answer")]
    Unanswered(String),
    /// The Node refused the call: the two Nodes do not hold the same cluster key.
    #[error("Node `{0}` refused the call: the two Nodes do not hold the same cluster key")]
    Refused(String),
}

/// What a Node serves: the answer to a request.
pub type Handler =
    Arc<dyn Fn(Vec<u8>) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> + Send + Sync>;

/// One Node's side of the network between Nodes: it serves the other Nodes' requests, and sends
/// its own.
pub trait Network: Send + Sync {
    /// The Node at the cluster address `address` serves its requests with `handler`, in place
    /// of any earlier one.
    fn serve(&self, address: &str, handler: Handler);
    /// The transport of the Node at `address`.
    fn transport(&self, address: &str) -> Arc<dyn Transport>;
}

/// What befalls each message on an [`InMemoryNetwork`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Faults {
    /// The chance that a message is lost, 0 to 1.
    pub drop: f64,
    /// Each message is held up to this long, so two in flight can arrive in either order.
    pub max_delay: Duration,
}

/// Nodes in one process, each serving under its name, and the messages between them. A
/// request and its answer are a message each. Each message's fate, lost or held for how long,
/// is drawn from the seed in the order messages are sent, so a run whose messages are sent in
/// the same order (one thread, paused time) replays from its seed.
pub struct InMemoryNetwork(Mutex<State>);

struct State {
    rng: Rng,
    faults: Faults,
    /// Each Node's handler, with the hash of the cluster key it holds.
    nodes: HashMap<String, (Option<blake3::Hash>, Handler)>,
    /// Pairs of Nodes that do not reach each other, either way.
    cut: HashSet<(String, String)>,
    /// Pairs `(from, to)` whose messages from `from` to `to` are lost, the other way not.
    one_way: HashSet<(String, String)>,
    /// Tests only: how long a call over a new connection waits for its answer.
    wait: Option<Duration>,
    /// Nodes hung ([`InMemoryNetwork::hang`]).
    hung: HashSet<String>,
}

impl InMemoryNetwork {
    pub fn new(seed: u64, faults: Faults) -> Arc<Self> {
        Arc::new(Self(Mutex::new(State {
            rng: Rng::new(seed),
            faults,
            nodes: HashMap::new(),
            cut: HashSet::new(),
            one_way: HashSet::new(),
            wait: None,
            hung: HashSet::new(),
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// `node` serves its requests with `handler`, in place of any earlier one. It holds no
    /// cluster key: only a call that holds none reaches it.
    pub fn serve(&self, node: &str, handler: Handler) {
        self.state().nodes.insert(node.to_owned(), (None, handler));
    }

    /// Tests only: `node` serves its requests with what `wrap` makes of its handler, holding the
    /// same cluster key.
    #[doc(hidden)]
    pub fn wrap(&self, node: &str, wrap: impl FnOnce(Handler) -> Handler) {
        if let Some((_, handler)) = self.state().nodes.get_mut(node) {
            *handler = wrap(Arc::clone(handler));
        }
    }

    /// `node` stops, as a process that exits: a call to it is not answered until it serves
    /// again. A Node dropped in a test leaves its handler, which answers what its stopped parts
    /// answer.
    pub fn stop(&self, node: &str) {
        self.state().nodes.remove(node);
    }

    /// Messages between `a` and `b` are lost, either way, until [`Self::heal`].
    pub fn partition(&self, a: &str, b: &str) {
        self.state().cut.insert((a.to_owned(), b.to_owned()));
    }

    /// Messages from `from` to `to` are lost until [`Self::uncut_one_way`] or [`Self::heal`]; those
    /// from `to` to `from` still arrive, so a call from `to` reaches `from` and its answer is
    /// lost.
    pub fn cut_one_way(&self, from: &str, to: &str) {
        self.state()
            .one_way
            .insert((from.to_owned(), to.to_owned()));
    }

    /// Ends [`Self::cut_one_way`] from `from` to `to`.
    pub fn uncut_one_way(&self, from: &str, to: &str) {
        self.state()
            .one_way
            .remove(&(from.to_owned(), to.to_owned()));
    }

    /// `node` hangs, as a process stopped (SIGSTOP) whose sockets stay open: a call to it is
    /// taken, so it is reached, and not answered, and none of its own calls arrives, until
    /// [`Self::resume`], which lets both go on, as the process continued.
    pub fn hang(&self, node: &str) {
        self.state().hung.insert(node.to_owned());
    }

    /// Ends [`Self::hang`] of `node`.
    pub fn resume(&self, node: &str) {
        self.state().hung.remove(node);
    }

    /// Returns once neither `a` nor `b` hangs.
    async fn while_hung(&self, a: &str, b: &str) {
        let hung = || (self.state().hung).iter().any(|n| n == a || n == b);
        while hung() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Every partition ends.
    pub fn heal(&self) {
        let mut s = self.state();
        s.cut.clear();
        s.one_way.clear();
    }

    /// Tests only: a call over a new connection ([`Transport::call_fresh`]) waits `wait` for its
    /// answer in place of the wait its caller gives, so a test of a late answer need not wait
    /// out a recovery's 10 seconds; with `None`, the caller's again.
    #[doc(hidden)]
    pub fn set_wait(&self, wait: Option<Duration>) {
        self.state().wait = wait;
    }

    /// The messages sent from now on befall `faults`.
    pub fn set_faults(&self, faults: Faults) {
        self.state().faults = faults;
    }

    /// The transport of the Node `from`, which holds no cluster key: its requests leave from
    /// that name.
    pub fn transport(self: &Arc<Self>, from: &str) -> Arc<dyn Transport> {
        Keyed(Arc::clone(self), None).transport(from)
    }

    /// The side of a Node holding the cluster key whose hash is `key`: a call between two Nodes
    /// that do not hold the same key is refused, as the cluster listener refuses it.
    pub fn keyed(self: &Arc<Self>, key: Option<blake3::Hash>) -> Arc<dyn Network> {
        Arc::new(Keyed(Arc::clone(self), key))
    }

    /// A message from `from` to `to`: how long it is held, or `None` when it is lost. Public for a
    /// test that carries the messages itself.
    #[doc(hidden)]
    pub fn send(&self, from: &str, to: &str) -> Option<Duration> {
        let mut s = self.state();
        // Drawn whatever the partitions, so a partition shifts no later message's fate.
        const SCALE: u64 = 1 << 32;
        let lost = s.rng.below(SCALE) < (s.faults.drop * SCALE as f64) as u64;
        let nanos = u64::try_from(s.faults.max_delay.as_nanos()).unwrap_or(u64::MAX);
        let delay = Duration::from_nanos(s.rng.below(nanos.saturating_add(1)));
        let (a, b) = (from.to_owned(), to.to_owned());
        let one_way = s.one_way.contains(&(a.clone(), b.clone()));
        let cut = one_way || s.cut.contains(&(a.clone(), b.clone())) || s.cut.contains(&(b, a));
        (!lost && !cut).then_some(delay)
    }
}

/// A Node's side of an [`InMemoryNetwork`], holding a cluster key or none.
struct Keyed(Arc<InMemoryNetwork>, Option<blake3::Hash>);

impl Network for Keyed {
    fn serve(&self, address: &str, handler: Handler) {
        (self.0.state().nodes).insert(address.to_owned(), (self.1, handler));
    }

    fn transport(&self, address: &str) -> Arc<dyn Transport> {
        Arc::new(InMemory {
            network: Arc::clone(&self.0),
            from: address.to_owned(),
            key: self.1,
        })
    }
}

/// A Node's transport on an [`InMemoryNetwork`]. A Node is reached, as over a connection made,
/// once its handler has the request: a request lost on the way, to a Node stopped or cut off,
/// is unreachable; a late answer, or one lost on the way back, is unanswered. It keeps no
/// connection, so every call is over a new one.
struct InMemory {
    network: Arc<InMemoryNetwork>,
    from: String,
    key: Option<blake3::Hash>,
}

impl InMemory {
    /// `request` to `to`, its answer waited for up to `wait` once the Node has it.
    fn call_within(&self, to: &str, request: Vec<u8>, wait: Option<Duration>) -> Answer {
        let (network, from, to) = (Arc::clone(&self.network), self.from.clone(), to.to_owned());
        let key = self.key;
        Box::pin(async move {
            let unreachable = || CallError::Unreachable(to.clone());
            let delay = network.send(&from, &to).ok_or_else(unreachable)?;
            let node = network.state().nodes.get(&to).cloned();
            let (held, node) = node.ok_or_else(unreachable)?;
            if held != key {
                return Err(CallError::Refused(to));
            }
            let unanswered = || CallError::Unanswered(to.clone());
            let answer = async {
                tokio::time::sleep(delay).await;
                network.while_hung(&from, &to).await;
                let answer = node(request).await;
                // How a test's handler loses its answer: no Node answers nothing.
                if answer.is_empty() {
                    return Err(unanswered());
                }
                network.while_hung(&from, &to).await;
                let delay = network.send(&to, &from).ok_or_else(unanswered)?;
                tokio::time::sleep(delay).await;
                Ok(answer)
            };
            match wait.map(|wait| network.state().wait.unwrap_or(wait)) {
                Some(wait) => {
                    (tokio::time::timeout(wait, answer).await).unwrap_or_else(|_| Err(unanswered()))
                }
                None => answer.await,
            }
        })
    }
}

impl Transport for InMemory {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
        self.call_within(to, request, None)
    }

    fn call_fresh(&self, to: &str, request: Vec<u8>, wait: Duration) -> Answer {
        self.call_within(to, request, Some(wait))
    }

    /// At once: it tells no Node gone, and a call to one out of reach fails at once each time.
    fn while_gone(&self, _: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(std::future::ready(()))
    }
}

/// Tests only: every Node gone, as the transport over HTTP/2 finds one: a call fails at once, and
/// none is back within the 2 s a connection may take.
#[cfg(test)]
pub(crate) struct Gone;

#[cfg(test)]
impl Transport for Gone {
    fn call(&self, to: &str, _: Vec<u8>) -> Answer {
        Box::pin(std::future::ready(Err(CallError::Unreachable(to.into()))))
    }

    fn call_fresh(&self, to: &str, request: Vec<u8>, _: Duration) -> Answer {
        self.call(to, request)
    }

    fn while_gone(&self, _: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(tokio::time::sleep(Duration::from_secs(2)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Node that answers each request with itself and logs it as it arrives.
    fn echo(network: &InMemoryNetwork, node: &str) -> Arc<Mutex<Vec<u8>>> {
        let arrived = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&arrived);
        network.serve(
            node,
            Arc::new(move |request: Vec<u8>| {
                log.lock().unwrap().push(request[0]);
                Box::pin(async move { request })
            }),
        );
        arrived
    }

    /// `n` requests sent together from `a` to `b` over a network of `seed` and `faults`, on one
    /// thread in paused time: the order they arrived in, and which were answered.
    fn run(seed: u64, faults: Faults, n: u8) -> (Vec<u8>, Vec<bool>, Duration) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let network = InMemoryNetwork::new(seed, faults);
            let arrived = echo(&network, "b");
            let a = network.transport("a");
            let start = tokio::time::Instant::now();
            let calls: Vec<_> = (0..n).map(|i| tokio::spawn(a.call("b", vec![i]))).collect();
            let mut answered = Vec::new();
            for (i, call) in calls.into_iter().enumerate() {
                let answer = call.await.unwrap();
                if let Ok(answer) = &answer {
                    assert_eq!(answer, &[i as u8]);
                }
                answered.push(answer.is_ok());
            }
            let arrived = arrived.lock().unwrap().clone();
            (arrived, answered, start.elapsed())
        })
    }

    #[test]
    fn messages_are_delayed_reordered_and_dropped_as_the_seed_draws_them() {
        let faults = Faults {
            drop: 0.2,
            max_delay: Duration::from_millis(50),
        };
        let (arrived, answered, took) = run(7, faults, 40);
        // Delayed: the requests wait in paused time, and none is answered at once.
        assert!(took >= Duration::from_millis(10), "{took:?}");
        // Reordered: they arrive in another order than they were sent.
        let mut sorted = arrived.clone();
        sorted.sort();
        assert_ne!(arrived, sorted);
        // Dropped: some requests are lost, and some answers to those that arrived.
        let lost = answered.iter().filter(|a| !**a).count();
        let what = format!("{} arrived, {lost} unanswered", arrived.len());
        assert!(arrived.len() < 40 && lost > 40 - arrived.len(), "{what}");
        assert!(lost < 30, "{what}");
        // The same seed, the same run; another seed, another.
        assert_eq!(
            run(7, faults, 40),
            (arrived.clone(), answered.clone(), took)
        );
        assert_ne!(run(8, faults, 40).0, arrived);
        // No faults: all in order, at once.
        let (arrived, answered, took) = run(7, Faults::default(), 40);
        assert_eq!((arrived, took), ((0..40).collect(), Duration::ZERO));
        assert!(answered.iter().all(|a| *a));
    }

    #[test]
    fn a_partition_cuts_both_ways_until_healed_and_an_unknown_node_is_unreachable() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let network = InMemoryNetwork::new(1, Faults::default());
            let (_, _) = (echo(&network, "a"), echo(&network, "b"));
            let (a, b) = (network.transport("a"), network.transport("b"));
            let unreachable = |node: &str| Err(CallError::Unreachable(node.to_owned()));
            assert_eq!(a.call("b", vec![1]).await, Ok(vec![1]));
            network.partition("a", "b");
            assert_eq!(a.call("b", vec![1]).await, unreachable("b"));
            assert_eq!(b.call("a", vec![1]).await, unreachable("a"));
            // Each still reaches itself.
            assert_eq!(a.call("a", vec![2]).await, Ok(vec![2]));
            network.heal();
            assert_eq!(b.call("a", vec![3]).await, Ok(vec![3]));
            assert_eq!(a.call("c", vec![4]).await, unreachable("c"));
            // One way: a's requests to b are lost; b's reach a, and a's answers are lost.
            network.cut_one_way("a", "b");
            assert_eq!(a.call("b", vec![5]).await, unreachable("b"));
            let unanswered = Err(CallError::Unanswered("a".to_owned()));
            assert_eq!(b.call("a", vec![6]).await, unanswered);
            network.uncut_one_way("a", "b");
            assert_eq!(a.call("b", vec![7]).await, Ok(vec![7]));
            network.cut_one_way("b", "a");
            network.heal();
            assert_eq!(b.call("a", vec![8]).await, Ok(vec![8]));
        });
    }

    #[test]
    fn a_call_tells_a_node_not_reached_from_one_reached_that_does_not_answer_in_time() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let network = InMemoryNetwork::new(1, Faults::default());
            let (_, _) = (echo(&network, "b"), echo(&network, "slow"));
            network.wrap("slow", |echo| {
                Arc::new(move |request| {
                    let echo = Arc::clone(&echo);
                    Box::pin(async move {
                        tokio::time::sleep(Duration::from_secs(11)).await;
                        echo(request).await
                    })
                })
            });
            let a = network.transport("a");
            let wait = Duration::from_secs(10);
            assert_eq!(a.call_fresh("b", vec![1], wait).await, Ok(vec![1]));
            // Reached, its answer past the wait: unanswered, once the wait is out.
            let start = tokio::time::Instant::now();
            let late = a.call_fresh("slow", vec![2], wait).await;
            assert_eq!(late, Err(CallError::Unanswered("slow".into())));
            assert_eq!(start.elapsed(), wait);
            assert_eq!(a.call("slow", vec![3]).await, Ok(vec![3]));
            // A test's own wait, in place of the caller's.
            network.set_wait(Some(Duration::from_secs(1)));
            let start = tokio::time::Instant::now();
            assert!(a.call_fresh("slow", vec![4], wait).await.is_err());
            assert_eq!(start.elapsed(), Duration::from_secs(1));
            // Stopped, or cut off: not reached.
            network.stop("b");
            network.partition("a", "slow");
            let unreachable = |node: &str| Err(CallError::Unreachable(node.to_owned()));
            assert_eq!(a.call_fresh("b", vec![5], wait).await, unreachable("b"));
            assert_eq!(
                a.call_fresh("slow", vec![6], wait).await,
                unreachable("slow")
            );
        });
    }

    /// thoth-ng-5eyq.55: a Node hung takes calls and answers none, and sends none, until resumed.
    #[test]
    fn a_hung_node_takes_calls_answers_none_and_sends_none_until_resumed() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let network = InMemoryNetwork::new(1, Faults::default());
            let (to_a, _) = (echo(&network, "a"), echo(&network, "b"));
            let (a, b) = (network.transport("a"), network.transport("b"));
            network.hang("a");
            let wait = Duration::from_secs(10);
            let late = Err(CallError::Unanswered("a".to_owned()));
            assert_eq!(b.call_fresh("a", vec![1], wait).await, late);
            let sent = tokio::spawn(a.call("b", vec![2]));
            let taken = tokio::spawn(b.call("a", vec![3]));
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert!(!sent.is_finished() && !taken.is_finished());
            assert!(
                to_a.lock().unwrap().is_empty(),
                "nothing reached its handler"
            );
            network.resume("a");
            assert_eq!(sent.await.unwrap(), Ok(vec![2]));
            assert_eq!(taken.await.unwrap(), Ok(vec![3]));
        });
    }

    #[test]
    fn a_call_between_nodes_that_do_not_hold_the_same_cluster_key_is_refused() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let network = InMemoryNetwork::new(1, Faults::default());
            let [key, other] = ["key", "other"].map(|k| Some(blake3::hash(k.as_bytes())));
            let echo: Handler = Arc::new(|request| Box::pin(async move { request }));
            network.keyed(key).serve("a", echo);
            let call = |key| network.keyed(key).transport("b").call("a", vec![1]);
            assert_eq!(call(key).await, Ok(vec![1]));
            let refused = Err(CallError::Refused("a".into()));
            assert_eq!(call(other).await, refused);
            assert_eq!(call(None).await, refused);
        });
    }
}

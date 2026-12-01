//! The transport between Nodes, behind a seam as the disk is behind `Fs` (clustering design
//! section 4): one trait carries a request's bytes to the Node at a cluster address and brings
//! its answer back, and a Node serves the others' requests on its [`Network`]. Every call
//! carries the cluster key, and a Node refuses one that does not hold its own.
//! [`InMemoryNetwork`] is the in-process implementation, which delays, drops, reorders and
//! partitions messages, each message's fate drawn from a seed; [`http2::Http2`] is the real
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
}

/// Why a call has no answer.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CallError {
    /// The Node was not reached, or its answer did not come back: a request that was lost on
    /// the way back was served.
    #[error("Node `{0}` cannot be reached")]
    Unreachable(String),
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
}

impl InMemoryNetwork {
    pub fn new(seed: u64, faults: Faults) -> Arc<Self> {
        Arc::new(Self(Mutex::new(State {
            rng: Rng::new(seed),
            faults,
            nodes: HashMap::new(),
            cut: HashSet::new(),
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

    /// Every partition ends.
    pub fn heal(&self) {
        self.state().cut.clear();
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

    /// A message from `from` to `to`: how long it is held, or `None` when it is lost.
    fn send(&self, from: &str, to: &str) -> Option<Duration> {
        let mut s = self.state();
        // Drawn whatever the partitions, so a partition shifts no later message's fate.
        const SCALE: u64 = 1 << 32;
        let lost = s.rng.below(SCALE) < (s.faults.drop * SCALE as f64) as u64;
        let nanos = u64::try_from(s.faults.max_delay.as_nanos()).unwrap_or(u64::MAX);
        let delay = Duration::from_nanos(s.rng.below(nanos.saturating_add(1)));
        let (a, b) = (from.to_owned(), to.to_owned());
        let cut = s.cut.contains(&(a.clone(), b.clone())) || s.cut.contains(&(b, a));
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

/// A Node's transport on an [`InMemoryNetwork`].
struct InMemory {
    network: Arc<InMemoryNetwork>,
    from: String,
    key: Option<blake3::Hash>,
}

impl Transport for InMemory {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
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
            tokio::time::sleep(delay).await;
            let answer = node(request).await;
            let delay = network.send(&to, &from).ok_or_else(unreachable)?;
            tokio::time::sleep(delay).await;
            Ok(answer)
        })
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

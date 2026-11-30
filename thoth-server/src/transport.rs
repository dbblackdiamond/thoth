//! The transport between Nodes, behind a seam as the disk is behind `Fs` (clustering design
//! section 4): one trait carries a request's bytes to a named Node and brings its answer back.
//! [`InMemoryNetwork`] is its in-process implementation, which delays, drops, reorders and
//! partitions messages, each message's fate drawn from a seed; the HTTP/2 one comes with the
//! cluster listener. A shard op on the Coordinator's own Node takes no transport: it is a
//! function call (`shard_ops`).
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use thoth_engine::vector::kmeans::Rng;

/// A request's answer, on its way back.
pub type Answer = Pin<Box<dyn Future<Output = Result<Vec<u8>, Unreachable>> + Send>>;

/// Node-to-Node messages: a request to a named Node, and its answer.
pub trait Transport: Send + Sync {
    /// Sends `request` to the Node `to`; resolves to its answer, or to [`Unreachable`] when
    /// the request or the answer was lost.
    fn call(&self, to: &str, request: Vec<u8>) -> Answer;
}

/// The Node was not reached, or its answer did not come back: a request that was lost on the
/// way back was served.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("Node `{0}` cannot be reached")]
pub struct Unreachable(pub String);

/// What a Node serves: the answer to a request.
pub type Handler =
    Arc<dyn Fn(Vec<u8>) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send>> + Send + Sync>;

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
    nodes: HashMap<String, Handler>,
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

    /// `node` serves its requests with `handler`, in place of any earlier one.
    pub fn serve(&self, node: &str, handler: Handler) {
        self.state().nodes.insert(node.to_owned(), handler);
    }

    /// Messages between `a` and `b` are lost, either way, until [`Self::heal`].
    pub fn partition(&self, a: &str, b: &str) {
        self.state().cut.insert((a.to_owned(), b.to_owned()));
    }

    /// Every partition ends.
    pub fn heal(&self) {
        self.state().cut.clear();
    }

    /// The transport of the Node `from`: its requests leave from that name.
    pub fn transport(self: &Arc<Self>, from: &str) -> Arc<dyn Transport> {
        Arc::new(InMemory {
            network: Arc::clone(self),
            from: from.to_owned(),
        })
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

/// A Node's side of an [`InMemoryNetwork`].
struct InMemory {
    network: Arc<InMemoryNetwork>,
    from: String,
}

impl Transport for InMemory {
    fn call(&self, to: &str, request: Vec<u8>) -> Answer {
        let (network, from, to) = (Arc::clone(&self.network), self.from.clone(), to.to_owned());
        Box::pin(async move {
            let unreachable = || Unreachable(to.clone());
            let delay = network.send(&from, &to).ok_or_else(unreachable)?;
            let node = network.state().nodes.get(&to).cloned();
            let node = node.ok_or_else(unreachable)?;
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
            let unreachable = |node: &str| Err(Unreachable(node.to_owned()));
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
}

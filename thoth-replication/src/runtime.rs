//! openraft's runtime, which every Raft group of a process runs on, the Catalog's and each
//! Shard's Replication group alike: tokio, with openraft's random draws taken from a seed, and a
//! watch channel that wakes its receivers in a fixed order. With both, a run on one thread in
//! paused time is a function of its seed.
use openraft_rt::deterministic_rng::DeterministicRng;
use openraft_rt::watch::{self, RecvError, SendError};
use openraft_rt::{AsyncRuntime, OptionalSend, OptionalSync};
use openraft_rt_tokio::TokioRuntime;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch as tokio_watch, Notify};

type Inner = DeterministicRng<TokioRuntime>;

/// tokio, with openraft's random draws (its election timeouts) taken from a seed: a `Raft` is
/// created inside [`Runtime::scope`], and each task it spawns takes a seed derived from that
/// one. Outside a scope the draw panics. Its watch channel is [`Watch`].
#[derive(Debug)]
pub struct Runtime(Inner);

impl Runtime {
    /// Runs `future` with openraft's draws taken from `seed`.
    pub fn scope<F: Future>(seed: u64, future: F) -> impl Future<Output = F::Output> {
        Inner::scope(seed, future)
    }
}

impl AsyncRuntime for Runtime {
    type JoinError = <Inner as AsyncRuntime>::JoinError;
    type JoinHandle<T: OptionalSend + 'static> = <Inner as AsyncRuntime>::JoinHandle<T>;
    type Sleep = <Inner as AsyncRuntime>::Sleep;
    type Instant = <Inner as AsyncRuntime>::Instant;
    type TimeoutError = <Inner as AsyncRuntime>::TimeoutError;
    type Timeout<R, T: Future<Output = R> + OptionalSend> = <Inner as AsyncRuntime>::Timeout<R, T>;
    type ThreadLocalRng = <Inner as AsyncRuntime>::ThreadLocalRng;
    type Mpsc = <Inner as AsyncRuntime>::Mpsc;
    type Watch = Watch;
    type Oneshot = <Inner as AsyncRuntime>::Oneshot;
    type Mutex<T: OptionalSend + 'static> = <Inner as AsyncRuntime>::Mutex<T>;

    fn spawn<T>(future: T) -> Self::JoinHandle<T::Output>
    where
        T: Future + OptionalSend + 'static,
        T::Output: OptionalSend + 'static,
    {
        Inner::spawn(future)
    }

    fn sleep(duration: Duration) -> Self::Sleep {
        Inner::sleep(duration)
    }

    fn sleep_until(deadline: Self::Instant) -> Self::Sleep {
        Inner::sleep_until(deadline)
    }

    fn timeout<R, F: Future<Output = R> + OptionalSend>(
        duration: Duration,
        future: F,
    ) -> Self::Timeout<R, F> {
        Inner::timeout(duration, future)
    }

    fn timeout_at<R, F: Future<Output = R> + OptionalSend>(
        deadline: Self::Instant,
        future: F,
    ) -> Self::Timeout<R, F> {
        Inner::timeout_at(deadline, future)
    }

    fn is_panic(join_error: &Self::JoinError) -> bool {
        Inner::is_panic(join_error)
    }

    fn thread_rng() -> Self::ThreadLocalRng {
        Inner::thread_rng()
    }

    fn new(threads: usize) -> Self {
        Self(Inner::new(threads))
    }

    fn block_on<F: Future<Output = T>, T>(&mut self, future: F) -> T {
        self.0.block_on(future)
    }
}

/// tokio's watch channel, its receivers woken through one `Notify`. tokio's own `changed()`
/// spreads receivers over eight `Notify`s picked by its thread RNG, which nothing seeds without
/// `--cfg tokio_unstable`: the receivers of one send, such as the Leader's replication to each
/// Node, then woke in another order each run, and so sent their messages in another order.
pub struct Watch;

pub struct WatchSender<T> {
    /// Taken only on drop, so receivers are woken after it closes.
    tx: Option<tokio_watch::Sender<T>>,
    notify: Arc<Notify>,
}

pub struct WatchReceiver<T> {
    rx: tokio_watch::Receiver<T>,
    notify: Arc<Notify>,
}

impl<T> WatchSender<T> {
    fn tx(&self) -> &tokio_watch::Sender<T> {
        self.tx.as_ref().expect("taken only on drop")
    }
}

impl<T> Clone for WatchSender<T> {
    fn clone(&self) -> Self {
        let (tx, notify) = (self.tx.clone(), Arc::clone(&self.notify));
        Self { tx, notify }
    }
}

impl<T> Drop for WatchSender<T> {
    fn drop(&mut self) {
        // The channel closes with its last sender; a receiver woken before that waits again.
        drop(self.tx.take());
        self.notify.notify_waiters();
    }
}

impl<T> Clone for WatchReceiver<T> {
    fn clone(&self) -> Self {
        let (rx, notify) = (self.rx.clone(), Arc::clone(&self.notify));
        Self { rx, notify }
    }
}

impl watch::Watch for Watch {
    type Sender<T: OptionalSend + OptionalSync> = WatchSender<T>;
    type Receiver<T: OptionalSend + OptionalSync> = WatchReceiver<T>;
    type Ref<'a, T: OptionalSend + 'a> = tokio_watch::Ref<'a, T>;

    fn channel<T: OptionalSend + OptionalSync>(init: T) -> (WatchSender<T>, WatchReceiver<T>) {
        let (tx, rx) = tokio_watch::channel(init);
        let notify = Arc::new(Notify::new());
        let receiver = WatchReceiver {
            rx,
            notify: Arc::clone(&notify),
        };
        (
            WatchSender {
                tx: Some(tx),
                notify,
            },
            receiver,
        )
    }
}

impl<T: OptionalSend + OptionalSync> watch::WatchSender<Watch, T> for WatchSender<T> {
    fn send(&self, value: T) -> Result<(), SendError<T>> {
        self.tx().send(value).map_err(|e| SendError(e.0))?;
        self.notify.notify_waiters();
        Ok(())
    }

    fn send_if_modified<F: FnOnce(&mut T) -> bool>(&self, modify: F) -> bool {
        let modified = self.tx().send_if_modified(modify);
        if modified {
            self.notify.notify_waiters();
        }
        modified
    }

    fn borrow_watched(&self) -> tokio_watch::Ref<'_, T> {
        self.tx().borrow()
    }

    fn subscribe(&self) -> WatchReceiver<T> {
        WatchReceiver {
            rx: self.tx().subscribe(),
            notify: Arc::clone(&self.notify),
        }
    }
}

impl<T: OptionalSend + OptionalSync> watch::WatchReceiver<Watch, T> for WatchReceiver<T> {
    async fn changed(&mut self) -> Result<(), RecvError> {
        loop {
            // Registered before looking, so a send in between is not missed.
            let mut notified = pin!(self.notify.notified());
            notified.as_mut().enable();
            if self.rx.borrow_and_update().has_changed() {
                return Ok(());
            }
            if self.rx.has_changed().is_err() {
                return Err(RecvError(()));
            }
            notified.await;
        }
    }

    fn borrow_watched(&self) -> tokio_watch::Ref<'_, T> {
        self.rx.borrow()
    }

    fn borrow_and_update(&mut self) -> tokio_watch::Ref<'_, T> {
        self.rx.borrow_and_update()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft_rt::watch::{Watch as _, WatchReceiver as _, WatchSender as _};

    #[tokio::test]
    async fn a_receiver_wakes_on_a_change_and_on_the_close() {
        let (tx, mut rx) = Watch::channel(0);
        let mut other = tx.subscribe();
        let woken = tokio::spawn(async move {
            let changed = other.changed().await;
            changed.map(|()| *other.borrow_watched())
        });
        tokio::task::yield_now().await;
        assert!(!tx.send_if_modified(|_| false));
        tx.send(1).unwrap();
        assert!(woken.await.unwrap() == Ok(1));
        assert!(rx.changed().await == Ok(()));
        let closed = tokio::spawn(async move { rx.changed().await });
        tokio::task::yield_now().await;
        drop(tx);
        assert!(closed.await.unwrap() == Err(RecvError(())));
    }
}

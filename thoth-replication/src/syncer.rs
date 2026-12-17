//! The [`Syncer`]: the threads that sync every Replication WAL of a process.
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex, PoisonError};

/// A store with writes waiting for a sync.
pub(crate) trait Flush: Send + Sync {
    /// Syncs what the store has written, reports it to the writes it covers, and queues the
    /// store again if more was written meanwhile.
    fn flush(self: Arc<Self>);
}

/// Syncs the Replication WAL of every Replication group of a process on a fixed number of
/// threads, however many groups there are: a store with writes waiting is queued once, and the
/// next free thread syncs it, covering every write made before the sync began. A store opened
/// on it starts no thread of its own. The threads stop once this handle and every store opened on
/// it are dropped.
#[derive(Clone)]
pub struct Syncer(Option<mpsc::Sender<Arc<dyn Flush>>>);

impl Syncer {
    /// A Syncer of `threads` threads (at least one). Each sync blocks its thread for a device
    /// flush, so more threads let more Replication groups sync at once.
    pub fn new(threads: usize) -> io::Result<Self> {
        let (tx, rx) = mpsc::channel();
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..threads.max(1) {
            let rx = Arc::clone(&rx);
            std::thread::Builder::new()
                .name(format!("thoth-replication-sync-{i}"))
                .spawn(move || serve(&rx))?;
        }
        Ok(Self(Some(tx)))
    }

    /// A Syncer of no thread, for a harness that runs every Replication group on one thread in
    /// paused time: every wait of a group on a disk blocks that thread. A write to a Replication
    /// WAL is synced before it returns, and a state machine waits for its Engine's answers on
    /// the thread (`group::StateMachine`). A wait on another thread would leave the runtime
    /// idle, and tokio's paused clock would then jump to the next timer at a moment the disk's
    /// speed decides.
    pub fn blocking() -> Self {
        Self(None)
    }

    /// Whether the writing thread syncs ([`Self::blocking`]).
    pub(crate) fn is_inline(&self) -> bool {
        self.0.is_none()
    }

    pub(crate) fn queue(&self, store: Arc<dyn Flush>) -> io::Result<()> {
        let tx = self.0.as_ref().expect("an inline Syncer queues nothing");
        (tx.send(store)).map_err(|_| io::Error::other("the Replication WAL's Syncer stopped"))
    }

    /// A Syncer whose threads are gone, which takes no store.
    #[cfg(test)]
    pub(crate) fn stopped() -> Self {
        Self(Some(mpsc::channel().0))
    }
}

fn serve(stores: &Mutex<Receiver<Arc<dyn Flush>>>) {
    loop {
        // The receiver is released before the sync, so another thread takes the next store.
        let next = stores.lock().unwrap_or_else(PoisonError::into_inner).recv();
        match next {
            // A store fails its own writes on a panic; whatever escapes leaves the thread serving.
            Ok(store) => drop(panic::catch_unwind(AssertUnwindSafe(|| store.flush()))),
            Err(_) => return,
        }
    }
}

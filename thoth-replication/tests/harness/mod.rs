//! A Shard's Replication group in one process: each Replica on an Engine of its own, as on a Node
//! of its own, with its Replication WAL, over an in-memory network that cuts, deafens, delays and
//! drops messages. Run on one thread in paused time with a blocking Syncer ([`run`]), a test is
//! a function of its seed.
#![allow(dead_code)]

use crate::common::Syncs;
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{
    ClientWriteError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::{OptionalSend, RaftMetrics, RaftNetworkFactory, RaftNetworkV2, ServerState};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use thoth_engine::clock::Clock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, RealFs};
use thoth_engine::log::{
    Ack, Appended, Engine, LogError, ReplicationCheckpoint, Shard, ShardIdentity,
};
use thoth_engine::vector::kmeans::Rng;
use thoth_format::{LogRecord, PayloadEncoding, Put, RecordBody};
use thoth_replication::group::{
    self, Budget, NodeId, Options, Outcome, Proposal, Published, Raft, Replica, Start, Types,
    WriteError, Written,
};
use thoth_replication::snapshot::{Placement, Receiver, ShardSnapshot};
use thoth_replication::{LogStore, Syncer, SEGMENT_BYTES};

/// The Shard of group `group`: groups sharing an Engine hold Shards of their own.
pub fn identity(group: u64) -> ShardIdentity {
    ShardIdentity {
        tenant_id: 7,
        collection_id: 0xC011,
        shard_id: group as u32,
    }
}
/// Where every Replica's clock starts: their own skew is added.
pub const EPOCH_MS: u64 = 1_700_000_000_000;
pub const RETENTION: Duration = Duration::from_secs(3_600);

/// Runs `future` on one thread in paused time: with a blocking Syncer, a function of its seeds.
pub fn run<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(future)
}

/// Runs `test` on a thread of its own, and fails if it has not ended within `limit`: a test that
/// would hang fails instead.
pub fn within<T: Send + 'static>(limit: Duration, test: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(test()));
    match rx.recv_timeout(limit) {
        Ok(ended) => ended,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("still running after {limit:?}"),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            panic!("the test's thread panicked")
        }
    }
}

/// Runs `future` on a runtime of two worker threads, in real time.
pub fn run_threaded<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(future)
}

/// An Engine whose background workers are off, so a test's threads and files are its own.
pub fn engine_config() -> EngineConfig {
    let mut config = EngineConfig::default();
    config.compaction.interval = Duration::ZERO;
    config.visibility.interval = Duration::ZERO;
    config.vector.trainer_interval = Duration::ZERO;
    config.visibility.index_wait = Duration::ZERO;
    config.cpu.max_indexing_cores = 1;
    config.log.op_directory_worker_threads = 1;
    config.log.op_id_retention = RETENTION;
    config.validate().unwrap();
    config
}

/// Which paths a full disk has no room for a new file at ([`DiskFs::full`]).
pub type Full = fn(&Path) -> bool;

/// The real filesystem, its file syncs counted and held while asked; made only if `durable`,
/// for speed where no power is cut.
pub struct DiskFs {
    pub syncs: Arc<Syncs>,
    /// Its files' reads, held as syncs are.
    pub reads: Arc<Syncs>,
    /// The creations of an index of a Replication WAL's segment, held as syncs are.
    pub indexes: Syncs,
    /// The bytes of the longest read of its files from past their first byte, so not a whole
    /// file's, until a test sets it back.
    pub longest_read: Arc<AtomicU64>,
    /// The bytes of all such reads, until a test sets it back.
    pub read: Arc<AtomicU64>,
    /// While set, it has no room for a new file whose path this says: creating one fails as a
    /// full disk does (ENOSPC).
    pub full: Mutex<Option<Full>>,
    /// While set, the bytes it says are free on the filesystem of a path this matches, whatever
    /// is.
    pub available: Mutex<Option<(Full, u64)>>,
    durable: bool,
}

struct DiskFile(
    Box<dyn FsFile>,
    Arc<Syncs>,
    bool,
    Arc<Syncs>,
    [Arc<AtomicU64>; 2],
);

impl DiskFs {
    pub fn new(durable: bool) -> Arc<Self> {
        Arc::new(Self {
            syncs: Arc::default(),
            reads: Arc::default(),
            indexes: Syncs::default(),
            longest_read: Arc::default(),
            read: Arc::default(),
            full: Mutex::default(),
            available: Mutex::default(),
            durable,
        })
    }

    fn wrap(&self, file: Box<dyn FsFile>) -> Box<dyn FsFile> {
        let (syncs, reads) = (Arc::clone(&self.syncs), Arc::clone(&self.reads));
        let bytes = [&self.longest_read, &self.read].map(Arc::clone);
        Box::new(DiskFile(file, syncs, self.durable, reads, bytes))
    }
}

impl Fs for DiskFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        if (*self.full.lock().unwrap()).is_some_and(|full| full(path)) {
            return Err(FsError::Io(std::io::Error::from_raw_os_error(28)));
        }
        if path.extension().is_some_and(|e| e == "index") {
            self.indexes.pass();
        }
        Ok(self.wrap(RealFs.create(path)?))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(RealFs.open(path)?))
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        Ok(self.wrap(RealFs.open_append(path)?))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        RealFs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        RealFs.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        match self.durable {
            true => RealFs.sync_dir(dir),
            false => Ok(()),
        }
    }
    fn available(&self, path: &Path) -> Result<u64, FsError> {
        match *self.available.lock().unwrap() {
            Some((at, bytes)) if at(path) => Ok(bytes),
            _ => RealFs.available(path),
        }
    }
}

impl FsFile for DiskFile {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.0.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.3.pass();
        if offset > 0 {
            let [longest, all] = &self.4;
            longest.fetch_max(buf.len() as u64, Ordering::SeqCst);
            all.fetch_add(buf.len() as u64, Ordering::SeqCst);
        }
        self.0.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.1.pass();
        if self.1.failing() {
            return Err(FsError::Io(std::io::Error::other(
                "a sync failure injected in a test",
            )));
        }
        match self.2 {
            true => self.0.sync_data(),
            false => Ok(()),
        }
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.1.pass();
        if self.1.failing() {
            return Err(FsError::Io(std::io::Error::other(
                "a sync failure injected in a test",
            )));
        }
        match self.2 {
            true => self.0.sync_all(),
            false => Ok(()),
        }
    }
}

/// A Node's disks seen as one, so one power cut takes both: its Replication WAL's, under `wal`,
/// and its Engine's, everywhere else.
struct Split {
    wal: PathBuf,
    wal_fs: Arc<DiskFs>,
    engine_fs: Arc<DiskFs>,
}

impl Split {
    fn of(&self, path: &Path) -> &dyn Fs {
        match path.starts_with(&self.wal) {
            true => &*self.wal_fs,
            false => &*self.engine_fs,
        }
    }
}

impl Fs for Split {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.of(path).create(path)
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.of(path).open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.of(path).open_append(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.of(from).rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.of(path).remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.of(dir).list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.of(path).create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.of(dir).sync_dir(dir)
    }
    fn available(&self, path: &Path) -> Result<u64, FsError> {
        self.of(path).available(path)
    }
}

/// tokio's clock, paused or not, from [`EPOCH_MS`] plus a skew that can be set at any time:
/// each Replica proposes at its own time, and its Shard reads the same clock.
///
/// shortcut: the Engine's writer reads it on its own thread, off the runtime, where tokio's
/// clock is the real one, and its maintenance ticks in real time; with it the writer decides
/// when the active log seals by age, idle memtables flush, manifests publish (each with the
/// Replication checkpoint) and manifest GC and the Op id sweep run. So these do not repeat from
/// a seed: the file layout (Packs, manifests), the durable Replication checkpoint, and with it
/// how far past its last Batch a reopen starts, and the order of the Engine's syncs among the
/// group's. What repeats: every record, Seq, commit time and Op id outcome (RS1 decides those
/// by logical time), every answer, and the simulation's step log, which shows a reopened
/// Replica as such until it applies past where it was, its reopen checked against bounds
/// instead (RS4). A clock the simulation moves would not change that. Power cut inside a
/// Canonical log sync, a Replica is checked by the cluster simulation
/// (`thoth-server/tests/cluster_simulation.rs`), not repeatably; give the writer a tick the
/// simulation drives once such a cut must repeat from a seed (thoth-ng-5eyq.26).
pub struct TokioClock {
    start: tokio::time::Instant,
    skew_ms: Arc<AtomicI64>,
}

impl Clock for TokioClock {
    fn now_ms(&self) -> u64 {
        let skewed = EPOCH_MS as i64 + self.skew_ms.load(Ordering::Relaxed);
        skewed as u64 + self.start.elapsed().as_millis() as u64
    }
}

// ---- the in-memory network ----

/// What becomes of a message from one Replica to another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    Up,
    /// Lost, as is its answer: the call times out.
    Cut,
    /// Delivered, its answer lost: the call times out.
    Deaf,
    /// Delivered, its answer held this long: it comes back late, whatever the link is by then.
    Slow(Duration),
    /// An AppendEntries carrying entries is lost, as is its answer; the rest is delivered, a
    /// heartbeat included: a Primary Replica's rounds succeed while nothing it appends commits.
    NoEntries,
}

/// Where a test cuts the power of a Data Replica installing a Shard snapshot over its state:
/// while the transfer comes; at each step of its import into a new Replica generation, which
/// persists it; at each step of the selection record's write, which selects it; once the Replica
/// serves it and its Node put its handles over it, which publishes it; and inside the removal of
/// the generation switched from, its keyspaces gone and its files left (RS7).
pub const INSTALL_STEPS: [&str; 10] = [
    "transfer",
    "import.marked",
    "import.directory_loaded",
    "import.files_synced",
    "import.unmarked",
    "selection.synced",
    "selection.renamed",
    "selection.dir_synced",
    "install.published",
    "generation.keyspaces_removed",
];

/// Where a test cuts the power of a Replica at its first start, at each step of its durable
/// selection record's first write, its directory made up to its Node's, before its Raft starts.
pub const FIRST_SELECTION_STEPS: [&str; 3] = [
    "selection.synced",
    "selection.renamed",
    "selection.dir_synced",
];

/// What becomes of the next Shard snapshot sent ([`Net::plan_transfers`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transfer {
    Whole,
    /// A byte of its record `n`, counted from 0, flipped.
    Damaged(usize),
    /// It stops before its record `n`.
    CutShort(usize),
    /// It is held before its record `n` until [`Net::release`].
    Held(usize),
}

/// A Shard snapshot sent whole: the bytes of its records; its capture on the sender, the one the
/// transfer sent; the time from its first record read to its last imported on the receiver, and
/// opened there; and its installation there, until the receiver answered. And the bytes of the
/// files under the receiver's Node's directory ([`files_under`]) before the transfer, at their
/// most after any record and once imported, and once the install was answered.
#[derive(Debug, Clone, Copy)]
pub struct Timed {
    pub bytes: u64,
    pub capture: Duration,
    pub transfer: Duration,
    pub install: Duration,
    pub disk: [u64; 3],
}

/// A running Replica as the network reaches it: its Raft, the Replica that takes a Shard
/// snapshot sent to it, which start of its Node's it is, and its Node's directory.
#[derive(Clone)]
pub struct Target {
    pub raft: Raft,
    pub replica: Weak<Replica>,
    pub start: u64,
    pub root: PathBuf,
}

/// The bytes of the files under `dir`, none if it is gone.
pub fn bytes_under(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let each = entries
        .flatten()
        .map(|e| match e.file_type().map(|t| t.is_dir()) {
            Ok(true) => bytes_under(&e.path()),
            _ => e.metadata().map_or(0, |m| m.len()),
        });
    each.sum()
}

/// The bytes of the files under a Node's directory `root` but its Engine's database
/// (`directories`), whose journal it sizes ahead: its Shard's directories, every Replica
/// generation's, one being imported among them, and its Replication WAL.
pub fn files_under(root: &Path) -> u64 {
    // Left out, not taken off the whole: the database writes meanwhile.
    let entries = std::fs::read_dir(root).into_iter().flatten().flatten();
    let kept = entries.filter(|e| e.file_name() != "directories");
    kept.map(|e| bytes_under(&e.path())).sum()
}

/// Every Replica of every group of a test, reached by group and id; the links between them,
/// directed; and the seeded draws of delays and losses.
pub struct Net {
    rafts: Mutex<HashMap<(u64, NodeId), Target>>,
    links: Mutex<HashMap<(NodeId, NodeId), Link>>,
    faults: Mutex<Faults>,
    /// AppendEntries without entries delivered: heartbeats, the quorum rounds of Read barriers
    /// among them, and commit updates.
    empty_appends: AtomicU64,
    /// Messages without a delay delivered without a timer, which in real time rounds up to the
    /// next millisecond: for measurements. Off, a message always yields to a timer, as the
    /// seeded schedules were drawn with.
    at_once: AtomicBool,
    /// What becomes of the next Shard snapshots sent, in order; then each is sent whole.
    transfers: Mutex<VecDeque<Transfer>>,
    /// The receiving end of the transfer to each Replica, numbered ([`Receiving`]).
    receiving: Mutex<HashMap<(u64, NodeId), (u64, Receiver)>>,
    /// Shard snapshots sent whole, and records sent.
    pub sent: AtomicU64,
    /// Shard snapshots openraft asked to send, whatever became of them.
    pub tries: AtomicU64,
    pub records: AtomicU64,
    /// Set while a transfer is held ([`Transfer::Held`]).
    pub holding: AtomicBool,
    /// The Replication checkpoint of each Shard snapshot sent whole, in order.
    pub captured: Mutex<Vec<ReplicationCheckpoint>>,
    /// Why each transfer that failed did, in order.
    pub refused: Mutex<Vec<String>>,
    /// Each Shard snapshot sent whole, in real time, in order.
    pub timed: Mutex<Vec<Timed>>,
    release: tokio::sync::Notify,
}

/// Random delays and losses, drawn from a seed in the order messages are sent.
pub struct Faults {
    rng: Rng,
    /// Of every thousand messages, lost.
    pub lost_per_mille: u64,
    pub max_delay: Duration,
}

impl Net {
    pub fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self {
            rafts: Mutex::default(),
            links: Mutex::default(),
            faults: Mutex::new(Faults {
                rng: Rng::new(seed),
                lost_per_mille: 0,
                max_delay: Duration::ZERO,
            }),
            empty_appends: AtomicU64::new(0),
            at_once: AtomicBool::new(false),
            transfers: Mutex::default(),
            receiving: Mutex::default(),
            sent: AtomicU64::new(0),
            tries: AtomicU64::new(0),
            records: AtomicU64::new(0),
            holding: AtomicBool::new(false),
            captured: Mutex::default(),
            refused: Mutex::default(),
            timed: Mutex::default(),
            release: tokio::sync::Notify::new(),
        })
    }

    /// The next Shard snapshots sent go as `transfers` says, in order.
    pub fn plan_transfers(&self, transfers: impl IntoIterator<Item = Transfer>) {
        self.transfers.lock().unwrap().extend(transfers);
    }

    /// Lets a transfer held go on ([`Transfer::Held`]).
    /// A transfer cancelled while held is let go of with its sender: none is let go of later.
    pub fn release(&self) {
        self.holding.store(false, Ordering::SeqCst);
        self.release.notify_waiters();
    }

    /// The next Shard snapshots sent go whole.
    pub fn clear_transfers(&self) {
        self.transfers.lock().unwrap().clear();
    }

    pub fn empty_appends(&self) -> u64 {
        self.empty_appends.load(Ordering::SeqCst)
    }

    pub fn deliver_at_once(&self) {
        self.at_once.store(true, Ordering::SeqCst);
    }

    pub fn faults(&self, lost_per_mille: u64, max_delay: Duration) {
        let mut f = self.faults.lock().unwrap();
        (f.lost_per_mille, f.max_delay) = (lost_per_mille, max_delay);
    }

    pub fn register(&self, group: u64, id: NodeId, target: Target) {
        self.rafts.lock().unwrap().insert((group, id), target);
    }

    /// Replica `id` of `group` stops: a transfer to it is given up.
    pub fn unregister(&self, group: u64, id: NodeId) {
        self.rafts.lock().unwrap().remove(&(group, id));
        self.receiving.lock().unwrap().remove(&(group, id));
    }

    pub fn set(&self, from: NodeId, to: NodeId, link: Link) {
        self.links.lock().unwrap().insert((from, to), link);
    }

    /// Cuts `node` off from every other, both ways.
    pub fn isolate(&self, node: NodeId, others: impl IntoIterator<Item = NodeId>) {
        for other in others.into_iter().filter(|o| *o != node) {
            self.set(node, other, Link::Cut);
            self.set(other, node, Link::Cut);
        }
    }

    pub fn heal(&self) {
        self.links.lock().unwrap().clear();
    }

    /// Every link up and no message lost, delays aside.
    pub fn quiet(&self) -> bool {
        let up = self.links.lock().unwrap().values().all(|l| *l == Link::Up);
        up && self.faults.lock().unwrap().lost_per_mille == 0
    }

    fn link(&self, from: NodeId, to: NodeId) -> Link {
        let links = self.links.lock().unwrap();
        links.get(&(from, to)).copied().unwrap_or(Link::Up)
    }

    /// This message's delay, and whether it is lost.
    fn draw(&self) -> (Duration, bool) {
        let mut f = self.faults.lock().unwrap();
        let lost = f.lost_per_mille > 0 && f.rng.below(1000) < f.lost_per_mille;
        let max = f.max_delay.as_millis() as u64;
        let delay = match max {
            0 => 0,
            max => f.rng.below(max + 1),
        };
        (Duration::from_millis(delay), lost)
    }
}

/// The network of Replica `from` of `group`.
pub struct Factory {
    pub net: Arc<Net>,
    pub group: u64,
    pub from: NodeId,
}

pub struct Conn {
    net: Arc<Net>,
    group: u64,
    from: NodeId,
    to: NodeId,
}

impl RaftNetworkFactory<Types> for Factory {
    type Network = Conn;

    async fn new_client(&mut self, target: NodeId, _node: &openraft::EmptyNode) -> Conn {
        Conn {
            net: Arc::clone(&self.net),
            group: self.group,
            from: self.from,
            to: target,
        }
    }
}

/// A transfer's receiving end, kept with the Replica it is for ([`Net::receiving`]), as a Node
/// keeps it: gone once that Replica stops, or once its sender gives the transfer up.
struct Receiving {
    net: Arc<Net>,
    to: (u64, NodeId),
    transfer: u64,
}

impl Receiving {
    /// To Replica `replica`, `to`, in place of any transfer to it before.
    fn begin(net: &Arc<Net>, to: (u64, NodeId), replica: &Replica) -> Self {
        let transfer = net.tries.load(Ordering::SeqCst);
        let receiver = (transfer, replica.receive_snapshot());
        drop(net.receiving.lock().unwrap().insert(to, receiver));
        let net = Arc::clone(net);
        Self { net, to, transfer }
    }

    fn with<T>(&self, f: impl FnOnce(&mut Receiver) -> std::io::Result<T>) -> std::io::Result<T> {
        match self.net.receiving.lock().unwrap().get_mut(&self.to) {
            Some((transfer, r)) if *transfer == self.transfer => f(r),
            _ => Err(std::io::Error::other("the receiving Replica stopped")),
        }
    }

    fn end(&self) -> std::io::Result<Receiver> {
        self.with(|_| Ok(()))?;
        let ended = self.net.receiving.lock().unwrap().remove(&self.to);
        Ok(ended.expect("still there").1)
    }
}

impl Drop for Receiving {
    fn drop(&mut self) {
        let mut receiving = self.net.receiving.lock().unwrap_or_else(|p| p.into_inner());
        if (receiving.get(&self.to)).is_some_and(|(transfer, _)| *transfer == self.transfer) {
            receiving.remove(&self.to);
        }
    }
}

fn unreachable(e: impl std::fmt::Display) -> Unreachable<Types> {
    Unreachable::from_string(e.to_string())
}

impl Conn {
    /// `call` delivered to the Replica at the other end, its answer returned, unless the link
    /// or a draw loses either: the call then times out, as openraft allows it.
    async fn deliver<T, E, F, Fut>(
        &self,
        option: &RPCOption,
        call: F,
    ) -> Result<T, Unreachable<Types>>
    where
        E: std::fmt::Display,
        F: FnOnce(Raft) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let (delay, lost) = self.net.draw();
        if lost || self.net.link(self.from, self.to) == Link::Cut {
            tokio::time::sleep(option.soft_ttl()).await;
            return Err(unreachable("lost"));
        }
        if !delay.is_zero() || !self.net.at_once.load(Ordering::SeqCst) {
            tokio::time::sleep(delay).await;
        }
        let raft = self.target()?.raft;
        let answer = call(raft).await.map_err(unreachable)?;
        self.answer(option).await?;
        Ok(answer)
    }

    /// The Replica at the other end, running.
    fn target(&self) -> Result<Target, Unreachable<Types>> {
        let target = self
            .net
            .rafts
            .lock()
            .unwrap()
            .get(&(self.group, self.to))
            .cloned();
        target.ok_or_else(|| unreachable("not running"))
    }

    /// An answer's way back, as the link is now.
    async fn answer(&self, option: &RPCOption) -> Result<(), Unreachable<Types>> {
        match self.net.link(self.from, self.to) {
            Link::Up | Link::NoEntries => {}
            Link::Slow(held) => tokio::time::sleep(held).await,
            Link::Cut | Link::Deaf => {
                tokio::time::sleep(option.soft_ttl()).await;
                return Err(unreachable("answer lost"));
            }
        }
        Ok(())
    }

    /// Sends `snapshot` record by record to the Replica at the other end, which checks and
    /// imports each ([`Replica::receive_snapshot`]), as [`Net::plan_transfers`] says, then
    /// installs it there and answers. A transfer refused or cut short is unreachable: openraft
    /// sends it again.
    async fn send_snapshot(
        &self,
        vote: VoteOf<Types>,
        snapshot: SnapshotOf<Types, ShardSnapshot>,
        option: &RPCOption,
    ) -> Result<SnapshotResponse<Types>, Unreachable<Types>> {
        self.net.tries.fetch_add(1, Ordering::SeqCst);
        let (delay, lost) = self.net.draw();
        if lost || self.net.link(self.from, self.to) == Link::Cut {
            tokio::time::sleep(option.soft_ttl()).await;
            return Err(unreachable("lost"));
        }
        tokio::time::sleep(delay).await;
        let target = self.target()?;
        let plan = self.net.transfers.lock().unwrap().pop_front();
        let (started, mut bytes) = (std::time::Instant::now(), 0);
        let replica = target
            .replica
            .upgrade()
            .ok_or_else(|| unreachable("not running"))?;
        let receiving = Receiving::begin(&self.net, (self.group, self.to), &replica);
        drop(replica);
        let before = files_under(&target.root);
        let mut peak = before;
        let capture = snapshot.snapshot.capture_time().expect("captured here");
        let sent = snapshot.snapshot.sends(self.to);
        let records = snapshot.snapshot.records().map_err(unreachable)?;
        for (i, record) in records.enumerate() {
            let mut record = record.map_err(unreachable)?;
            match plan {
                Some(Transfer::Damaged(n)) if n == i => {
                    let at = record.len() / 2;
                    record[at] ^= 0x40;
                }
                Some(Transfer::CutShort(n)) if n == i => return Err(unreachable("cut short")),
                Some(Transfer::Held(n)) if n == i => {
                    self.net.holding.store(true, Ordering::SeqCst);
                    self.net.release.notified().await;
                }
                _ => {}
            }
            receiving
                .with(|r| r.receive(&record))
                .map_err(unreachable)?;
            peak = peak.max(files_under(&target.root));
            bytes += record.len() as u64;
            sent.fetch_add(record.len() as u64, Ordering::SeqCst);
            self.net.records.fetch_add(1, Ordering::SeqCst);
            // Other tasks go on meanwhile: writes, heartbeats.
            tokio::task::yield_now().await;
        }
        let receiver = receiving.end().map_err(unreachable)?;
        let (meta, data) = receiver.finish().await.map_err(unreachable)?;
        let peak = peak.max(files_under(&target.root));
        let transfer = started.elapsed();
        let captured = snapshot.snapshot.checkpoint().expect("captured");
        // A Replica started again meanwhile lost the connection, and what it imported with it.
        let now = self.target()?;
        if now.start != target.start {
            return Err(unreachable("the receiving Replica started again"));
        }
        let raft = now.raft;
        let snapshot = SnapshotOf::<Types, ShardSnapshot> {
            meta,
            snapshot: data,
        };
        let installing = std::time::Instant::now();
        let answer = raft.install_full_snapshot(vote, snapshot).await;
        let answer = answer.map_err(unreachable)?;
        let install = installing.elapsed();
        self.answer(option).await?;
        self.net.sent.fetch_add(1, Ordering::SeqCst);
        self.net.captured.lock().unwrap().push(captured);
        let timed = Timed {
            bytes,
            capture,
            transfer,
            install,
            disk: [before, peak, files_under(&target.root)],
        };
        self.net.timed.lock().unwrap().push(timed);
        Ok(answer)
    }
}

impl RaftNetworkV2<Types> for Conn {
    type SnapshotData = ShardSnapshot;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        let (net, empty) = (Arc::clone(&self.net), rpc.entries.is_empty());
        if !empty && self.net.link(self.from, self.to) == Link::NoEntries {
            tokio::time::sleep(option.soft_ttl()).await;
            return Err(unreachable("entries lost").into());
        }
        let call = |r: Raft| async move {
            net.empty_appends
                .fetch_add(u64::from(empty), Ordering::SeqCst);
            r.append_entries(rpc).await
        };
        Ok(self.deliver(&option, call).await?)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self
            .deliver(&option, |r| async move { r.vote(rpc).await })
            .await?)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self
            .deliver(&option, |r| async move { r.pre_vote(rpc).await })
            .await?)
    }

    /// Carried, so a planned hand-over costs no election (design section 11).
    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<Types>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Types>, RPCError<Types>> {
        let call = |r: Raft| async move { r.handle_transfer_leader(req).await };
        Ok(self.deliver(&option, call).await?)
    }

    /// Ends as openraft cancels it, so a Replica stopped lets go of the snapshot it sends.
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Types>,
        snapshot: SnapshotOf<Types, ShardSnapshot>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let given_up = snapshot.snapshot.given_up();
        let send = async {
            tokio::select! {
                sent = self.send_snapshot(vote, snapshot, &option) => sent,
                () = given_up => Err(unreachable("given up")),
            }
        };
        let send = std::pin::pin!(send);
        let cancel = std::pin::pin!(cancel);
        match futures_util::future::select(cancel, send).await {
            futures_util::future::Either::Left((closed, _)) => Err(StreamingError::Closed(closed)),
            futures_util::future::Either::Right((sent, _)) => {
                if let Err(e) = &sent {
                    self.net.refused.lock().unwrap().push(e.to_string());
                }
                Ok(sent?)
            }
        }
    }
}

// ---- a group of Replicas ----

/// One Replica: its Node's Engine, its filesystems, its open Shard and its running Replica.
pub struct Member {
    pub id: NodeId,
    root: PathBuf,
    /// `None` only while [`Group::reopen_engine`] closes it.
    engine: Option<Engine>,
    /// The Canonical log's, and the Replication WAL's.
    pub engine_fs: Arc<DiskFs>,
    pub wal_fs: Arc<DiskFs>,
    /// With [`Setup::power`], both seen as one disk that loses what it has not synced at a power
    /// cut ([`Group::power_cut`]); a crash armed on it cuts the power of both.
    pub power: Option<Arc<FaultFs>>,
    /// Its clock's skew, which [`Group::set_skew`] sets.
    skew_ms: Arc<AtomicI64>,
    /// The Op id retention period it proposes Batches under from its next start.
    pub retention: Duration,
    /// A Search-only Replica's, brought up from an empty directory ([`Group::add_member`]).
    pub search_only: bool,
    /// The Shard incarnation its Catalog names at its next start, how it then opens, and its id
    /// in its group where that is not its Node's.
    pub incarnation: (u64, Start),
    pub runs_as: Option<NodeId>,
    shard: Option<Arc<Shard>>,
    /// Shared with the writes in flight through it.
    pub replica: Option<Arc<Replica>>,
    /// The running Replica's Replication WAL, which a test reads back.
    pub wal: Option<LogStore<Types>>,
    /// Bumped at each start, so a restarted Replica draws from a seed of its own.
    starts: u64,
    /// Whether its last start was refused as its state is lost.
    pub lost: bool,
    /// The crash point its power is cut at again as it reopens after its next power cut, if any
    /// ([`Group::arm_at_reopen`]).
    reopen_crash: Option<&'static str>,
}

impl Member {
    fn new(dir: &Path, id: NodeId, skew_ms: i64, engine: Option<Engine>, setup: &Setup) -> Self {
        let root = dir.join(format!("node-{id}"));
        let engine = engine.unwrap_or_else(|| {
            Engine::open(&root.join("directories"), setup.engine.clone()).unwrap()
        });
        let mut member = Member {
            id,
            root,
            engine: Some(engine),
            engine_fs: DiskFs::new(setup.durable),
            wal_fs: DiskFs::new(setup.durable),
            power: None,
            skew_ms: Arc::new(AtomicI64::new(skew_ms)),
            retention: RETENTION,
            search_only: false,
            incarnation: (0, Start::Member),
            runs_as: None,
            shard: None,
            replica: None,
            wal: None,
            starts: 0,
            lost: false,
            reopen_crash: None,
        };
        if setup.power {
            member.power = Some(member.disk());
        }
        member
    }

    /// Its Engine's filesystem: on its power, if it has one.
    fn fs(&self) -> Arc<dyn Fs> {
        match &self.power {
            Some(power) => power.clone(),
            None => self.engine_fs.clone(),
        }
    }

    /// Where its Shard is kept, as its Replica sees it.
    pub fn placement(&self, identity: ShardIdentity, clock: Arc<dyn Clock>) -> Placement {
        Placement {
            engine: self.engine.clone().expect("an open Engine"),
            fs: self.fs(),
            root: self.root.join("shard"),
            identity,
            clock,
            record: self.root.join("replicas").join("shard"),
        }
    }

    /// Where its Node keeps its files: `shard`, `wal`, `directories`, and `replicas`, its
    /// Replica's durable selection record.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Its Replication WAL's directory: under its Shard directory, as a Server keeps it, so no
    /// Replica generation's removal touches it.
    pub fn wal_dir(&self) -> PathBuf {
        self.root.join("shard").join("wal")
    }

    /// Its two disks as one that loses power, both counted still.
    fn disk(&self) -> Arc<FaultFs> {
        let split = Split {
            wal: self.wal_dir(),
            wal_fs: Arc::clone(&self.wal_fs),
            engine_fs: Arc::clone(&self.engine_fs),
        };
        Arc::new(FaultFs::new(Arc::new(split)))
    }
}

/// How a test's group is set up.
#[derive(Clone)]
pub struct Setup {
    pub seed: u64,
    pub config: Arc<openraft::Config>,
    pub budget: Budget,
    pub syncer: Syncer,
    /// Each Replica's clock skew, which sets the time it proposes at.
    pub skews_ms: Vec<u64>,
    pub durable: bool,
    /// Each Replica on a [`FaultFs`], which a power cut takes back to what it synced.
    pub power: bool,
    /// Each Replica's Engine's.
    pub engine: EngineConfig,
    /// The size of a segment of each Replica's Replication WAL.
    pub segment_bytes: u64,
    /// What each Replica's Node puts over a Replica generation its Replica installs.
    pub published: Option<Published>,
}

impl Setup {
    /// Three Replicas on one thread in paused time ([`run`]), as a Shard's group is configured.
    pub fn paused(seed: u64) -> Self {
        Self {
            seed,
            config: group::config(),
            budget: Budget::of(&engine_config()),
            syncer: Syncer::blocking(),
            skews_ms: vec![0, 0, 0],
            durable: false,
            power: false,
            engine: engine_config(),
            segment_bytes: SEGMENT_BYTES,
            published: None,
        }
    }

    /// Three Replicas in real time ([`run_threaded`]), their WALs synced by a Syncer's threads.
    pub fn threaded(seed: u64) -> Self {
        Self {
            syncer: Syncer::new(4).unwrap(),
            ..Self::paused(seed)
        }
    }
}

/// What a power cut loses of a Replica's Engine's directories beyond what they synced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lost {
    Nothing,
    /// Its Operation and PK directories: both rebuilt from every Pack.
    Directories,
    /// Every entry of its Operation directory, its applied Seq included, the PK directory kept:
    /// rebuilt from the Packs whose Op ids are not expired (RS4).
    OperationEntries,
}

/// A Shard's Replication group of three Replicas, ids 1 to 3.
pub struct Group {
    _dir: tempfile::TempDir,
    pub net: Arc<Net>,
    pub setup: Setup,
    pub group: u64,
    pub members: BTreeMap<NodeId, Member>,
    start: tokio::time::Instant,
}

/// A distinct seed for Replica `id`'s `n`th start in `group`.
fn seed_of(seed: u64, group: u64, id: NodeId, n: u64) -> u64 {
    let k = group * 1_000 + id as u64 * 10 + n + 1;
    seed ^ k.wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

/// The Engines of three Nodes, under `dir`, which the groups of a test can share.
pub fn engines(dir: &Path) -> Vec<Engine> {
    (1..=3)
        .map(|n| Engine::open(&dir.join(format!("node-{n}")), engine_config()).unwrap())
        .collect()
}

impl Group {
    /// Starts the group: opens every Replica, initializes the group on Replica 1 and waits for a
    /// Primary Replica.
    pub async fn start(setup: Setup) -> Self {
        let net = Net::new(setup.seed);
        let mut group = Self::open(setup, net, 0, None);
        group.start_replicas().await;
        group.initialize().await;
        group.wait_primary(None).await;
        group
    }

    /// Opens the Shards of `group`'s Replicas, each on an Engine of `engines` or of its own; no
    /// Replica runs yet.
    pub fn open(setup: Setup, net: Arc<Net>, group: u64, engines: Option<&[Engine]>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut members = BTreeMap::new();
        for (i, &skew_ms) in setup.skews_ms.iter().enumerate() {
            let id = i as NodeId + 1;
            let engine = engines.map(|e| e[i].clone());
            let member = Member::new(dir.path(), id, skew_ms as i64, engine, &setup);
            members.insert(id, member);
        }
        let mut group = Self {
            _dir: dir,
            net,
            setup,
            group,
            members,
            start: tokio::time::Instant::now(),
        };
        for id in group.ids() {
            group.open_shard(id).unwrap();
        }
        group
    }

    pub async fn start_replicas(&mut self) {
        for id in self.ids() {
            self.start_member(id).await;
        }
    }

    /// Initializes the group on Replica 1.
    pub async fn initialize(&self) {
        self.replica(1).raft().initialize(self.ids()).await.unwrap();
    }

    pub fn ids(&self) -> BTreeSet<NodeId> {
        self.members.keys().copied().collect()
    }

    /// Opens Replica `id`'s Shard, in the Replica generation its selection record names.
    fn open_shard(&mut self, id: NodeId) -> Result<(), LogError> {
        let identity = identity(self.group);
        let clock = self.clock(id);
        let member = self.members.get_mut(&id).unwrap();
        // A Search-only Replica's Shard, once a snapshot was installed in its directory or its
        // first entry applied there, is opened by its Replica (`Placement::open_if_held`).
        if member.search_only {
            return Ok(());
        }
        let placement = member.placement(identity, clock.clone());
        let generation = placement.selected().map_err(|e| LogError::Fs(e.into()))?;
        let generation = generation.unwrap_or(0);
        let (fs, root) = (member.fs(), placement.root_of(generation));
        let engine = member.engine.as_ref().expect("an open Engine");
        let shard = engine.open_replica_generation(fs, &root, (identity, generation), clock)?;
        member.shard = Some(Arc::new(shard));
        Ok(())
    }

    /// Replica `id`'s clock.
    pub fn clock(&self, id: NodeId) -> Arc<TokioClock> {
        Arc::new(TokioClock {
            start: self.start,
            skew_ms: Arc::clone(&self.members[&id].skew_ms),
        })
    }

    /// Sets Replica `id`'s clock `skew_ms` from [`EPOCH_MS`] plus the time elapsed.
    pub fn set_skew(&self, id: NodeId, skew_ms: i64) {
        self.members[&id].skew_ms.store(skew_ms, Ordering::Relaxed);
    }

    pub fn skew(&self, id: NodeId) -> i64 {
        self.members[&id].skew_ms.load(Ordering::Relaxed)
    }

    /// Sets Replica `id`'s clock to read `at_ms` now.
    pub fn set_now(&self, id: NodeId, at_ms: u64) {
        let now = self.clock(id).now_ms() as i64;
        self.set_skew(id, self.skew(id) + at_ms as i64 - now);
    }

    /// Runs Replica `id`'s Engine maintenance as its Node would with its clock moved on by `by`:
    /// seals its active log by age, publishes a manifest with the live Replication
    /// checkpoint, sweeps the Op ids the durable one expires, and compacts every Pack (with the
    /// PK directory flushed and the visibility worker caught up first, as compaction needs). The
    /// clock moves only if `by` is not zero, so a slow clock is not brought forward.
    ///
    /// shortcut: it compacts right after a manifest publication, so the durable Replication
    /// checkpoint never lags the live one when it does and compaction at the live one's time
    /// passes the simulation (`compaction_drops_a_batch_only_once_the_durable_checkpoint_covers_
    /// it_expired` catches it). The cluster simulation (`thoth-server/tests/cluster_simulation.rs`)
    /// runs each Engine's own maintenance, which compacts with entries applied since the last
    /// publication, not repeatably; compact so here once the simulation drives the Engine's
    /// maintenance itself (thoth-ng-5eyq.26).
    pub fn maintain(&self, id: NodeId, by: Duration) {
        if !by.is_zero() {
            self.set_skew(id, self.skew(id) + by.as_millis() as i64);
        }
        let shard = self.shard(id);
        shard.settle_seals().unwrap();
        shard.publish(Default::default()).unwrap();
        // The writer runs its maintenance, the sweep among it, after serving each request.
        shard.settle_seals().unwrap();
        shard.settle_seals().unwrap();
        compact_all(&shard, &self.setup.engine);
    }

    /// Closes Replica `id`'s Engine and opens it again, as its Node's process restarted. The
    /// Replica must be stopped, and its Engine its own, not one of [`engines`].
    pub fn reopen_engine(&mut self, id: NodeId) {
        let config = self.setup.engine.clone();
        let member = self.members.get_mut(&id).unwrap();
        assert!(member.replica.is_none(), "Replica {id} is stopped first");
        member.shard = None;
        drop(member.engine.take());
        let engine = Engine::open(&member.root.join("directories"), config).unwrap();
        member.engine = Some(engine);
    }

    /// Starts Replica `id`, its Shard and Replication WAL opened first if they are not.
    pub async fn start_member(&mut self, id: NodeId) {
        self.try_start_member(id).await.unwrap()
    }

    /// [`Self::start_member`], or why Replica `id` does not serve: its Shard or its Raft refused
    /// to open, and it stays stopped.
    pub async fn try_start_member(&mut self, id: NodeId) -> Result<(), String> {
        if self.members[&id].shard.is_none() {
            self.open_shard(id).map_err(|e| e.to_string())?;
        }
        let (setup, group, clock) = (&self.setup, self.group, self.clock(id));
        let member = self.members.get_mut(&id).unwrap();
        // The Replica holds it from here: an install puts another in its place.
        let shard = member.shard.take();
        let placement = member.placement(identity(group), clock.clone());
        let wal_fs: Arc<dyn Fs> = match &member.power {
            Some(power) => power.clone(),
            None => member.wal_fs.clone(),
        };
        let wal_dir = member.wal_dir();
        let wal = LogStore::open(wal_fs, &wal_dir, &setup.syncer, setup.segment_bytes).unwrap();
        let network = Factory {
            net: Arc::clone(&self.net),
            group,
            from: id,
        };
        let options = Options {
            raft: Arc::clone(&setup.config),
            seed: seed_of(setup.seed, group, id, member.starts),
            budget: setup.budget,
            op_id_retention: member.retention,
            clock,
            // tokio's clock, unskewed: a Confirmation's age is never read against a wall clock.
            freshness_clock: Arc::new(TokioClock {
                start: self.start,
                skew_ms: Arc::new(AtomicI64::new(0)),
            }),
            published: setup.published.clone(),
            shard_incarnation: member.incarnation.0,
            start: member.incarnation.1,
        };
        member.starts += 1;
        let runs_as = member.runs_as.unwrap_or(id);
        let opened = Replica::open(
            runs_as,
            shard,
            placement.clone(),
            wal.clone(),
            network,
            options,
        );
        let opened = opened.await;
        member.lost = (opened.as_ref().err()).is_some_and(thoth_replication::state_lost);
        let replica = opened.map_err(|e| e.to_string())?;
        member.wal = Some(wal);
        let replica = Arc::new(replica);
        let target = Target {
            raft: replica.raft().clone(),
            replica: Arc::downgrade(&replica),
            start: member.starts,
            root: member.root.clone(),
        };
        self.net.register(group, id, target);
        member.replica = Some(replica);
        Ok(())
    }

    /// Cuts Replica `id`'s power, which must run on [`Setup::power`]'s disk: both its disks go
    /// back to what they synced, `directories` (its Engine's Operation and PK directories) is
    /// lost too if asked, and its Node restarts: its Engine, Shard and Replica open again. Why
    /// it does not serve, if it does not.
    pub async fn power_cut(&mut self, id: NodeId, directories: bool) -> Result<(), String> {
        let lost = match directories {
            true => Lost::Directories,
            false => Lost::Nothing,
        };
        self.power_cut_losing(id, lost).await
    }

    /// [`Self::power_cut`], losing `lost` of its Engine's directories.
    pub async fn power_cut_losing(&mut self, id: NodeId, lost: Lost) -> Result<(), String> {
        let (ops, clock) = (identity(self.group).keyspace_name("ops"), self.clock(id));
        let member = &self.members[&id];
        member
            .power
            .as_ref()
            .expect("on a disk that loses power")
            .recover();
        // The Operation directory of the Replica generation its selection record names (RS7),
        // read as the power left it.
        let placement = Placement {
            fs: Arc::new(RealFs),
            ..member.placement(identity(self.group), clock)
        };
        let ops = match placement.selected().unwrap().unwrap_or(0) {
            0 => ops,
            g => format!("{ops}.g{g}"),
        };
        drop(placement);
        if member.replica.is_some() {
            self.stop_member(id).await;
        }
        let config = self.setup.engine.clone();
        let member = self.members.get_mut(&id).unwrap();
        member.shard = None;
        drop(member.engine.take());
        // Back on, no sync fails: a cut inside one ([`Syncs::fail_from`]) is over.
        member.wal_fs.syncs.fail(false);
        member.engine_fs.syncs.fail(false);
        let directories = member.root.join("directories");
        match lost {
            Lost::Nothing => {}
            Lost::Directories => std::fs::remove_dir_all(&directories).unwrap(),
            Lost::OperationEntries => {
                let db = fjall::Database::builder(&directories).open().unwrap();
                let keyspace = db.keyspace(&ops, fjall::KeyspaceCreateOptions::default);
                let keyspace = keyspace.unwrap();
                let keys = keyspace.iter().map(|kv| kv.into_inner().unwrap().0);
                for k in keys.collect::<Vec<_>>() {
                    keyspace.remove(k).unwrap();
                }
                db.persist(fjall::PersistMode::SyncAll).unwrap();
            }
        }
        member.engine = Some(Engine::open(&directories, config).unwrap());
        let power = member.disk();
        if let Some(at) = member.reopen_crash.take() {
            power.arm_crash_point(at);
        }
        member.power = Some(power);
        self.try_start_member(id).await
    }

    /// Cuts Replica `id`'s power again at crash point `at` as it reopens after its next power
    /// cut ([`Self::power_cut`]), which then fails.
    pub fn arm_at_reopen(&mut self, id: NodeId, at: &'static str) {
        self.members.get_mut(&id).unwrap().reopen_crash = Some(at);
    }

    /// Stops Replica `id`, and closes its Shard and Replication WAL.
    pub async fn stop_member(&mut self, id: NodeId) {
        self.net.unregister(self.group, id);
        let member = self.members.get_mut(&id).unwrap();
        let replica = member.replica.take().unwrap();
        let shard = replica.shard();
        member.wal = None;
        replica.shutdown().await;
        drop(replica);
        // The state machine's task lets go of the Shard once it ends, the writes in flight
        // through the Replica once they are answered, and a Shard snapshot it sends once
        // openraft cancels the transfer.
        //
        // shortcut: waits without bound, so a task that never lets go hangs the run until its
        // limit; bound it and name the holder if a stop ever races a stuck apply.
        if let Some(shard) = shard {
            while Arc::strong_count(&shard) > 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    /// Adds Replica `id` on a Node of its own, its directories empty, as a Search-only Replica
    /// brought up from its group's Primary Replica, and starts it: it holds no Shard until it
    /// installs a Shard snapshot or applies its first entry. A member of the group's Membership
    /// once the Primary Replica adds it (`Raft::add_learner`).
    pub async fn add_member(&mut self, id: NodeId) {
        let mut member = Member::new(self._dir.path(), id, 0, None, &self.setup);
        member.search_only = true;
        self.members.insert(id, member);
        self.start_member(id).await;
    }

    /// Adds Replica `id` ([`Self::add_member`]) to the group through its Primary Replica
    /// `primary`, as a Search-only Replica, and waits until it has applied every entry committed
    /// when it was added.
    pub async fn add_search_only(&mut self, primary: NodeId, id: NodeId) {
        self.add_member(id).await;
        let added = self
            .replica(primary)
            .raft()
            .add_learner(id, Default::default(), true);
        let added = added.await.unwrap();
        self.wait_applied(id, added.log_id.index).await;
    }

    /// Builds a snapshot on every running Replica, which publishes its live Replication
    /// checkpoint, and purges its Replication WAL through `upto`, which each must have applied.
    /// A build that waits for a Shard snapshot in transfer is asked for again.
    pub async fn purge(&self, upto: u64) {
        for id in self.running() {
            let raft = self.replica(id).raft();
            let built = |m: &RaftMetrics<Types>| m.snapshot.is_some_and(|s| s.index >= upto);
            for tries in 0.. {
                raft.trigger().snapshot().await.unwrap();
                let wait = raft.wait(Some(Duration::from_secs(1)));
                if wait.metrics(built, "a snapshot").await.is_ok() {
                    break;
                }
                assert!(tries < 60, "Replica {id} built no snapshot within 60 s");
            }
            let wait = raft.wait(Some(Duration::from_secs(60)));
            raft.trigger().purge_log(upto).await.unwrap();
            let purged = |m: &RaftMetrics<Types>| m.purged.is_some_and(|p| p.index >= upto);
            wait.metrics(purged, format!("Replica {id} purges"))
                .await
                .unwrap();
        }
    }

    /// The running Replicas.
    pub fn running(&self) -> Vec<NodeId> {
        let running = self.members.values().filter(|m| m.replica.is_some());
        running.map(|m| m.id).collect()
    }

    pub fn replica(&self, id: NodeId) -> &Replica {
        self.members[&id].replica.as_deref().expect("running")
    }

    /// Replica `id`'s Shard, which it must hold: its selected Replica generation's.
    pub fn shard(&self, id: NodeId) -> Arc<Shard> {
        self.replica(id).shard().expect("a Shard")
    }

    /// Replica `id`'s Replica generations (RS7): the one its durable selection record names,
    /// those its Node holds, on disk or in its Engine's keyspaces, and the one it serves, if it
    /// runs and holds a Shard.
    pub fn generations(&self, id: NodeId) -> (Option<u64>, BTreeSet<u64>, Option<u64>) {
        let member = &self.members[&id];
        let placement = member.placement(identity(self.group), self.clock(id));
        let serving = (member.replica.as_ref()).and_then(|r| r.shard().map(|s| s.generation()));
        let held = placement.held().unwrap();
        (placement.selected().unwrap(), held, serving)
    }

    pub fn metrics(&self, id: NodeId) -> RaftMetrics<Types> {
        self.replica(id).raft().metrics().borrow_watched().clone()
    }

    /// The running Replicas that see themselves Primary Replica, with their Primary term.
    pub fn primaries(&self) -> Vec<(NodeId, u64)> {
        let running = self.members.values().filter(|m| m.replica.is_some());
        running
            .map(|m| (m.id, self.metrics(m.id)))
            .filter(|(_, m)| m.state == ServerState::Leader)
            .map(|(id, m)| (id, m.current_term))
            .collect()
    }

    /// Waits for a Primary Replica other than `not`, which every running Replica not cut off
    /// knows; returns it.
    pub async fn wait_primary(&self, not: Option<NodeId>) -> NodeId {
        for _ in 0..600 {
            let mut primaries = self.primaries();
            primaries.retain(|(id, _)| Some(*id) != not);
            primaries.sort_by_key(|(_, term)| *term);
            if let Some(&(id, term)) = primaries.last() {
                let known = (self.members.values())
                    .filter(|m| m.replica.is_some() && Some(m.id) != not)
                    .all(|m| self.metrics(m.id).current_leader == Some(id));
                if known && self.metrics(id).current_term == term {
                    return id;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("no Primary Replica other than {not:?} within 60 s");
    }

    /// Waits until Replica `id` has applied every entry through `index`.
    pub async fn wait_applied(&self, id: NodeId, index: u64) {
        let wait = self.replica(id).raft().wait(Some(Duration::from_secs(60)));
        wait.applied_index_at_least(Some(index), format!("Replica {id} applies {index}"))
            .await
            .unwrap();
    }

    /// Waits until every running Replica has applied every entry the Primary Replica `primary`
    /// holds. Not its own last applied: it answers an entry before openraft counts it applied.
    pub async fn wait_all_applied(&self, primary: NodeId) {
        let last = self.metrics(primary).last_log_index.unwrap_or(0);
        for m in self.members.values().filter(|m| m.replica.is_some()) {
            self.wait_applied(m.id, last).await;
        }
    }

    pub async fn write(
        &self,
        through: NodeId,
        op: &str,
        value: &str,
    ) -> Result<Written, WriteError> {
        self.replica(through)
            .write(op.into(), mutations(op, value), INGEST_WAIT)
            .await
    }

    /// [`Self::write`] as an entry of the log whatever its Replica applied before, as where it has
    /// that Batch still to apply: what each Replica's apply decides of its Op id (RS1).
    pub async fn propose(
        &self,
        through: NodeId,
        op: &str,
        mutations: Vec<RecordBody>,
    ) -> Result<Written, WriteError> {
        let (replica, retention) = (self.replica(through), self.members[&through].retention);
        propose(replica, &*self.clock(through), retention, op, mutations).await
    }

    /// Hands the Primary Replica's role from `from` to `to`, a planned hand-over.
    pub async fn transfer(&self, from: NodeId, to: NodeId) {
        self.replica(from)
            .raft()
            .trigger()
            .transfer_leader(to)
            .await
            .unwrap();
        assert_eq!(self.wait_primary(Some(from)).await, to);
    }
}

/// What a write of `value` under `op` holds: a Put of `pk-{op}` and one of a key it shares with
/// every write, so later writes change what earlier ones wrote. Under an `sh-` Op id, the shared
/// key's alone: its Batch is wholly dead once another write lands, and compaction drops it once
/// its Op id expires.
pub fn mutations(op: &str, value: &str) -> Vec<RecordBody> {
    let shared = put("pk-shared", &format!("{op}={value}"));
    match op.starts_with("sh-") {
        true => vec![shared],
        false => vec![put(&format!("pk-{op}"), value), shared],
    }
}

/// [`Group::propose`], through `replica` at `clock`'s time.
pub async fn propose(
    replica: &Replica,
    clock: &dyn Clock,
    retention: Duration,
    op: &str,
    mutations: Vec<RecordBody>,
) -> Result<Written, WriteError> {
    let (at, retention) = (clock.now_ms(), retention.as_millis() as u64);
    let shard = (replica.shard()).ok_or(WriteError::NotPrimaryReplica { leader: None })?;
    let batch = shard.prepare_replicated(op.into(), mutations, at, retention);
    let batch = batch.map_err(WriteError::Refused)?.0;
    let proposal = Proposal {
        op_id: batch.op_id,
        frames: batch.frames,
        proposed_at_ms: at,
        op_id_retention_ms: retention,
        held: Default::default(),
    };
    let written = match replica.raft().client_write(proposal).await {
        Ok(written) => written,
        Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => {
            return Err(WriteError::NotPrimaryReplica {
                leader: f.leader_id,
            })
        }
        Err(RaftError::APIError(ClientWriteError::LogEntryDiscarded(f))) => {
            return Err(WriteError::Unknown {
                leader: f.leader_id,
            })
        }
        Err(e) => return Err(WriteError::Stopped(e.to_string())),
    };
    let entry = group::entry_id(&written.log_id);
    match written.data.outcome {
        Outcome::Batch {
            first_seq,
            last_seq,
            deduped,
        } => Ok(Written {
            appended: Appended {
                ack: Ack {
                    first_seq,
                    last_seq,
                },
                deduped,
            },
            entry: Some(entry),
            wal_commit: Duration::ZERO,
            canonical_commit: written.data.canonical_commit,
        }),
        Outcome::OpIdConflict => Err(WriteError::OpIdConflict { entry }),
        Outcome::NoBatch => unreachable!("a proposal's entry carries a Batch"),
    }
}

/// How long a write waits for the ingest limits, as a Server's by default.
pub const INGEST_WAIT: Duration = Duration::from_secs(1);

/// Holds `syncs` until dropped, so a test that fails lets its Engines close.
pub fn hold(syncs: &Syncs) -> Held<'_> {
    syncs.hold(true);
    Held(syncs)
}

pub struct Held<'a>(&'a Syncs);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.0.hold(false);
    }
}

pub fn put(pk: &str, value: &str) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.as_bytes().to_vec(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: thoth_format::encode_payload(&[(
            0,
            ciborium::Value::Bytes(value.as_bytes().to_vec()),
        )]),
    })
}

/// Compacts every Pack of `shard`, once its PK directory is flushed and its visibility worker
/// caught up. A Pack sealed meanwhile past the PK directory's Seq is refused: nothing then.
pub fn compact_all(shard: &Shard, config: &EngineConfig) {
    use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
    shard.flush_pk_directory().unwrap();
    let mut worker = VisibilityWorker::new(shard, None, config.clone()).unwrap();
    while worker.step(shard).unwrap() != VisibilityStep::Idle {}
    let ids: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    if ids.is_empty() {
        return;
    }
    match shard.compact_packs(&ids) {
        Ok(_) | Err(LogError::CompactionRefused(_)) => {}
        Err(e) => panic!("compaction failed: {e}"),
    }
}

/// The new Batches of a Canonical log: each one's entry index, Op id and Seqs.
pub fn batches_of(records: &[LogRecord]) -> Vec<(u64, String, u64, u64)> {
    let (mut out, mut start) = (Vec::new(), None);
    for r in records {
        match &r.body {
            RecordBody::BatchStart(s) => start = Some((s.op_id.clone(), r.seq)),
            RecordBody::BatchCommit(c) => {
                let (op, first) = start.take().expect("a BatchCommit closes a BatchStart");
                let index = c.entry.map_or(0, |e| e.index);
                out.push((index, String::from_utf8_lossy(&op).into(), first, r.seq));
            }
            _ => {}
        }
    }
    out
}

/// Every record of `shard`'s Canonical log, in order.
pub fn records(shard: &Shard) -> Vec<LogRecord> {
    let mut out = Vec::new();
    shard.replay(1, |r| out.push(r.clone())).unwrap();
    out
}

/// What `shard` reads for each key.
pub fn reads(shard: &Shard, keys: &[String]) -> Vec<Option<(Vec<u8>, u64)>> {
    keys.iter()
        .map(|k| {
            let r = shard.get(k.as_bytes()).unwrap();
            r.map(|r| (r.payload, r.doc_key.put_seq))
        })
        .collect()
}

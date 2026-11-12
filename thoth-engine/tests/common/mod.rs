//! Shared harness for Shard tests: a temp shard directory, a manual clock, small configs.
#![allow(dead_code)]
pub mod derived;
pub mod search;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::clock::ManualClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{Fs, RealFs};
use thoth_engine::log::{Ack, AppendError, Shard, ShardIdentity};
use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
use thoth_format::{LogRecord, PayloadEncoding, Put, RecordBody};

pub const IDENTITY: ShardIdentity = ShardIdentity {
    tenant_id: 7,
    collection_id: 0xC011,
    shard_id: 3,
};

pub struct Harness {
    _dir: tempfile::TempDir,
    pub root: PathBuf,
    pub clock: Arc<ManualClock>,
    pub config: EngineConfig,
}

/// Small blocks and a fast maintenance tick, so tests seal and age out quickly. Background
/// compaction and visibility are off, so a test's Packs and generations change only when it
/// compacts or steps a `VisibilityWorker`.
pub fn small_config() -> EngineConfig {
    let mut config = EngineConfig::default();
    config.log.maintenance_interval = Duration::from_millis(2);
    config.compaction.interval = Duration::ZERO;
    config.visibility.interval = Duration::ZERO;
    // Tests train Codebooks by hand (`train` and `install`, or `VectorIndex::maintain`).
    config.vector.trainer_interval = Duration::ZERO;
    // Tests step the Deriver by hand: Delete jobs read unindexed payloads at once, and each
    // step builds one Pack on one thread.
    config.visibility.index_wait = Duration::ZERO;
    config.cpu.max_indexing_cores = 1;
    // The ManualClock never refills a throttle's tokens, and a Shard engages before its first
    // derive (b08): only tests/throttle.rs, which advances the clock, keeps the default lags.
    config.search.freshness_target = Duration::from_secs(1_000_000);
    config.search.freshness_resume = Duration::from_secs(500_000);
    config.validate().unwrap();
    config
}

pub fn harness() -> Harness {
    harness_with(small_config())
}

pub fn harness_with(config: EngineConfig) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    Harness {
        root: dir.path().join("shard"),
        _dir: dir,
        clock: Arc::new(ManualClock::new(1_700_000_000_000)),
        config,
    }
}

impl Harness {
    pub fn open(&self, fs: Arc<dyn Fs>) -> Shard {
        self.try_open(fs).expect("shard opens")
    }

    pub fn try_open(&self, fs: Arc<dyn Fs>) -> Result<Shard, thoth_engine::log::LogError> {
        Shard::open(
            fs,
            &self.root,
            IDENTITY,
            self.config.clone(),
            self.clock.clone(),
        )
    }

    pub fn open_real(&self) -> Shard {
        self.open(Arc::new(RealFs))
    }

    pub fn docs(&self) -> PathBuf {
        self.root.join("docs")
    }

    pub fn active_log(&self) -> PathBuf {
        self.docs().join("active.log")
    }

    pub fn segments(&self) -> PathBuf {
        self.docs().join("segments")
    }
}

/// A Put of `bytes`, carried as the payload's field 0 so the payload is a valid CBOR map (F8).
pub fn put(pk: &str, bytes: &[u8]) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.as_bytes().to_vec(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: cbor_payload(bytes),
    })
}

/// The payload [`put`] stores for `bytes`: `{0: bytes}`.
pub fn cbor_payload(bytes: impl AsRef<[u8]>) -> Vec<u8> {
    thoth_format::encode_payload(&[(0, ciborium::Value::Bytes(bytes.as_ref().to_vec()))])
}

pub fn delete(pk: &str) -> RecordBody {
    RecordBody::DeleteById {
        pk: pk.as_bytes().to_vec(),
    }
}

/// Flushes the PK directory and runs the visibility worker to idle: compaction drops a dead
/// Put only once both have durably consumed it (CC2).
pub fn flush_for_compaction(shard: &Shard, config: &EngineConfig) {
    shard.flush_pk_directory().unwrap();
    let mut w = VisibilityWorker::new(shard, None, config.clone()).unwrap();
    while w.step(shard).unwrap() != VisibilityStep::Idle {}
}

pub fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

pub fn append(shard: &Shard, op_id: &str, mutations: Vec<RecordBody>) -> Result<Ack, AppendError> {
    block_on(shard.append_batch(op_id.as_bytes().to_vec(), mutations))
}

/// A committed Batch as replay reports it.
#[derive(Debug, Clone, PartialEq)]
pub struct Committed {
    pub op_id: Vec<u8>,
    pub first_seq: u64,
    pub last_seq: u64,
    pub mutations: Vec<RecordBody>,
}

/// Every committed Batch, regrouped from the replayed records, checking their framing.
pub fn committed(shard: &Shard) -> Vec<Committed> {
    let mut records = Vec::new();
    shard
        .replay(1, |r: &LogRecord| records.push(r.clone()))
        .unwrap();
    regroup(records)
}

/// Every committed Batch from `from_seq`, a BatchStart's Seq, on.
pub fn committed_from(shard: &Shard, from_seq: u64) -> Vec<Committed> {
    let mut records = Vec::new();
    shard
        .replay(from_seq, |r: &LogRecord| records.push(r.clone()))
        .unwrap();
    regroup_from(records, from_seq - 1)
}

pub fn regroup(records: Vec<LogRecord>) -> Vec<Committed> {
    regroup_from(records, 0)
}

/// Regroups records that follow Seq `prev_seq`.
pub fn regroup_from(records: Vec<LogRecord>, mut prev_seq: u64) -> Vec<Committed> {
    let mut out: Vec<Committed> = Vec::new();
    let mut open: Option<Committed> = None;
    for r in records {
        assert_eq!(r.seq, prev_seq + 1, "replayed Seqs are consecutive");
        prev_seq = r.seq;
        match r.body {
            RecordBody::BatchStart(s) => {
                assert!(open.is_none(), "BatchStart inside a batch");
                open = Some(Committed {
                    op_id: s.op_id,
                    first_seq: r.seq,
                    last_seq: 0,
                    mutations: vec![],
                });
            }
            RecordBody::BatchCommit(c) => {
                let mut b = open.take().expect("BatchCommit outside a batch");
                assert_eq!(b.op_id, c.op_id);
                assert_eq!(b.mutations.len(), c.actual_count as usize);
                b.last_seq = r.seq;
                out.push(b);
            }
            m => open
                .as_mut()
                .expect("mutation outside a batch")
                .mutations
                .push(m),
        }
    }
    assert!(open.is_none(), "replay exposed an uncommitted batch");
    out
}

/// Wraps an [`Fs`]; while closed, every `sync_data` blocks until the gate opens, then succeeds,
/// or fails if the gate opened with `fail`. Lets a test hold a group commit in flight.
pub struct GateFs {
    inner: Arc<dyn Fs>,
    gate: Arc<Gate>,
    skip_sync: bool,
}

#[derive(Default)]
pub struct Gate {
    state: std::sync::Mutex<GateState>,
    changed: std::sync::Condvar,
}

#[derive(Default)]
struct GateState {
    closed: bool,
    fail: bool,
    panic: bool,
    /// Syncs a closed gate still lets through, one each.
    passes: usize,
    /// Syncs currently blocked at the gate.
    waiting: usize,
}

impl Gate {
    pub fn close(&self) {
        self.state.lock().unwrap().closed = true;
    }

    pub fn open(&self, fail: bool) {
        let mut s = self.state.lock().unwrap();
        s.closed = false;
        s.fail = fail;
        self.changed.notify_all();
    }

    /// Lets `n` more syncs through while the gate stays closed.
    pub fn allow(&self, n: usize) {
        self.state.lock().unwrap().passes += n;
        self.changed.notify_all();
    }

    /// Opens the gate so that the held syncs panic, as an engine bug would.
    pub fn open_panicking(&self) {
        let mut s = self.state.lock().unwrap();
        s.closed = false;
        s.panic = true;
        self.changed.notify_all();
    }

    /// Waits until `n` syncs are blocked at the gate, failing the test after five seconds.
    pub fn wait_for_blocked(&self, n: usize) {
        eventually("syncs blocked at the gate", || self.blocked() >= n);
    }

    /// Syncs blocked at the gate now.
    pub fn blocked(&self) -> usize {
        self.state.lock().unwrap().waiting
    }

    fn pass(&self) -> Result<(), thoth_engine::fs::FsError> {
        let mut s = self.state.lock().unwrap();
        s.waiting += 1;
        self.changed.notify_all();
        while s.closed && s.passes == 0 {
            s = self.changed.wait(s).unwrap();
        }
        if s.closed {
            s.passes -= 1;
        }
        s.waiting -= 1;
        if s.panic {
            drop(s);
            panic!("gate panicked the sync");
        }
        if s.fail {
            Err(std::io::Error::other("gate failed the sync").into())
        } else {
            Ok(())
        }
    }
}

impl GateFs {
    pub fn new(inner: Arc<dyn Fs>) -> (Arc<Self>, Arc<Gate>) {
        let gate = Arc::new(Gate::default());
        (
            Arc::new(Self {
                inner,
                gate: gate.clone(),
                skip_sync: false,
            }),
            gate,
        )
    }
}

impl GateFs {
    /// A gate over the real filesystem that skips real syncs, for under a [`FaultFs`].
    pub fn unsynced() -> (Arc<Self>, Arc<Gate>) {
        let gate = Arc::new(Gate::default());
        (
            Arc::new(Self {
                inner: Arc::new(RealFs),
                gate: gate.clone(),
                skip_sync: true,
            }),
            gate,
        )
    }
}

/// The real filesystem without real syncs: for under a [`FaultFs`], which models durability
/// itself, so tests do not pay for `F_FULLFSYNC`.
pub fn unsynced_fs() -> Arc<dyn Fs> {
    Arc::new(GateFs {
        inner: Arc::new(RealFs),
        gate: Arc::default(),
        skip_sync: true,
    })
}

struct GateFile {
    inner: Box<dyn thoth_engine::fs::FsFile>,
    gate: Arc<Gate>,
    skip_sync: bool,
}

use std::path::Path;
use thoth_engine::fs::{FsError, FsFile};

impl Fs for GateFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let inner = self.inner.create(path)?;
        Ok(Box::new(GateFile {
            inner,
            gate: self.gate.clone(),
            skip_sync: self.skip_sync,
        }))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.inner.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let inner = self.inner.open_append(path)?;
        Ok(Box::new(GateFile {
            inner,
            gate: self.gate.clone(),
            skip_sync: self.skip_sync,
        }))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.inner.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.inner.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.inner.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.inner.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        if self.skip_sync {
            return Ok(());
        }
        self.inner.sync_dir(dir)
    }
}

impl FsFile for GateFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.inner.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.inner.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.gate.pass()?;
        if self.skip_sync {
            return Ok(());
        }
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        if self.skip_sync {
            return Ok(());
        }
        self.inner.sync_all()
    }
}

/// Joins `thread`, failing the test if it has not finished within five seconds.
pub fn join_within<T>(thread: std::thread::JoinHandle<T>, what: &str) -> T {
    eventually(what, || thread.is_finished());
    thread.join().unwrap()
}

/// Polls `cond` until it holds, failing the test after 60 s (generous: the gate shares a loaded machine).
pub fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !cond() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The real filesystem, counting the bytes and reads from each path and the read handles open,
/// and the bytes read past what [`FsFile::will_need`] hinted so far on the handle.
#[derive(Default)]
pub struct ReadCountingFs {
    read: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    reads: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    open: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    opens: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    unhinted: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    /// Called before every read.
    on_read: Option<Hook>,
}

impl ReadCountingFs {
    /// Calls `hook` before every read.
    pub fn with_read_hook(hook: Hook) -> Self {
        Self {
            on_read: Some(hook),
            ..Default::default()
        }
    }

    /// Bytes read from files with extension `ext` beyond the end of every hint their handle
    /// had been given.
    pub fn unhinted_bytes(&self, ext: &str) -> u64 {
        let unhinted = self.unhinted.lock().unwrap();
        unhinted
            .iter()
            .filter(|(p, _)| p.extension().is_some_and(|e| e == ext))
            .map(|(_, n)| n)
            .sum()
    }

    /// Read handles ever opened on files with extension `ext`.
    pub fn opens(&self, ext: &str) -> u64 {
        let opens = self.opens.lock().unwrap();
        opens
            .iter()
            .filter(|(p, _)| p.extension().is_some_and(|e| e == ext))
            .map(|(_, n)| n)
            .sum()
    }

    pub fn bytes_read(&self, path: &Path) -> u64 {
        self.read.lock().unwrap().get(path).copied().unwrap_or(0)
    }

    /// Bytes read from every path under `dir`.
    /// `read_at` calls on files with extension `ext`.
    pub fn reads(&self, ext: &str) -> u64 {
        let reads = self.reads.lock().unwrap();
        reads
            .iter()
            .filter(|(p, _)| p.extension().is_some_and(|e| e == ext))
            .map(|(_, n)| n)
            .sum()
    }

    pub fn bytes_read_under(&self, dir: &Path) -> u64 {
        let read = self.read.lock().unwrap();
        read.iter()
            .filter(|(p, _)| p.starts_with(dir))
            .map(|(_, n)| n)
            .sum()
    }

    /// Read handles open now on `path`.
    pub fn open_handles_at(&self, path: &Path) -> u64 {
        self.open.lock().unwrap().get(path).copied().unwrap_or(0)
    }

    /// Read handles open now on files with extension `ext`.
    pub fn open_handles(&self, ext: &str) -> u64 {
        let open = self.open.lock().unwrap();
        open.iter()
            .filter(|(p, _)| p.extension().is_some_and(|e| e == ext))
            .map(|(_, n)| n)
            .sum()
    }
}

struct CountedFile {
    inner: Box<dyn FsFile>,
    path: PathBuf,
    read: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    reads: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    open: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    unhinted: Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>>,
    /// The furthest end of a hint on this handle.
    hinted_to: std::sync::atomic::AtomicU64,
    on_read: Option<Hook>,
}

impl Drop for CountedFile {
    fn drop(&mut self) {
        *self.open.lock().unwrap().get_mut(&self.path).unwrap() -= 1;
    }
}

impl Fs for ReadCountingFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        thoth_engine::fs::RealFs.create(path)
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let inner = thoth_engine::fs::RealFs.open(path)?;
        for count in [&self.open, &self.opens] {
            *count.lock().unwrap().entry(path.to_owned()).or_default() += 1;
        }
        Ok(Box::new(CountedFile {
            inner,
            path: path.to_owned(),
            read: self.read.clone(),
            reads: self.reads.clone(),
            open: self.open.clone(),
            unhinted: self.unhinted.clone(),
            hinted_to: Default::default(),
            on_read: self.on_read.clone(),
        }))
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        thoth_engine::fs::RealFs.open_append(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        thoth_engine::fs::RealFs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        thoth_engine::fs::RealFs.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        thoth_engine::fs::RealFs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        thoth_engine::fs::RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        thoth_engine::fs::RealFs.sync_dir(dir)
    }
}

impl FsFile for CountedFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.inner.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        if let Some(hook) = &self.on_read {
            hook();
        }
        *self
            .read
            .lock()
            .unwrap()
            .entry(self.path.clone())
            .or_default() += buf.len() as u64;
        *self
            .reads
            .lock()
            .unwrap()
            .entry(self.path.clone())
            .or_default() += 1;
        let hinted = self.hinted_to.load(std::sync::atomic::Ordering::Relaxed);
        let end = offset + buf.len() as u64;
        if end > hinted {
            *self
                .unhinted
                .lock()
                .unwrap()
                .entry(self.path.clone())
                .or_default() += end - offset.max(hinted);
        }
        self.inner.read_at(offset, buf)
    }
    fn will_need(&self, offset: u64, len: u64) {
        self.hinted_to
            .fetch_max(offset + len, std::sync::atomic::Ordering::Relaxed);
        self.inner.will_need(offset, len)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.inner.sync_all()
    }
}

pub type Hook = Arc<dyn Fn() + Send + Sync>;

/// RealFs calling its hook on every read of a file whose path ends with the suffix.
pub struct HookedReads(pub &'static str, pub Hook);

struct HookedFile(Box<dyn FsFile>, Hook);

impl Fs for HookedReads {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let f = RealFs.open(p)?;
        Ok(match p.to_string_lossy().ends_with(self.0) {
            true => Box::new(HookedFile(f, self.1.clone())),
            false => f,
        })
    }
    fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<(), FsError> {
        RealFs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> Result<(), FsError> {
        RealFs.remove(p)
    }
    fn list(&self, d: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(d)
    }
    fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(p)
    }
    fn sync_dir(&self, d: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(d)
    }
}

impl FsFile for HookedFile {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.0.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        (self.1)();
        self.0.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.0.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.0.sync_all()
    }
}

/// RealFs asking its callback, on every open, for a hook to call on that file's reads: `None`
/// leaves the file as RealFs opens it. The file holds the hook until it is closed, so a hook
/// capturing a token tells whether the handle is still open.
pub struct HookedOpens(pub OpenHook);

pub type OpenHook = Arc<dyn Fn(&Path) -> Option<Hook> + Send + Sync>;

impl Fs for HookedOpens {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let f = RealFs.open(p)?;
        Ok(match (self.0)(p) {
            Some(hook) => Box::new(HookedFile(f, hook)),
            None => f,
        })
    }
    fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<(), FsError> {
        RealFs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> Result<(), FsError> {
        RealFs.remove(p)
    }
    fn list(&self, d: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(d)
    }
    fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(p)
    }
    fn sync_dir(&self, d: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(d)
    }
}

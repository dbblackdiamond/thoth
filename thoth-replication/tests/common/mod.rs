//! What the Replication WAL's tests share: a type config, a runtime, a filesystem whose syncs
//! are counted and can be held, and a state machine for openraft's storage suite.
#![allow(dead_code)]

use futures_util::TryStreamExt;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, IOFlushed, RaftStateMachine, Snapshot, SnapshotMeta};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::type_config::TypeConfigExt;
use openraft::{EntryPayload, OptionalSend, RaftSnapshotBuilder, StoredMembership};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};

openraft::declare_raft_types!(
    /// An entry's data is a string; nothing is applied.
    pub Types:
        D = String,
        R = (),
        AsyncRuntime = openraft_rt_tokio::TokioRuntime,
);

pub type LogId = LogIdOf<Types>;
pub type Vote = VoteOf<Types>;
pub type Entry = EntryOf<Types>;

/// Runs `future` on one thread, in paused time.
pub fn run<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(future)
}

pub fn log_id(term: u64, index: u64) -> LogId {
    openraft::LogId::new(
        openraft::impls::leader_id_adv::LeaderId { term, node_id: 0 },
        index,
    )
}

/// The entry at (`term`, `index`), its data naming both.
pub fn entry(term: u64, index: u64) -> Entry {
    Entry::new_normal(log_id(term, index), format!("{term}.{index}"))
}

/// A callback, and what it is called with once the write it is given to is durable.
pub fn flushed() -> (
    IOFlushed<Types>,
    impl Future<Output = io::Result<()>> + Unpin,
) {
    let (tx, rx) = Types::oneshot();
    let rx = futures_util::FutureExt::map(rx, |r| {
        r.unwrap_or_else(|_| Err(io::Error::other("callback dropped")))
    });
    (IOFlushed::signal(tx), rx)
}

/// Operations of a test's filesystem: counted, held while [`Syncs::hold`] is on, and panicking
/// while [`Syncs::panic`] is.
#[derive(Default)]
pub struct Syncs {
    count: AtomicU64,
    /// Whether syncs are held, and how many held ones may still pass.
    held: Mutex<(bool, u64)>,
    released: Condvar,
    panics: AtomicBool,
    fails: AtomicBool,
    /// The count of the first sync of [`Self::fail_from`], 0 for none.
    fail_from: AtomicU64,
}

impl Syncs {
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }

    pub fn hold(&self, held: bool) {
        *self.held.lock().unwrap() = (held, 0);
        self.released.notify_all();
    }

    /// Lets one held sync pass; the next is held.
    pub fn let_one_pass(&self) {
        self.held.lock().unwrap().1 += 1;
        self.released.notify_all();
    }

    pub fn panic(&self, panics: bool) {
        self.panics.store(panics, Ordering::SeqCst);
    }

    /// Makes each sync of a filesystem that asks ([`Self::failing`]) fail, once it passes; off,
    /// ends [`Self::fail_from`] too.
    pub fn fail(&self, fails: bool) {
        self.fails.store(fails, Ordering::SeqCst);
        if !fails {
            self.fail_from.store(0, Ordering::SeqCst);
        }
    }

    /// Makes the `n`th sync from now (1: the next) fail, and each one after it, for a filesystem
    /// that asks: the power goes inside that sync.
    pub fn fail_from(&self, n: u64) {
        self.fail_from.store(self.count() + n, Ordering::SeqCst);
    }

    /// Whether the sync [`Self::fail_from`] named has come.
    pub fn tripped(&self) -> bool {
        let from = self.fail_from.load(Ordering::SeqCst);
        from > 0 && self.count() >= from
    }

    pub fn failing(&self) -> bool {
        self.fails.load(Ordering::SeqCst) || self.tripped()
    }

    pub fn pass(&self) {
        assert!(
            !self.panics.load(Ordering::SeqCst),
            "a panic injected in a test"
        );
        let held = self.held.lock().unwrap();
        let mut held = (self.released)
            .wait_while(held, |&mut (held, passes)| held && passes == 0)
            .unwrap();
        if held.0 {
            held.1 -= 1;
        }
        drop(held);
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}

/// Files in memory, with their syncs counted: for a store, and for under a `FaultFs`, which
/// models durability itself. Crash runs then cost no disk I/O.
#[derive(Default)]
pub struct MemFs {
    files: Mutex<BTreeMap<PathBuf, Arc<Mutex<Vec<u8>>>>>,
    pub syncs: Arc<Syncs>,
    /// A removal is made, then held here before it returns.
    pub removes: Syncs,
}

struct MemFile(Arc<Mutex<Vec<u8>>>, Arc<Syncs>);

fn not_found(path: &Path) -> FsError {
    FsError::Io(io::Error::new(
        io::ErrorKind::NotFound,
        path.display().to_string(),
    ))
}

impl MemFs {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// A filesystem holding a copy of every file of this one.
    pub fn copy(&self) -> Arc<Self> {
        let files = self.files.lock().unwrap();
        let copy = files.iter().map(|(path, file)| {
            let bytes = file.lock().unwrap().clone();
            (path.clone(), Arc::new(Mutex::new(bytes)))
        });
        Arc::new(Self {
            files: Mutex::new(copy.collect()),
            ..Self::default()
        })
    }

    /// Flips a bit of byte `at` of the file at `path`, in place: under its open handles too.
    #[allow(dead_code)]
    pub fn flip(&self, path: &Path, at: usize) {
        self.files.lock().unwrap()[path].lock().unwrap()[at] ^= 1;
    }

    fn file(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let files = self.files.lock().unwrap();
        let file = files.get(path).ok_or_else(|| not_found(path))?;
        Ok(Box::new(MemFile(Arc::clone(file), Arc::clone(&self.syncs))))
    }
}

impl Fs for MemFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let mut files = self.files.lock().unwrap();
        if files.contains_key(path) {
            let exists = io::Error::new(io::ErrorKind::AlreadyExists, path.display().to_string());
            return Err(FsError::Io(exists));
        }
        let file = Arc::new(Mutex::new(Vec::new()));
        files.insert(path.to_owned(), Arc::clone(&file));
        Ok(Box::new(MemFile(file, Arc::clone(&self.syncs))))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.file(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.file(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        let mut files = self.files.lock().unwrap();
        let file = files.remove(from).ok_or_else(|| not_found(from))?;
        files.insert(to.to_owned(), file);
        Ok(())
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        let removed = self.files.lock().unwrap().remove(path);
        removed.ok_or_else(|| not_found(path))?;
        self.removes.pass();
        Ok(())
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        let files = self.files.lock().unwrap();
        let names = files.keys().filter(|p| p.parent() == Some(dir));
        Ok(names
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect())
    }
    fn create_dir_all(&self, _path: &Path) -> Result<(), FsError> {
        Ok(())
    }
    fn sync_dir(&self, _dir: &Path) -> Result<(), FsError> {
        Ok(())
    }
}

impl FsFile for MemFile {
    fn len(&self) -> u64 {
        self.0.lock().unwrap().len() as u64
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(())
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        let data = self.0.lock().unwrap();
        let at = offset as usize;
        let src = data.get(at..at + buf.len());
        let eof = || FsError::Io(io::Error::from(io::ErrorKind::UnexpectedEof));
        buf.copy_from_slice(src.ok_or_else(eof)?);
        Ok(())
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.0.lock().unwrap().resize(len as usize, 0);
        Ok(())
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.1.pass();
        Ok(())
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.sync_data()
    }
}

/// The real filesystem, with its file syncs counted.
pub struct CountedFs(pub Arc<Syncs>);

struct CountedFile(Box<dyn FsFile>, Arc<Syncs>);

impl CountedFs {
    pub fn new() -> Arc<Self> {
        Arc::new(Self(Arc::default()))
    }

    fn wrap(&self, file: Box<dyn FsFile>) -> Box<dyn FsFile> {
        Box::new(CountedFile(file, Arc::clone(&self.0)))
    }
}

impl Fs for CountedFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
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
        RealFs.sync_dir(dir)
    }
}

impl FsFile for CountedFile {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.0.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.0.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.1.pass();
        self.0.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.1.pass();
        self.0.sync_all()
    }
}

/// What the suite's state machine holds: the last entry applied and the membership.
pub type Applied = (Option<LogId>, StoredMembershipOf<Types>);

/// A state machine in memory, for openraft's storage suite: what has been applied, and the
/// last snapshot built.
#[derive(Clone, Default)]
pub struct Machine(Arc<Mutex<(Applied, Option<Built>)>>);

type Built = SnapshotOf<Types, Applied>;

impl RaftSnapshotBuilder<Types> for Machine {
    type SnapshotData = Applied;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, Applied>> {
        let mut machine = self.0.lock().unwrap();
        let applied = machine.0.clone();
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_log_id: applied.0,
                last_membership: applied.1.clone(),
            },
            snapshot: applied,
        };
        machine.1 = Some(snapshot.clone());
        Ok(snapshot)
    }
}

impl RaftStateMachine<Types> for Machine {
    type SnapshotData = Applied;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<Applied> {
        Ok(self.0.lock().unwrap().0.clone())
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: futures_util::Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            {
                let applied = &mut self.0.lock().unwrap().0;
                applied.0 = Some(entry.log_id);
                if let EntryPayload::Membership(m) = &entry.payload {
                    applied.1 = StoredMembership::new(Some(entry.log_id()), m.clone());
                }
            }
            if let Some(responder) = responder {
                responder.send(());
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Types>,
        snapshot: Applied,
    ) -> io::Result<()> {
        let mut machine = self.0.lock().unwrap();
        machine.0 = snapshot.clone();
        machine.1 = Some(Snapshot {
            meta: meta.clone(),
            snapshot,
        });
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, Applied>>> {
        Ok(self.0.lock().unwrap().1.clone())
    }
}

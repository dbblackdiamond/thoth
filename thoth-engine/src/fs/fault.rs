use super::{Fs, FsError, FsFile, OpKind};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard};

/// Wraps any [`Fs`] and injects faults by operation count or at named crash points, while
/// tracking what a power cut would leave on disk.
///
/// Operations are counted per [`OpKind`] from creation, 1-based. A fault fires once:
/// - [`FaultFs::fail_at`]: the op is not performed and returns [`FsError::Injected`].
/// - [`FaultFs::crash_at`]: the op is not performed and the power is cut.
/// - [`FaultFs::tear_append`]: the append writes a prefix, then the power is cut.
///
/// Faults under one directory, as a disk under one Shard, last until [`FaultFs::release`]:
/// [`FaultFs::hold`] makes each append and sync of a file under it wait, and
/// [`FaultFs::fail_under`] makes each create, open, append and sync of a file under it fail.
///
/// **Durability model.** File bytes become durable on `sync_data`/`sync_all` of that file.
/// A directory entry (create, rename, remove) becomes durable on `sync_dir` of its parent.
/// Files that existed before this `FaultFs` first touched them count as durable. After a power
/// cut every operation, on the fs and on files opened through it, returns [`FsError::Crashed`].
/// [`FaultFs::recover`] rewrites the touched paths on the underlying fs to their durable state
/// and hands it back. Unsynced bytes are dropped, or, with [`FaultFs::with_partial_writes`], a
/// seeded random prefix of unsynced appended bytes survives, as a device may have written it.
/// Unsynced namespace operations are dropped, or, with [`FaultFs::with_partial_dir_entries`], a
/// seeded random subset of them survives, each whole and in order, as a journaling fs may have
/// committed some (a rename can be durable while an earlier create is not).
///
/// **Concurrency.** Every operation holds the read side of an I/O lock across its real I/O, so
/// operations run in parallel; fault state sits behind a short-held mutex. An operation that
/// completes after the power cut records its volatile effect but returns [`FsError::Crashed`] and
/// makes nothing durable. [`FaultFs::recover`] takes the write side, so it rewrites the disk only
/// once no operation is in flight. Operations racing on the same path are not supported.
///
/// shortcut: directories count as durable as soon as `create_dir_all` returns; model their
/// entries like files if a protocol ever depends on syncing a new directory's parent.
pub struct FaultFs {
    inner: Arc<dyn Fs>,
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    io: RwLock<()>,
    /// Notified by [`FaultFs::release`].
    released: Condvar,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        // A panicking test thread must not hide the fault state from the others.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn io(&self) -> RwLockReadGuard<'_, ()> {
        self.io
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Counts the op and returns its fault, if any; the caller holds `io()` across the op.
    fn before(&self, op: OpKind) -> Result<Option<Fault>, FsError> {
        self.state().before(op)
    }

    /// Waits while [`FaultFs::hold`] holds the files under a directory holding `path`; before
    /// `io()`, so a power cut meanwhile is not held up.
    fn wait_unheld(&self, path: &Path) {
        let mut state = self.state();
        while state
            .held
            .as_deref()
            .is_some_and(|dir| path.starts_with(dir))
        {
            state = (self.released.wait(state)).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    Fail,
    Crash,
    Tear { keep: usize },
}

#[derive(Default)]
struct State {
    counts: HashMap<OpKind, u64>,
    faults: HashMap<(OpKind, u64), Fault>,
    /// Crash point name -> the hit (1-based, counted from creation) that cuts the power.
    armed: HashMap<String, u64>,
    /// Crash point name -> the hit that fails, without cutting the power.
    failing: HashMap<String, u64>,
    /// Calls per crash point name.
    point_hits: HashMap<String, u64>,
    seen: Vec<String>,
    crashed: bool,
    recovered: bool,
    partial_seed: Option<u64>,
    /// Seed for keeping a random subset of unsynced namespace operations.
    entry_seed: Option<u64>,
    /// Inodes whose sync failed; they never become durable again.
    poisoned: HashSet<usize>,
    /// The directory whose files' appends and syncs wait, until released.
    held: Option<PathBuf>,
    /// The directory whose files fail to be created, opened, appended to or synced, until
    /// released.
    failing_under: Option<PathBuf>,
    model: Model,
}

impl State {
    /// An op that finished after the power cut must not report success.
    fn finish<T>(&self, value: T) -> Result<T, FsError> {
        if self.crashed {
            Err(FsError::Crashed)
        } else {
            Ok(value)
        }
    }

    /// [`State::before`] for an op on the file at `path`, which fails under the directory
    /// [`FaultFs::fail_under`] names.
    fn before_on(&mut self, op: OpKind, path: &Path) -> Result<Option<Fault>, FsError> {
        let fault = self.before(op)?;
        match self
            .failing_under
            .as_deref()
            .is_some_and(|dir| path.starts_with(dir))
        {
            true => Err(FsError::Injected {
                op,
                nth: self.counts[&op],
            }),
            false => Ok(fault),
        }
    }

    /// Counts the op and returns the fault to apply to it, if any.
    fn before(&mut self, op: OpKind) -> Result<Option<Fault>, FsError> {
        if self.crashed {
            return Err(FsError::Crashed);
        }
        let nth = self.counts.entry(op).or_default();
        *nth += 1;
        let nth = *nth;
        match self.faults.remove(&(op, nth)) {
            None => Ok(None),
            Some(Fault::Fail) => {
                tracing::warn!(?op, nth, "fault injected: failing operation");
                Err(FsError::Injected { op, nth })
            }
            Some(Fault::Crash) => {
                tracing::warn!(?op, nth, "fault injected: power cut");
                self.crashed = true;
                Err(FsError::Crashed)
            }
            Some(tear) => Ok(Some(tear)),
        }
    }
}

/// A file's contents as the process sees them and as the disk holds them.
struct Inode {
    volatile: Vec<u8>,
    durable: Vec<u8>,
}

/// Shadow of every path this fs touched. Names map to inodes so a rename moves data, not bytes.
#[derive(Default)]
struct Model {
    inodes: Vec<Inode>,
    volatile: BTreeMap<PathBuf, usize>,
    durable: BTreeMap<PathBuf, usize>,
    /// Namespace operations not yet made durable by a `sync_dir`, in order.
    pending: Vec<NsOp>,
}

/// One namespace operation; a power cut keeps or drops it whole.
enum NsOp {
    Link(PathBuf, usize),
    Unlink(PathBuf),
    Rename {
        from: PathBuf,
        to: PathBuf,
        ino: usize,
    },
}

impl NsOp {
    fn in_dir(&self, dir: &Path) -> bool {
        let p = match self {
            NsOp::Link(p, _) | NsOp::Unlink(p) => p,
            // shortcut: renames stay within one directory here; a cross-directory rename would
            // need both parents synced.
            NsOp::Rename { to, .. } => to,
        };
        p.parent() == Some(dir)
    }

    fn apply(&self, entries: &mut BTreeMap<PathBuf, usize>) {
        match self {
            NsOp::Link(p, ino) => {
                entries.insert(p.clone(), *ino);
            }
            NsOp::Unlink(p) => {
                entries.remove(p);
            }
            NsOp::Rename { from, to, ino } => {
                entries.remove(from);
                entries.insert(to.clone(), *ino);
            }
        }
    }
}

impl Model {
    fn add(&mut self, path: &Path, content: Vec<u8>, durable_entry: bool) -> usize {
        self.inodes.push(Inode {
            durable: if durable_entry {
                content.clone()
            } else {
                Vec::new()
            },
            volatile: content,
        });
        let ino = self.inodes.len() - 1;
        self.volatile.insert(path.to_owned(), ino);
        if durable_entry {
            self.durable.insert(path.to_owned(), ino);
        }
        ino
    }

    fn knows(&self, path: &Path) -> bool {
        self.volatile.contains_key(path) || self.durable.contains_key(path)
    }

    fn write(&mut self, ino: usize, at: u64, buf: &[u8]) {
        let data = &mut self.inodes[ino].volatile;
        let end = at as usize + buf.len();
        if data.len() < end {
            data.resize(end, 0);
        }
        data[at as usize..end].copy_from_slice(buf);
    }

    fn sync(&mut self, ino: usize) {
        let inode = &mut self.inodes[ino];
        inode.durable.clone_from(&inode.volatile);
    }

    fn sync_dir(&mut self, dir: &Path) {
        let in_dir: Vec<PathBuf> = self
            .volatile
            .keys()
            .chain(self.durable.keys())
            .filter(|p| p.parent() == Some(dir))
            .cloned()
            .collect();
        for path in in_dir {
            match self.volatile.get(&path) {
                Some(&ino) => self.durable.insert(path, ino),
                None => self.durable.remove(&path),
            };
        }
        self.pending.retain(|op| !op.in_dir(dir));
    }

    /// The directory entries a power cut leaves: the durable ones, plus each pending operation
    /// that `rng` keeps (all are dropped without one).
    fn surviving_entries(&self, rng: Option<&mut SplitMix64>) -> BTreeMap<PathBuf, usize> {
        let mut entries = self.durable.clone();
        if let Some(rng) = rng {
            for op in &self.pending {
                if rng.below(2) == 1 {
                    op.apply(&mut entries);
                }
            }
        }
        entries
    }

    /// The bytes a power cut leaves for `ino`.
    fn durable_view(&self, ino: usize, rng: Option<&mut SplitMix64>) -> Vec<u8> {
        let Inode { volatile, durable } = &self.inodes[ino];
        match rng {
            // Only appends past the durable bytes can be partially written in order; anything that
            // rewrote durable bytes (a truncation then append) stays all-or-nothing.
            Some(rng) if volatile.len() > durable.len() && volatile.starts_with(durable) => {
                let extra = (volatile.len() - durable.len()) as u64;
                volatile[..durable.len() + rng.below(extra + 1) as usize].to_vec()
            }
            _ => durable.clone(),
        }
    }
}

/// Small deterministic generator so a partial-write seed replays exactly.
struct SplitMix64(u64);

impl SplitMix64 {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

fn is_not_found(e: &FsError) -> bool {
    matches!(e, FsError::Io(io) if io.kind() == std::io::ErrorKind::NotFound)
}

impl FaultFs {
    pub fn new(inner: Arc<dyn Fs>) -> Self {
        Self {
            inner,
            shared: Arc::default(),
        }
    }

    /// Like [`FaultFs::new`], but a power cut keeps a random prefix of each file's unsynced
    /// appended bytes, chosen deterministically from `seed`.
    pub fn with_partial_writes(inner: Arc<dyn Fs>, seed: u64) -> Self {
        let fs = Self::new(inner);
        fs.shared.state().partial_seed = Some(seed);
        fs
    }

    /// Like [`FaultFs::new`], but a power cut keeps a random subset of the unsynced namespace
    /// operations (create, rename, remove), each whole and in order, chosen from `seed`.
    pub fn with_partial_dir_entries(inner: Arc<dyn Fs>, seed: u64) -> Self {
        let fs = Self::new(inner);
        fs.shared.state().entry_seed = Some(seed);
        fs
    }

    /// The `nth` operation of kind `op` fails without being performed.
    pub fn fail_at(&self, op: OpKind, nth: u64) {
        self.shared.state().faults.insert((op, nth), Fault::Fail);
    }

    /// The `nth` operation of kind `op` is not performed and the power is cut.
    pub fn crash_at(&self, op: OpKind, nth: u64) {
        self.shared.state().faults.insert((op, nth), Fault::Crash);
    }

    /// The `nth` append writes only its first `keep` bytes, then the power is cut. The device is
    /// taken to have flushed that file in order: its bytes up to the tear survive, synced or not.
    pub fn tear_append(&self, nth: u64, keep: usize) {
        self.shared
            .state()
            .faults
            .insert((OpKind::Append, nth), Fault::Tear { keep });
    }

    /// The next [`Fs::crash_point`] call with this name cuts the power.
    pub fn arm_crash_point(&self, name: &str) {
        let mut state = self.shared.state();
        let next = state.point_hits.get(name).copied().unwrap_or(0) + 1;
        state.armed.insert(name.to_owned(), next);
    }

    /// The `nth` call (1-based, counted from creation) of the crash point `name` cuts the power.
    pub fn arm_crash_point_at(&self, name: &str, nth: u64) {
        self.shared.state().armed.insert(name.to_owned(), nth);
    }

    /// The `nth` call (1-based, counted from creation) of the crash point `name` fails, and
    /// the power stays on: the protocol stops there as if its next operation had failed.
    pub fn fail_crash_point_at(&self, name: &str, nth: u64) {
        self.shared.state().failing.insert(name.to_owned(), nth);
    }

    /// From now until [`FaultFs::release`], each append and sync of a file under `dir` waits,
    /// by the path it was opened at: a disk that hangs there while the rest of the fs goes on.
    pub fn hold(&self, dir: &Path) {
        self.shared.state().held = Some(dir.to_owned());
    }

    /// From now until [`FaultFs::release`], each create, open, append and sync of a file under
    /// `dir` fails with [`FsError::Injected`], a sync poisoning its file as any failed sync does:
    /// a disk that fails there while the rest of the fs goes on.
    pub fn fail_under(&self, dir: &Path) {
        self.shared.state().failing_under = Some(dir.to_owned());
    }

    /// Ends [`FaultFs::hold`] and [`FaultFs::fail_under`]: the operations held go on.
    pub fn release(&self) {
        let mut state = self.shared.state();
        (state.held, state.failing_under) = (None, None);
        self.shared.released.notify_all();
    }

    /// How many times the crash point `name` has been reached.
    pub fn crash_point_hits(&self, name: &str) -> u64 {
        self.shared
            .state()
            .point_hits
            .get(name)
            .copied()
            .unwrap_or(0)
    }

    /// Crash point names hit so far, in first-hit order: run once to enumerate a protocol's
    /// steps, then crash at each in turn.
    pub fn crash_points_seen(&self) -> Vec<String> {
        self.shared.state().seen.clone()
    }

    pub fn op_count(&self, op: OpKind) -> u64 {
        self.shared.state().counts.get(&op).copied().unwrap_or(0)
    }

    pub fn crashed(&self) -> bool {
        self.shared.state().crashed
    }

    /// Cuts the power if it is still on, waits for in-flight operations, rewrites every touched
    /// path on the underlying fs to its durable state (once; later calls just return it), and
    /// returns the underlying fs.
    ///
    /// Panics if the underlying fs fails while being rewritten: there is no state to fall back to.
    pub fn recover(&self) -> Arc<dyn Fs> {
        // Cut the power first so in-flight ops finish as Crashed, then wait them out.
        self.shared.state().crashed = true;
        let _no_io = self
            .shared
            .io
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut state = self.shared.state();
        if !state.recovered {
            state.recovered = true;
            let mut rng = state.partial_seed.map(SplitMix64);
            let model = &state.model;
            let entries = model.surviving_entries(state.entry_seed.map(SplitMix64).as_mut());
            let views: BTreeMap<usize, Vec<u8>> = entries
                .values()
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .map(|ino| (ino, model.durable_view(ino, rng.as_mut())))
                .collect();
            let paths: BTreeSet<&PathBuf> = model
                .volatile
                .keys()
                .chain(model.durable.keys())
                .chain(entries.keys())
                .collect();
            for path in paths {
                match self.inner.remove(path) {
                    Err(e) if !is_not_found(&e) => {
                        panic!("recover: removing {}: {e}", path.display())
                    }
                    _ => {}
                }
                if let Some(ino) = entries.get(path) {
                    let mut f = self
                        .inner
                        .create(path)
                        .unwrap_or_else(|e| panic!("recover: {}: {e}", path.display()));
                    f.append(&views[ino])
                        .unwrap_or_else(|e| panic!("recover: {}: {e}", path.display()));
                }
            }
        }
        Arc::clone(&self.inner)
    }

    /// Brings a path this fs has never seen into the model, as durable, if it exists on disk.
    fn import(&self, model: &mut Model, path: &Path) -> Result<(), FsError> {
        if model.knows(path) {
            return Ok(());
        }
        match self.inner.open(path) {
            Ok(f) => {
                let mut content = vec![0; f.len() as usize];
                f.read_at(0, &mut content)?;
                model.add(path, content, true);
                Ok(())
            }
            Err(e) if is_not_found(&e) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Runs a namespace operation with its fault check, real op and model update under one state
    /// lock, so the model and the disk see namespace changes in the same order. These ops are
    /// fast; the slow ones (syncs) release the state lock during their I/O.
    fn namespace_op<T>(
        &self,
        op: OpKind,
        run: impl FnOnce(&mut State) -> Result<T, FsError>,
    ) -> Result<T, FsError> {
        let _io = self.shared.io();
        let mut state = self.shared.state();
        state.before(op)?;
        run(&mut state)
    }

    /// [`Self::namespace_op`] creating or opening `path`.
    fn opening(
        &self,
        op: OpKind,
        path: &Path,
        run: impl FnOnce(&mut State) -> Result<Box<dyn FsFile>, FsError>,
    ) -> Result<Box<dyn FsFile>, FsError> {
        let _io = self.shared.io();
        let mut state = self.shared.state();
        state.before_on(op, path)?;
        run(&mut state)
    }

    fn open_with(
        &self,
        op: OpKind,
        path: &Path,
        open: impl FnOnce(&Path) -> Result<Box<dyn FsFile>, FsError>,
    ) -> Result<Box<dyn FsFile>, FsError> {
        self.opening(op, path, |state| {
            self.import(&mut state.model, path)?;
            let file = open(path)?;
            let ino = *state
                .model
                .volatile
                .get(path)
                .expect("an openable path was imported");
            Ok(self.wrap(file, ino, path))
        })
    }

    fn wrap(&self, file: Box<dyn FsFile>, ino: usize, path: &Path) -> Box<dyn FsFile> {
        Box::new(FaultFile {
            inner: file,
            ino,
            path: path.to_owned(),
            shared: Arc::clone(&self.shared),
        })
    }
}

impl Fs for FaultFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.opening(OpKind::Create, path, |state| {
            self.import(&mut state.model, path)?;
            let file = self.inner.create(path)?;
            let ino = state.model.add(path, Vec::new(), false);
            state.model.pending.push(NsOp::Link(path.to_owned(), ino));
            Ok(self.wrap(file, ino, path))
        })
    }

    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.open_with(OpKind::Open, path, |p| self.inner.open(p))
    }

    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.open_with(OpKind::OpenAppend, path, |p| self.inner.open_append(p))
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.namespace_op(OpKind::Rename, |state| {
            self.import(&mut state.model, from)?;
            self.import(&mut state.model, to)?;
            self.inner.rename(from, to)?;
            if let Some(ino) = state.model.volatile.remove(from) {
                state.model.volatile.insert(to.to_owned(), ino);
                state.model.pending.push(NsOp::Rename {
                    from: from.to_owned(),
                    to: to.to_owned(),
                    ino,
                });
            }
            Ok(())
        })
    }

    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.namespace_op(OpKind::Remove, |state| {
            self.import(&mut state.model, path)?;
            self.inner.remove(path)?;
            state.model.volatile.remove(path);
            state.model.pending.push(NsOp::Unlink(path.to_owned()));
            Ok(())
        })
    }

    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.namespace_op(OpKind::List, |_| self.inner.list(dir))
    }

    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.namespace_op(OpKind::CreateDirAll, |_| self.inner.create_dir_all(path))
    }

    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        let _io = self.shared.io();
        self.shared.before(OpKind::SyncDir)?;
        self.inner.sync_dir(dir)?;
        let mut state = self.shared.state();
        state.finish(())?;
        state.model.sync_dir(dir);
        Ok(())
    }

    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        let mut state = self.shared.state();
        if !state.seen.iter().any(|s| s == name) {
            state.seen.push(name.to_owned());
        }
        let hit = {
            let hits = state.point_hits.entry(name.to_owned()).or_default();
            *hits += 1;
            *hits
        };
        let armed = state.armed.get(name) == Some(&hit);
        if armed {
            state.armed.remove(name);
        }
        if state.crashed || armed {
            tracing::warn!(name, "fault injected: power cut at crash point");
            state.crashed = true;
            return Err(FsError::Crashed);
        }
        if state.failing.get(name) == Some(&hit) {
            state.failing.remove(name);
            tracing::warn!(name, "fault injected: failure at crash point");
            return Err(FsError::Io(std::io::Error::other(
                "injected failure at a crash point",
            )));
        }
        Ok(())
    }
}

struct FaultFile {
    inner: Box<dyn FsFile>,
    ino: usize,
    /// As it was opened, for [`FaultFs::hold`].
    path: PathBuf,
    shared: Arc<Shared>,
}

impl FaultFile {
    /// A sync that fails, injected or real, poisons the inode: later syncs fail and nothing more
    /// of it becomes durable, so the unsafe "retry fsync until it works" pattern cannot pass.
    fn sync(&self, op: OpKind, sync: impl FnOnce() -> Result<(), FsError>) -> Result<(), FsError> {
        self.shared.wait_unheld(&self.path);
        let _io = self.shared.io();
        {
            let mut state = self.shared.state();
            match state.before_on(op, &self.path) {
                Err(e @ FsError::Injected { .. }) => {
                    state.poisoned.insert(self.ino);
                    return Err(e);
                }
                Err(e) => return Err(e),
                Ok(_) if state.poisoned.contains(&self.ino) => return Err(FsError::SyncPoisoned),
                Ok(_) => {}
            }
        }
        let result = sync(); // slow: runs without the state lock
        let mut state = self.shared.state();
        match result {
            Err(e) => {
                state.poisoned.insert(self.ino);
                Err(e)
            }
            Ok(()) => {
                state.finish(())?;
                state.model.sync(self.ino);
                Ok(())
            }
        }
    }
}

impl FsFile for FaultFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.shared.wait_unheld(&self.path);
        let _io = self.shared.io();
        let fault = self.shared.state().before_on(OpKind::Append, &self.path)?;
        let at = self.inner.len();
        if let Some(Fault::Tear { keep }) = fault {
            let prefix = &buf[..keep.min(buf.len())];
            self.inner.append(prefix)?;
            let mut state = self.shared.state();
            state.model.write(self.ino, at, prefix);
            state.model.sync(self.ino);
            tracing::warn!(keep, "fault injected: torn append, power cut");
            state.crashed = true;
            return Err(FsError::Crashed);
        }
        self.inner.append(buf)?;
        let mut state = self.shared.state();
        state.model.write(self.ino, at, buf);
        state.finish(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        let _io = self.shared.io();
        self.shared.before(OpKind::ReadAt)?;
        self.inner.read_at(offset, buf)?;
        self.shared.state().finish(())
    }

    /// A hint: no fault, no crash, nothing in the model.
    fn will_need(&self, offset: u64, len: u64) {
        self.inner.will_need(offset, len);
    }

    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        let _io = self.shared.io();
        self.shared.before(OpKind::SetLen)?;
        self.inner.set_len(len)?;
        let mut state = self.shared.state();
        state.model.inodes[self.ino]
            .volatile
            .resize(len as usize, 0);
        state.finish(())
    }

    fn sync_data(&self) -> Result<(), FsError> {
        self.sync(OpKind::SyncData, || self.inner.sync_data())
    }

    fn sync_all(&self) -> Result<(), FsError> {
        self.sync(OpKind::SyncAll, || self.inner.sync_all())
    }
}

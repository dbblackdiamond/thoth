use super::{Fs, FsError, FsFile, OpKind};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

/// Wraps any [`Fs`] and injects faults by operation count or at named crash points, while
/// tracking what a power cut would leave on disk.
///
/// Operations are counted per [`OpKind`] from creation, 1-based. A fault fires once:
/// - [`FaultFs::fail_at`]: the op is not performed and returns [`FsError::Injected`].
/// - [`FaultFs::crash_at`]: the op is not performed and the power is cut.
/// - [`FaultFs::tear_append`]: the append writes a prefix, then the power is cut.
///
/// **Durability model.** File bytes become durable on `sync_data`/`sync_all` of that file.
/// A directory entry (create, rename, remove) becomes durable on `sync_dir` of its parent.
/// Files that existed before this `FaultFs` first touched them count as durable. After a power
/// cut every operation, on the fs and on files opened through it, returns [`FsError::Crashed`].
/// [`FaultFs::recover`] rewrites the touched paths on the underlying fs to their durable state
/// and hands it back. Unsynced bytes are dropped, or, with [`FaultFs::with_partial_writes`], a
/// seeded random prefix of unsynced appended bytes survives, as a device may have written it.
///
/// shortcut: directories count as durable as soon as `create_dir_all` returns; model their
/// entries like files if a protocol ever depends on syncing a new directory's parent.
pub struct FaultFs {
    inner: Arc<dyn Fs>,
    state: Arc<Mutex<State>>,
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
    armed: HashSet<String>,
    seen: Vec<String>,
    crashed: bool,
    recovered: bool,
    partial_seed: Option<u64>,
    model: Model,
}

impl State {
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
    }

    /// The bytes a power cut leaves for `ino`.
    fn durable_view(&self, ino: usize, rng: Option<&mut SplitMix64>) -> Vec<u8> {
        let Inode { volatile, durable } = &self.inodes[ino];
        match rng {
            // Only appends can be partially written in order; overwrites stay all-or-nothing.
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

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    // A panicking test thread must not hide the fault state from the others.
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn is_not_found(e: &FsError) -> bool {
    matches!(e, FsError::Io(io) if io.kind() == std::io::ErrorKind::NotFound)
}

impl FaultFs {
    pub fn new(inner: Arc<dyn Fs>) -> Self {
        Self {
            inner,
            state: Arc::default(),
        }
    }

    /// Like [`FaultFs::new`], but a power cut keeps a random prefix of each file's unsynced
    /// appended bytes, chosen deterministically from `seed`.
    pub fn with_partial_writes(inner: Arc<dyn Fs>, seed: u64) -> Self {
        let fs = Self::new(inner);
        lock(&fs.state).partial_seed = Some(seed);
        fs
    }

    /// The `nth` operation of kind `op` fails without being performed.
    pub fn fail_at(&self, op: OpKind, nth: u64) {
        lock(&self.state).faults.insert((op, nth), Fault::Fail);
    }

    /// The `nth` operation of kind `op` is not performed and the power is cut.
    pub fn crash_at(&self, op: OpKind, nth: u64) {
        lock(&self.state).faults.insert((op, nth), Fault::Crash);
    }

    /// The `nth` append writes only its first `keep` bytes, then the power is cut. The device is
    /// taken to have flushed that file in order: its bytes up to the tear survive, synced or not.
    pub fn tear_append(&self, nth: u64, keep: usize) {
        lock(&self.state)
            .faults
            .insert((OpKind::Append, nth), Fault::Tear { keep });
    }

    /// The next [`Fs::crash_point`] call with this name cuts the power.
    pub fn arm_crash_point(&self, name: &str) {
        lock(&self.state).armed.insert(name.to_owned());
    }

    /// Crash point names hit so far, in first-hit order: run once to enumerate a protocol's
    /// steps, then crash at each in turn.
    pub fn crash_points_seen(&self) -> Vec<String> {
        lock(&self.state).seen.clone()
    }

    pub fn op_count(&self, op: OpKind) -> u64 {
        lock(&self.state).counts.get(&op).copied().unwrap_or(0)
    }

    pub fn crashed(&self) -> bool {
        lock(&self.state).crashed
    }

    /// Cuts the power if it is still on, rewrites every touched path on the underlying fs to its
    /// durable state (once; later calls just return it), and returns the underlying fs.
    ///
    /// Panics if the underlying fs fails while being rewritten: there is no state to fall back to.
    pub fn recover(&self) -> Arc<dyn Fs> {
        let mut state = lock(&self.state);
        state.crashed = true;
        if !state.recovered {
            state.recovered = true;
            let mut rng = state.partial_seed.map(SplitMix64);
            let model = &state.model;
            let views: BTreeMap<usize, Vec<u8>> = model
                .durable
                .values()
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .map(|ino| (ino, model.durable_view(ino, rng.as_mut())))
                .collect();
            let paths: BTreeSet<&PathBuf> =
                model.volatile.keys().chain(model.durable.keys()).collect();
            for path in paths {
                match self.inner.remove(path) {
                    Err(e) if !is_not_found(&e) => {
                        panic!("recover: removing {}: {e}", path.display())
                    }
                    _ => {}
                }
                if let Some(ino) = model.durable.get(path) {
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

    fn wrap(&self, file: Box<dyn FsFile>, ino: usize) -> Box<dyn FsFile> {
        Box::new(FaultFile {
            inner: file,
            ino,
            state: Arc::clone(&self.state),
        })
    }
}

impl Fs for FaultFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let mut state = check(&self.state, OpKind::Create)?.0;
        self.import(&mut state.model, path)?;
        let file = self.inner.create(path)?;
        let ino = state.model.add(path, Vec::new(), false);
        Ok(self.wrap(file, ino))
    }

    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let mut state = check(&self.state, OpKind::Open)?.0;
        self.import(&mut state.model, path)?;
        let file = self.inner.open(path)?;
        let ino = *state
            .model
            .volatile
            .get(path)
            .expect("an openable path was imported");
        Ok(self.wrap(file, ino))
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        let mut state = check(&self.state, OpKind::Rename)?.0;
        self.import(&mut state.model, from)?;
        self.import(&mut state.model, to)?;
        self.inner.rename(from, to)?;
        let model = &mut state.model;
        if let Some(ino) = model.volatile.remove(from) {
            model.volatile.insert(to.to_owned(), ino);
        }
        Ok(())
    }

    fn remove(&self, path: &Path) -> Result<(), FsError> {
        let mut state = check(&self.state, OpKind::Remove)?.0;
        self.import(&mut state.model, path)?;
        self.inner.remove(path)?;
        state.model.volatile.remove(path);
        Ok(())
    }

    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        let _state = check(&self.state, OpKind::List)?.0;
        self.inner.list(dir)
    }

    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        let _state = check(&self.state, OpKind::CreateDirAll)?.0;
        self.inner.create_dir_all(path)
    }

    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        let mut state = check(&self.state, OpKind::SyncDir)?.0;
        self.inner.sync_dir(dir)?;
        state.model.sync_dir(dir);
        Ok(())
    }

    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        let mut state = lock(&self.state);
        if !state.seen.iter().any(|s| s == name) {
            state.seen.push(name.to_owned());
        }
        if state.crashed || state.armed.remove(name) {
            tracing::warn!(name, "fault injected: power cut at crash point");
            state.crashed = true;
            return Err(FsError::Crashed);
        }
        Ok(())
    }
}

struct FaultFile {
    inner: Box<dyn FsFile>,
    ino: usize,
    state: Arc<Mutex<State>>,
}

/// Counts the op; the returned guard is held across the real I/O and the model update.
fn check(
    state: &Mutex<State>,
    op: OpKind,
) -> Result<(MutexGuard<'_, State>, Option<Fault>), FsError> {
    let mut state = lock(state);
    let fault = state.before(op)?;
    Ok((state, fault))
}

impl FsFile for FaultFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        let (mut state, fault) = check(&self.state, OpKind::Append)?;
        let at = self.inner.len();
        if let Some(Fault::Tear { keep }) = fault {
            let prefix = &buf[..keep.min(buf.len())];
            self.inner.append(prefix)?;
            state.model.write(self.ino, at, prefix);
            state.model.sync(self.ino);
            tracing::warn!(keep, "fault injected: torn append, power cut");
            state.crashed = true;
            return Err(FsError::Crashed);
        }
        self.inner.append(buf)?;
        state.model.write(self.ino, at, buf);
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        let _state = check(&self.state, OpKind::ReadAt)?.0;
        self.inner.read_at(offset, buf)
    }

    fn write_at(&mut self, offset: u64, buf: &[u8]) -> Result<(), FsError> {
        let (mut state, _) = check(&self.state, OpKind::WriteAt)?;
        self.inner.write_at(offset, buf)?;
        state.model.write(self.ino, offset, buf);
        Ok(())
    }

    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        let (mut state, _) = check(&self.state, OpKind::SetLen)?;
        self.inner.set_len(len)?;
        state.model.inodes[self.ino]
            .volatile
            .resize(len as usize, 0);
        Ok(())
    }

    fn sync_data(&self) -> Result<(), FsError> {
        let (mut state, _) = check(&self.state, OpKind::SyncData)?;
        self.inner.sync_data()?;
        state.model.sync(self.ino);
        Ok(())
    }

    fn sync_all(&self) -> Result<(), FsError> {
        let (mut state, _) = check(&self.state, OpKind::SyncAll)?;
        self.inner.sync_all()?;
        state.model.sync(self.ino);
        Ok(())
    }
}

use super::{Fs, FsError, FsFile, OpKind};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

/// Wraps any [`Fs`] and injects faults by operation count or at named crash points.
///
/// Operations are counted per [`OpKind`] from creation, 1-based. A fault fires once:
/// - [`FaultFs::fail_at`]: the op is not performed and returns [`FsError::Injected`].
/// - [`FaultFs::crash_at`]: the op is not performed and the power is cut.
/// - [`FaultFs::tear_append`]: the append writes a prefix, then the power is cut.
///
/// After a power cut every operation, on the fs and on files opened through it, returns
/// [`FsError::Crashed`]; [`FaultFs::recover`] hands back the underlying fs as it is on disk.
///
/// shortcut: a power cut keeps everything already written, synced or not; model page-cache
/// loss of unsynced data when a test needs to catch a missing fsync.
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

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    // A panicking test thread must not hide the fault state from the others.
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl FaultFs {
    pub fn new(inner: Arc<dyn Fs>) -> Self {
        Self {
            inner,
            state: Arc::default(),
        }
    }

    /// The `nth` operation of kind `op` fails without being performed.
    pub fn fail_at(&self, op: OpKind, nth: u64) {
        lock(&self.state).faults.insert((op, nth), Fault::Fail);
    }

    /// The `nth` operation of kind `op` is not performed and the power is cut.
    pub fn crash_at(&self, op: OpKind, nth: u64) {
        lock(&self.state).faults.insert((op, nth), Fault::Crash);
    }

    /// The `nth` append writes only its first `keep` bytes, then the power is cut.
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

    /// The underlying fs, holding whatever reached it before the crash.
    pub fn recover(&self) -> Arc<dyn Fs> {
        Arc::clone(&self.inner)
    }

    fn check(&self, op: OpKind) -> Result<(), FsError> {
        lock(&self.state).before(op).map(drop)
    }

    fn wrap(&self, file: Box<dyn FsFile>) -> Box<dyn FsFile> {
        Box::new(FaultFile {
            inner: file,
            state: Arc::clone(&self.state),
        })
    }
}

impl Fs for FaultFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.check(OpKind::Create)?;
        Ok(self.wrap(self.inner.create(path)?))
    }

    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.check(OpKind::Open)?;
        Ok(self.wrap(self.inner.open(path)?))
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.check(OpKind::Rename)?;
        self.inner.rename(from, to)
    }

    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.check(OpKind::Remove)?;
        self.inner.remove(path)
    }

    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.check(OpKind::List)?;
        self.inner.list(dir)
    }

    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.check(OpKind::CreateDirAll)?;
        self.inner.create_dir_all(path)
    }

    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.check(OpKind::SyncDir)?;
        self.inner.sync_dir(dir)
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
    state: Arc<Mutex<State>>,
}

impl FaultFile {
    fn check(&self, op: OpKind) -> Result<Option<Fault>, FsError> {
        lock(&self.state).before(op)
    }
}

impl FsFile for FaultFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        if let Some(Fault::Tear { keep }) = self.check(OpKind::Append)? {
            self.inner.append(&buf[..keep.min(buf.len())])?;
            lock(&self.state).crashed = true;
            return Err(FsError::Crashed);
        }
        self.inner.append(buf)
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.check(OpKind::ReadAt)?;
        self.inner.read_at(offset, buf)
    }

    fn write_at(&mut self, offset: u64, buf: &[u8]) -> Result<(), FsError> {
        self.check(OpKind::WriteAt)?;
        self.inner.write_at(offset, buf)
    }

    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.check(OpKind::SetLen)?;
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), FsError> {
        self.check(OpKind::SyncData)?;
        self.inner.sync_data()
    }

    fn sync_all(&self) -> Result<(), FsError> {
        self.check(OpKind::SyncAll)?;
        self.inner.sync_all()
    }
}

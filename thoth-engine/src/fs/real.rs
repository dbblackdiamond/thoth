use super::{Fs, FsError, FsFile};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, PoisonError};

/// The real filesystem. Positioned reads and writes. A returned sync means the drive was told to
/// flush its cache: `fdatasync`/`fsync` on Linux; on macOS `fsync`, then an `F_FULLFSYNC` that
/// may be another file's on the same device (see [`full_sync`]).
#[derive(Debug, Clone, Copy, Default)]
pub struct RealFs;

struct RealFile {
    file: File,
    len: u64,
    /// Set by a failed sync. Linux may report a writeback error once and then succeed on retry
    /// with the dirty pages already dropped, so a retried sync is never trusted.
    sync_failed: AtomicBool,
}

impl RealFile {
    fn new(file: File) -> Result<Self, FsError> {
        let len = file.metadata()?.len();
        Ok(Self {
            file,
            len,
            sync_failed: AtomicBool::new(false),
        })
    }

    /// After a failed write the file may hold a partial write; re-read the true length.
    fn resync_len<T>(&mut self, result: std::io::Result<T>) -> Result<T, FsError> {
        if result.is_err() {
            if let Ok(m) = self.file.metadata() {
                self.len = m.len();
            }
        }
        Ok(result?)
    }
}

impl RealFile {
    fn sync(&self, op: impl FnOnce(&File) -> std::io::Result<()>) -> Result<(), FsError> {
        // Relaxed: the flag orders nothing else; it only has to be seen by later syncs, which a
        // caller sequences after the failed one.
        if self.sync_failed.load(Ordering::Relaxed) {
            return Err(FsError::SyncPoisoned);
        }
        op(&self.file).inspect_err(|_| self.sync_failed.store(true, Ordering::Relaxed))?;
        Ok(())
    }
}

impl Fs for RealFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        Ok(Box::new(RealFile::new(file)?))
    }

    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let file = OpenOptions::new().read(true).open(path)?;
        Ok(Box::new(RealFile::new(file)?))
    }

    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        Ok(Box::new(RealFile::new(file)?))
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        Ok(std::fs::rename(from, to)?)
    }

    fn remove(&self, path: &Path) -> Result<(), FsError> {
        Ok(std::fs::remove_file(path)?)
    }

    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        let mut names = std::fs::read_dir(dir)?
            .map(|entry| {
                entry?.file_name().into_string().map_err(|name| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("non-UTF-8 file name {name:?}"),
                    )
                })
            })
            .collect::<std::io::Result<Vec<_>>>()?;
        names.sort();
        Ok(names)
    }

    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        Ok(std::fs::create_dir_all(path)?)
    }

    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        let dir = File::open(dir)?;
        #[cfg(target_os = "macos")]
        full_sync(&dir)?;
        #[cfg(not(target_os = "macos"))]
        dir.sync_all()?;
        Ok(())
    }
}

impl FsFile for RealFile {
    fn len(&self) -> u64 {
        self.len
    }

    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        let result = self.file.write_all_at(buf, self.len);
        self.resync_len(result)?;
        self.len += buf.len() as u64;
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        Ok(self.file.read_exact_at(buf, offset)?)
    }

    /// `posix_fadvise(WILLNEED)`: the kernel queues the reads and returns. Elsewhere a no-op.
    #[cfg(target_os = "linux")]
    fn will_need(&self, offset: u64, len: u64) {
        use std::os::fd::AsRawFd;
        let (Ok(offset), Ok(len)) = (libc::off_t::try_from(offset), libc::off_t::try_from(len))
        else {
            return;
        };
        // SAFETY: a syscall on a descriptor this file owns; it touches none of our memory. A
        // failure only loses the hint.
        unsafe {
            libc::posix_fadvise(
                self.file.as_raw_fd(),
                offset,
                len,
                libc::POSIX_FADV_WILLNEED,
            )
        };
    }

    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        let result = self.file.set_len(len);
        self.resync_len(result)?;
        self.len = len;
        Ok(())
    }

    fn sync_data(&self) -> Result<(), FsError> {
        #[cfg(target_os = "macos")]
        return self.sync(full_sync);
        #[cfg(not(target_os = "macos"))]
        self.sync(|f| f.sync_data())
    }

    fn sync_all(&self) -> Result<(), FsError> {
        #[cfg(target_os = "macos")]
        return self.sync(full_sync);
        #[cfg(not(target_os = "macos"))]
        self.sync(|f| f.sync_all())
    }
}

/// Makes `file` durable with one drive-cache flush shared by every file of its device synced
/// at the time (thoth-ng-1cb). An `F_FULLFSYNC` costs ~4 ms, and concurrent ones queue on the
/// one drive (~16 ms each at 8), while a plain `fsync` costs ~0.05 ms.
///
/// Durability: `fsync(2)` moves the file's modified data and attributes to the drive, whose
/// cache may still lose them. `fcntl(2)` documents that `F_FULLFSYNC` "drains the entire queue
/// of the device and acts as a barrier, data that had been fsync'd on the same device before is
/// guaranteed to be persisted when this call returns". So once this file's `fsync` has
/// returned, any `F_FULLFSYNC` on the same device (same `st_dev`) that starts afterwards and
/// succeeds makes it durable, whichever file it is issued on. [`DeviceFlush::cover`] returns
/// only after one has.
#[cfg(target_os = "macos")]
fn full_sync(file: &File) -> std::io::Result<()> {
    use std::collections::BTreeMap;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    use std::sync::Arc;
    static DEVICES: Mutex<BTreeMap<u64, Arc<DeviceFlush>>> = Mutex::new(BTreeMap::new());
    // Retried on EINTR, as std's own syncs are.
    let check = |call: &dyn Fn() -> libc::c_int| loop {
        if call() != -1 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    };
    let fd = file.as_raw_fd();
    // SAFETY: a syscall on a descriptor `file` owns; it touches none of our memory.
    check(&|| unsafe { libc::fsync(fd) })?;
    let device = Arc::clone(
        (DEVICES.lock().unwrap_or_else(PoisonError::into_inner))
            .entry(file.metadata()?.dev())
            .or_default(),
    );
    // SAFETY: as above.
    device.cover(|| check(&|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) }))
}

/// Combines the drive-cache flushes of one device. One round runs at a time; a caller that
/// arrives while one runs waits for the next, which then covers every caller that queued for it.
#[derive(Default)]
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
struct DeviceFlush {
    rounds: Mutex<Rounds>,
    finished: Condvar,
}

#[derive(Default)]
struct Rounds {
    /// Rounds started so far; round `n` is the `n`th.
    started: u64,
    running: bool,
    /// The last round whose flush succeeded. Rounds run one at a time, so it only grows.
    last_ok: u64,
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
impl DeviceFlush {
    /// Returns once a run of `flush` that started after this call has succeeded: another
    /// caller's, or this caller's own when it leads a round, whose error it then returns. A
    /// round already running never covers the caller, since it may have started before the
    /// caller's `fsync` returned. A failed round fails only its leader (the error may be its
    /// file's): the callers it would have covered lead or join a later round.
    fn cover(&self, flush: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<()> {
        let mut rounds = self.rounds.lock().unwrap_or_else(PoisonError::into_inner);
        let first = rounds.started + 1;
        loop {
            if rounds.last_ok >= first {
                return Ok(());
            }
            if !rounds.running {
                rounds.running = true;
                rounds.started += 1;
                let round = rounds.started;
                drop(rounds);
                let result = flush();
                let mut rounds = self.rounds.lock().unwrap_or_else(PoisonError::into_inner);
                rounds.running = false;
                if result.is_ok() {
                    rounds.last_ok = round;
                }
                self.finished.notify_all();
                return result;
            }
            rounds = (self.finished.wait(rounds)).unwrap_or_else(PoisonError::into_inner);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::DeviceFlush;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use std::sync::Mutex;

    /// No ack before the covering sync: every call `cover` returns Ok to saw a successful flush
    /// start after the call and end before its return. A failing leader gets its own error and
    /// nobody else does, and concurrent callers share rounds.
    #[test]
    fn a_device_flush_returns_only_after_a_successful_round_that_started_after_the_call() {
        let (device, clock) = (DeviceFlush::default(), AtomicU64::new(0));
        // (start, end, ok) per round; (thread, called, returned, ok) per call.
        let (rounds, calls) = (Mutex::new(Vec::new()), Mutex::new(Vec::new()));
        std::thread::scope(|s| {
            for thread in 0..8u64 {
                let (device, clock, rounds, calls) = (&device, &clock, &rounds, &calls);
                s.spawn(move || {
                    for _ in 0..50 {
                        let called = clock.fetch_add(1, SeqCst);
                        let result = device.cover(|| {
                            let start = clock.fetch_add(1, SeqCst);
                            std::thread::sleep(std::time::Duration::from_micros(300));
                            // Thread 0's flushes fail, as on an I/O error of its own file.
                            let ok = thread != 0;
                            let end = clock.fetch_add(1, SeqCst);
                            rounds.lock().unwrap().push((start, end, ok));
                            ok.then_some(()).ok_or_else(|| std::io::Error::other("eio"))
                        });
                        let returned = clock.fetch_add(1, SeqCst);
                        calls
                            .lock()
                            .unwrap()
                            .push((thread, called, returned, result.is_ok()));
                    }
                });
            }
        });
        let (rounds, calls) = (rounds.into_inner().unwrap(), calls.into_inner().unwrap());
        for &(thread, called, returned, ok) in &calls {
            assert!(ok || thread == 0, "only a failing leader sees an error");
            if ok {
                assert!(
                    rounds
                        .iter()
                        .any(|&(s, e, r)| r && s > called && e < returned),
                    "a call returned Ok without a successful round inside it"
                );
            }
        }
        assert!(
            rounds.len() < calls.len(),
            "concurrent callers share rounds"
        );
    }

    #[test]
    fn a_failed_round_covers_nobody_and_the_next_caller_leads_its_own() {
        let device = DeviceFlush::default();
        let eio = || Err(std::io::Error::other("eio"));
        assert!(device.cover(eio).is_err());
        let mut led = false;
        assert!(device
            .cover(|| {
                led = true;
                Ok(())
            })
            .is_ok());
        assert!(
            led,
            "the failed round must not count as covering the next caller"
        );
    }
}

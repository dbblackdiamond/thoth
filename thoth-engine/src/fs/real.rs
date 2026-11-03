use super::{Fs, FsError, FsFile};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

/// The real filesystem. Positioned reads and writes; Rust's `sync_data`/`sync_all` issue
/// `F_FULLFSYNC` on macOS, so a returned sync means the drive was told to flush its cache.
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
        Ok(File::open(dir)?.sync_all()?)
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
        self.sync(|f| f.sync_data())
    }

    fn sync_all(&self) -> Result<(), FsError> {
        self.sync(|f| f.sync_all())
    }
}

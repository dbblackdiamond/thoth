//! The filesystem seam. Engine code reaches the disk only through [`Fs`], so [`FaultFs`] can
//! fail, tear or crash any operation in tests, and [`CountingFs`] counts its reads.
use std::path::Path;

pub(crate) mod counting;
mod fault;
mod real;

pub use counting::{for_search, kind_of, CountingFs, KINDS, READS, READ_BYTES, WRITTEN_BYTES};
pub use fault::FaultFs;
pub use real::RealFs;

#[derive(Debug, thiserror::Error)]
pub enum FsError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A [`FaultFs`] failed this operation on purpose; the filesystem keeps working.
    #[error("injected failure of {op:?} #{nth}")]
    Injected { op: OpKind, nth: u64 },
    /// A [`FaultFs`] simulated a power cut; every later operation is refused.
    #[error("simulated crash")]
    Crashed,
    /// An earlier sync of this file failed. Its unsynced data may already be gone, so no later
    /// sync can vouch for it: recover from durable state instead of retrying.
    #[error("an earlier sync of this file failed")]
    SyncPoisoned,
}

/// Every filesystem operation, as counted and targeted by [`FaultFs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpKind {
    Create,
    Open,
    OpenAppend,
    Append,
    ReadAt,
    SetLen,
    SyncData,
    SyncAll,
    Rename,
    Remove,
    List,
    CreateDirAll,
    SyncDir,
}

impl OpKind {
    pub const ALL: [OpKind; 13] = [
        OpKind::Create,
        OpKind::Open,
        OpKind::OpenAppend,
        OpKind::Append,
        OpKind::ReadAt,
        OpKind::SetLen,
        OpKind::SyncData,
        OpKind::SyncAll,
        OpKind::Rename,
        OpKind::Remove,
        OpKind::List,
        OpKind::CreateDirAll,
        OpKind::SyncDir,
    ];
}

pub trait Fs: Send + Sync {
    /// Creates a new file for reading and writing; fails if it already exists.
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError>;
    /// Opens an existing file read-only: sealed and published files are never written again.
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError>;
    /// Opens an existing file for reading and appending, e.g. the active log after a restart.
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError>;
    /// Atomically renames, replacing `to` if it exists. Durable only after [`Fs::sync_dir`].
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError>;
    fn remove(&self, path: &Path) -> Result<(), FsError>;
    /// File names in `dir`, sorted.
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError>;
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError>;
    /// Makes creations, renames and removals in `dir` durable.
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError>;
    /// A named step of a publication protocol. A [`FaultFs`] can be armed to crash here;
    /// every other filesystem passes.
    fn crash_point(&self, _name: &str) -> Result<(), FsError> {
        Ok(())
    }
}

pub trait FsFile: Send + Sync {
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Writes all of `buf` at the current end of the file.
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError>;
    /// Fills all of `buf` from `offset`; reading past the end is `UnexpectedEof`.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError>;
    /// Hints that `len` bytes from `offset` will be read soon, so the OS can start reading them
    /// in the background. Only a hint: it never fails, and a filesystem may ignore it. A
    /// wrapping filesystem passes it on.
    fn will_need(&self, _offset: u64, _len: u64) {}
    fn set_len(&mut self, len: u64) -> Result<(), FsError>;
    /// Flushes data to stable storage (`fdatasync` on Linux; on macOS `fsync`, then an
    /// `F_FULLFSYNC` on the same device, shared with concurrent syncs).
    /// After one failure every later sync of the file returns [`FsError::SyncPoisoned`].
    fn sync_data(&self) -> Result<(), FsError>;
    /// Flushes data and metadata to stable storage (`fsync` on Linux; on macOS as `sync_data`).
    /// Poisoned by a failure exactly like [`FsFile::sync_data`].
    fn sync_all(&self) -> Result<(), FsError>;
}

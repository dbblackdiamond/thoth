//! The filesystem seam. Engine code reaches the disk only through [`Fs`], so [`FaultFs`] can
//! fail, tear or crash any operation in tests.
use std::path::Path;

mod fault;
mod real;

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
}

/// Every filesystem operation, as counted and targeted by [`FaultFs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpKind {
    Create,
    Open,
    Append,
    ReadAt,
    WriteAt,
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
        OpKind::Append,
        OpKind::ReadAt,
        OpKind::WriteAt,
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
    /// Opens an existing file for reading and writing.
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError>;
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
    fn write_at(&mut self, offset: u64, buf: &[u8]) -> Result<(), FsError>;
    fn set_len(&mut self, len: u64) -> Result<(), FsError>;
    /// Flushes data to stable storage (`F_FULLFSYNC` on macOS, `fdatasync` on Linux).
    fn sync_data(&self) -> Result<(), FsError>;
    /// Flushes data and metadata to stable storage (`F_FULLFSYNC` on macOS, `fsync` on Linux).
    fn sync_all(&self) -> Result<(), FsError>;
}

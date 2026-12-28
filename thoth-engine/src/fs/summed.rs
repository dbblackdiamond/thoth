//! The length and CRC32C of a file written once, front to back, known as it is written: what a
//! Manifest records of it ([`crate::manifest::Manifest::sums`]), so no file is read back only to
//! be summed.
use super::{FsError, FsFile};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A file's length and the CRC32C of its bytes.
pub type FileSum = (u64, u32);

/// What a [`summed`] file sums to so far.
#[derive(Clone, Default)]
pub(crate) struct Sum(Arc<Mutex<FileSum>>);

impl Sum {
    fn lock(&self) -> MutexGuard<'_, FileSum> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&self) -> FileSum {
        *self.lock()
    }
}

/// `inner`, just created and empty, summed into `sum`, new, as it is appended to.
pub(crate) fn summed(inner: Box<dyn FsFile>, sum: Sum) -> Box<dyn FsFile> {
    Box::new(Summed { inner, sum })
}

struct Summed {
    inner: Box<dyn FsFile>,
    sum: Sum,
}

impl FsFile for Summed {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.inner.append(buf)?;
        let mut sum = self.sum.lock();
        *sum = (sum.0 + buf.len() as u64, crc32c::crc32c_append(sum.1, buf));
        Ok(())
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.inner.read_at(offset, buf)
    }
    fn will_need(&self, offset: u64, len: u64) {
        self.inner.will_need(offset, len)
    }
    /// Refused: what it would cut is in the sum already.
    fn set_len(&mut self, _len: u64) -> Result<(), FsError> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.inner.sync_all()
    }
}

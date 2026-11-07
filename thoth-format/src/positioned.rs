//! Positioned row reads of a verified Projection file. Verification decodes the whole file
//! once, with the whole-file decoder's checks, and keeps a CRC32C of every `granule` bytes of
//! its body. A row read then fetches only the granules holding the row and checks each, so it
//! returns exactly what was verified or refuses: a file changed since is never read as valid.
use crate::{FileHeader, FormatError};

/// Why a positioned row read failed: the reader's own error, or the bytes it returned.
#[derive(Debug, Clone, PartialEq)]
pub enum RowError<E> {
    Read(E),
    Format(FormatError),
}

impl<E> From<FormatError> for RowError<E> {
    fn from(e: FormatError) -> Self {
        RowError::Format(e)
    }
}

/// A positioned reader: fills the buffer with the file's bytes at the offset.
pub(crate) trait ReadAt<E>: FnMut(u64, &mut [u8]) -> Result<(), E> {}
impl<E, F: FnMut(u64, &mut [u8]) -> Result<(), E>> ReadAt<E> for F {}

pub(crate) struct Granules {
    size: usize,
    /// Body length.
    len: usize,
    crcs: Vec<u32>,
}

impl Granules {
    pub fn new(body: &[u8], size: usize) -> Result<Self, FormatError> {
        if size == 0 {
            return Err(FormatError::Malformed("zero-byte read granule"));
        }
        Ok(Self {
            size,
            len: body.len(),
            crcs: body.chunks(size).map(crc32c::crc32c).collect(),
        })
    }

    pub fn heap_bytes(&self) -> usize {
        4 * self.crcs.capacity()
    }

    /// Body bytes `start..end`, read as whole granules and checked against verification.
    pub fn read<E>(
        &self,
        start: usize,
        end: usize,
        read: &mut impl ReadAt<E>,
    ) -> Result<Vec<u8>, RowError<E>> {
        if start > end || end > self.len {
            return Err(FormatError::Malformed("row slice outside the verified body").into());
        }
        if start == end {
            return Ok(Vec::new());
        }
        let first = start / self.size;
        let from = first * self.size;
        let to = end
            .div_ceil(self.size)
            .saturating_mul(self.size)
            .min(self.len);
        let mut buf = vec![0u8; to - from];
        read((FileHeader::LEN + from) as u64, &mut buf).map_err(RowError::Read)?;
        for (i, g) in buf.chunks(self.size).enumerate() {
            if crc32c::crc32c(g) != self.crcs[first + i] {
                return Err(
                    FormatError::Malformed("Projection changed since it was verified").into(),
                );
            }
        }
        buf.truncate(end - from);
        buf.drain(..start - from);
        Ok(buf)
    }

    /// `n` little-endian u32s starting at body offset `at`.
    pub fn read_u32s<E>(
        &self,
        at: usize,
        n: usize,
        read: &mut impl ReadAt<E>,
    ) -> Result<Vec<u32>, RowError<E>> {
        let b = self.read(at, at + 4 * n, read)?;
        Ok(b.as_chunks::<4>()
            .0
            .iter()
            .map(|c| u32::from_le_bytes(*c))
            .collect())
    }
}

/// The row of `offset` in a sorted list of offsets.
pub(crate) fn rank(
    offsets: &[u32],
    first_put_seq: u64,
    put_seq: u64,
) -> Option<(u32, Result<usize, usize>)> {
    let offset = u32::try_from(put_seq.checked_sub(first_put_seq)?).ok()?;
    Some((offset, offsets.binary_search(&offset)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slice_past_the_body_or_reversed_is_refused_without_reading() {
        let body: Vec<u8> = (0..100).collect();
        let g = Granules::new(&body, 16).unwrap();
        let mut never = |_: u64, _: &mut [u8]| -> Result<(), ()> { panic!("read") };
        for (start, end) in [(90, 101), (101, 101), (50, 40), (usize::MAX, usize::MAX)] {
            assert!(
                matches!(g.read(start, end, &mut never), Err(RowError::Format(_))),
                "{start}..{end}"
            );
        }
        // In range: whole granules are read, the slice returned. The last granule is short.
        let mut read = |off: u64, buf: &mut [u8]| -> Result<(), ()> {
            let at = off as usize - FileHeader::LEN;
            buf.copy_from_slice(&body[at..at + buf.len()]);
            Ok(())
        };
        assert_eq!(g.read(30, 99, &mut read).unwrap(), body[30..99]);
        assert_eq!(g.read(0, 100, &mut read).unwrap(), body);
        assert!(g.read(7, 7, &mut never).unwrap().is_empty());
    }
}

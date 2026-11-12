//! Positioned row reads of a Projection file. The file stores a CRC32C of every `granule`
//! bytes of its columns, in a meta under its own CRC: a reader loads the meta alone, then a
//! row read fetches only the granules holding the row and checks each, so it returns the
//! file's bytes or refuses.
use crate::codec::check_crc;
use crate::FormatError;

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
    /// File offset of the first granule.
    at: u64,
    size: usize,
    /// Bytes the granules cover.
    len: usize,
    /// One per granule; the last granule may be short.
    crcs: Vec<u32>,
}

impl Granules {
    /// `crcs` holds `len.div_ceil(size)` CRCs, and `size` is not zero.
    pub fn new(at: u64, size: usize, len: usize, crcs: Vec<u32>) -> Self {
        debug_assert!(size > 0 && crcs.len() == len.div_ceil(size));
        Self {
            at,
            size,
            len,
            crcs,
        }
    }

    /// Checks every granule of `bytes`, the whole covered range.
    pub fn check_all(&self, bytes: &[u8]) -> Result<(), FormatError> {
        debug_assert_eq!(bytes.len(), self.len);
        bytes
            .chunks(self.size)
            .zip(&self.crcs)
            .try_for_each(|(g, &crc)| check_crc(g, crc))
    }

    pub fn heap_bytes(&self) -> usize {
        4 * self.crcs.capacity()
    }

    /// Covered bytes `start..end`, read as whole granules, each checked against its CRC.
    pub fn read<E>(
        &self,
        start: usize,
        end: usize,
        read: &mut impl ReadAt<E>,
    ) -> Result<Vec<u8>, RowError<E>> {
        if start > end || end > self.len {
            return Err(FormatError::Malformed("row slice outside the file's columns").into());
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
        read(self.at + from as u64, &mut buf).map_err(RowError::Read)?;
        for (g, &crc) in buf.chunks(self.size).zip(&self.crcs[first..]) {
            check_crc(g, crc)?;
        }
        buf.truncate(end - from);
        buf.drain(..start - from);
        Ok(buf)
    }

    /// `n` little-endian u32s starting at covered offset `at`.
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
        let g = Granules::new(64, 16, 100, body.chunks(16).map(crc32c::crc32c).collect());
        let mut never = |_: u64, _: &mut [u8]| -> Result<(), ()> { panic!("read") };
        for (start, end) in [(90, 101), (101, 101), (50, 40), (usize::MAX, usize::MAX)] {
            assert!(
                matches!(g.read(start, end, &mut never), Err(RowError::Format(_))),
                "{start}..{end}"
            );
        }
        // In range: whole granules are read, the slice returned. The last granule is short.
        let mut read = |off: u64, buf: &mut [u8]| -> Result<(), ()> {
            let at = off as usize - 64;
            buf.copy_from_slice(&body[at..at + buf.len()]);
            Ok(())
        };
        assert_eq!(g.read(30, 99, &mut read).unwrap(), body[30..99]);
        assert_eq!(g.read(0, 100, &mut read).unwrap(), body);
        assert!(g.read(7, 7, &mut never).unwrap().is_empty());
        assert!(g.check_all(&body).is_ok());
        let mut bad = body.clone();
        bad[99] ^= 1;
        assert!(matches!(g.check_all(&bad), Err(FormatError::BadCrc { .. })));
    }
}

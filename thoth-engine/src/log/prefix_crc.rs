//! Range CRC32Cs from sparse prefix checkpoints, so the search for a valid frame checks a
//! candidate's body CRC without hashing its body (ds2.19).

use crate::fs::{FsError, FsFile};

/// Spacing of the checkpoints. Each holds 4 bytes, so a 64 MiB range needs 1 MiB of them, and a
/// range CRC hashes at most one block of this size at each end.
const CHECKPOINT_BYTES: u64 = 256;
/// Bytes read at a time while laying checkpoints.
const LAY_READ_BYTES: usize = 16 * CHECKPOINT_BYTES as usize;

/// CRC32Cs of ranges of `[base, end)` of a file. Checkpoints are laid lazily, only as far as a
/// range asked for, so each byte is read and hashed once to lay them.
#[derive(Default)]
pub(crate) struct PrefixCrcs {
    base: u64,
    /// `checkpoints[j]` is the CRC of `[base, base + j * CHECKPOINT_BYTES)`.
    checkpoints: Vec<u32>,
    lay_buf: Vec<u8>,
    /// One per range end: the frame search asks for ranges at increasing starts, so each end
    /// mostly advances inside the block it read last.
    cursors: [Cursor; 2],
    /// Bytes hashed so far, so tests can bound the work.
    #[cfg(test)]
    pub hashed: u64,
}

#[derive(Default)]
struct Cursor {
    /// File offset of `block[0]`, if `block` holds that checkpoint block.
    block_at: Option<u64>,
    block: Vec<u8>,
    /// The CRC of `[base, at)`, with `at` inside `block`.
    at: u64,
    crc: u32,
}

impl PrefixCrcs {
    pub fn new(base: u64) -> Self {
        Self {
            base,
            checkpoints: vec![0],
            ..Self::default()
        }
    }

    /// Bytes the checkpoints hold.
    #[cfg(test)]
    pub fn checkpoint_bytes(&self) -> usize {
        self.checkpoints.capacity() * 4
    }

    /// The CRC32C of `[start, start + len)`, which must lie inside `[base, end)`.
    pub fn range_crc(
        &mut self,
        file: &dyn FsFile,
        end: u64,
        start: u64,
        len: u32,
    ) -> Result<u32, FsError> {
        let head = self.prefix(file, end, 0, start)?;
        let tail = self.prefix(file, end, 1, start + len as u64)?;
        Ok(tail ^ shift(head, len))
    }

    /// The CRC of `[base, at)`: a checkpoint, advanced by cursor `which` over the rest.
    fn prefix(
        &mut self,
        file: &dyn FsFile,
        end: u64,
        which: usize,
        at: u64,
    ) -> Result<u32, FsError> {
        let j = ((at - self.base) / CHECKPOINT_BYTES) as usize;
        let block_at = self.base + j as u64 * CHECKPOINT_BYTES;
        self.lay(file, end, j)?;
        let c = &mut self.cursors[which];
        if c.block_at != Some(block_at) {
            c.block_at = None;
            c.block
                .resize(CHECKPOINT_BYTES.min(end - block_at) as usize, 0);
            file.read_at(block_at, &mut c.block)?;
            c.block_at = Some(block_at);
            (c.at, c.crc) = (block_at, self.checkpoints[j]);
        } else if c.at > at {
            (c.at, c.crc) = (block_at, self.checkpoints[j]);
        }
        let bytes = &c.block[(c.at - block_at) as usize..(at - block_at) as usize];
        c.crc = crc32c::crc32c_append(c.crc, bytes);
        c.at = at;
        #[cfg(test)]
        {
            self.hashed += bytes.len() as u64;
        }
        Ok(c.crc)
    }

    /// Lays checkpoints up to index `j`, whose offset must not pass `end`.
    fn lay(&mut self, file: &dyn FsFile, end: u64, j: usize) -> Result<(), FsError> {
        while self.checkpoints.len() <= j {
            let from = self.base + (self.checkpoints.len() - 1) as u64 * CHECKPOINT_BYTES;
            // Whole blocks only: a checkpoint at `j` means at least one whole block fits.
            let blocks = (LAY_READ_BYTES as u64).min(end - from) / CHECKPOINT_BYTES;
            self.lay_buf.resize((blocks * CHECKPOINT_BYTES) as usize, 0);
            file.read_at(from, &mut self.lay_buf)?;
            for block in self.lay_buf.chunks_exact(CHECKPOINT_BYTES as usize) {
                let crc = crc32c::crc32c_append(*self.checkpoints.last().unwrap(), block);
                self.checkpoints.push(crc);
            }
            #[cfg(test)]
            {
                self.hashed += self.lay_buf.len() as u64;
            }
        }
        Ok(())
    }
}

/// Advances the CRC of some bytes `a` over `len` more bytes: XORed with `crc32c(b)`, it gives
/// `crc32c(a ++ b)` for any `b` of `len` bytes, as `crc32c::crc32c_combine` does. That combine
/// costs about 30 GF(2) matrix squarings; this costs 4 table multiplications.
pub(crate) fn shift(crc: u32, len: u32) -> u32 {
    let [b0, b1, b2, b3] = len.to_le_bytes();
    let zeros = mul(
        mul(ZEROS[0][b0 as usize], ZEROS[1][b1 as usize]),
        mul(ZEROS[2][b2 as usize], ZEROS[3][b3 as usize]),
    );
    mul(zeros, crc)
}

/// CRC32C's polynomial, bit-reflected as the CRC register holds it.
const POLY: u32 = 0x82F6_3B78;
/// `x^0` in the reflected representation: the highest bit is the lowest power.
const ONE: u32 = 1 << 31;

/// `a * b mod POLY` over GF(2), both reflected (zlib's `multmodp`).
const fn mul(a: u32, mut b: u32) -> u32 {
    let (mut product, mut bit) = (0, ONE);
    while bit != 0 {
        if a & bit != 0 {
            product ^= b;
        }
        b = if b & 1 != 0 { (b >> 1) ^ POLY } else { b >> 1 };
        bit >>= 1;
    }
    product
}

/// `ZEROS[i][d]` advances a CRC over `d * 256^i` zero bytes: `x^(8 * d * 256^i) mod POLY`.
static ZEROS: [[u32; 256]; 4] = {
    let mut table = [[0; 256]; 4];
    let mut one_digit = ONE >> 8; // x^8: one zero byte
    let mut i = 0;
    while i < 4 {
        table[i][0] = ONE;
        let mut d = 1;
        while d < 256 {
            table[i][d] = mul(table[i][d - 1], one_digit);
            d += 1;
        }
        one_digit = mul(table[i][255], one_digit);
        i += 1;
    }
    table
};

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn a_shifted_prefix_crc_combines_with_the_suffix_crc(
            a in proptest::collection::vec(any::<u8>(), 0..300),
            b in proptest::collection::vec(any::<u8>(), 0..300),
        ) {
            let whole = [a.clone(), b.clone()].concat();
            prop_assert_eq!(
                shift(crc32c::crc32c(&a), b.len() as u32) ^ crc32c::crc32c(&b),
                crc32c::crc32c(&whole)
            );
        }

        #[test]
        fn shift_agrees_with_crc32c_combine_at_every_length(crc in any::<u32>(), len in any::<u32>()) {
            prop_assert_eq!(shift(crc, len), crc32c::crc32c_combine(crc, 0, len as usize));
        }
    }
}

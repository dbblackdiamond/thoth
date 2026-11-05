//! Pack layout: `FileHeader | (BlockHeader | compressed bytes)* | SealFooter`, plus the
//! sparse block directory written beside it as a `.dir` file.
use crate::codec::{check_crc, check_magic, Reader};
use crate::{limits, FileHeader, FileKind, FormatError};

/// Fixed 24-byte header in front of each block's compressed, record-framed bytes.
///
/// Layout: `compressed_len u32 | uncompressed_len u32 | first_put_seq u64 | dict_id u32 |
/// crc32c u32`, CRC over header bytes `0..20` followed by the compressed bytes, so a block whose
/// header and body were torn apart never verifies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHeader {
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub first_put_seq: u64,
    pub dict_id: u32,
    pub crc32c: u32,
}

impl BlockHeader {
    pub const LEN: usize = 24;

    /// Builds the header for `compressed`. A writer stores a block raw (codec 0) whenever
    /// compression does not shrink it, so `compressed_len <= uncompressed_len <= MAX_BLOCK_BYTES`.
    pub fn new(
        first_put_seq: u64,
        dict_id: u32,
        uncompressed_len: u32,
        compressed: &[u8],
    ) -> Result<Self, FormatError> {
        let compressed_len =
            u32::try_from(compressed.len()).map_err(|_| FormatError::BlockTooLarge {
                len: compressed.len(),
            })?;
        let mut header = Self {
            compressed_len,
            uncompressed_len,
            first_put_seq,
            dict_id,
            crc32c: 0,
        };
        header.check_lengths()?;
        header.crc32c = header.crc_of(compressed);
        Ok(header)
    }

    fn check_lengths(&self) -> Result<(), FormatError> {
        if self.uncompressed_len as usize > limits::MAX_BLOCK_BYTES {
            return Err(FormatError::BlockTooLarge {
                len: self.uncompressed_len as usize,
            });
        }
        if self.compressed_len > self.uncompressed_len {
            return Err(FormatError::Malformed(
                "compressed block larger than its raw bytes",
            ));
        }
        Ok(())
    }

    fn crc_of(&self, compressed: &[u8]) -> u32 {
        let head = self.encode();
        crc32c::crc32c_append(crc32c::crc32c(&head[..Self::LEN - 4]), compressed)
    }

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0..4].copy_from_slice(&self.compressed_len.to_le_bytes());
        out[4..8].copy_from_slice(&self.uncompressed_len.to_le_bytes());
        out[8..16].copy_from_slice(&self.first_put_seq.to_le_bytes());
        out[16..20].copy_from_slice(&self.dict_id.to_le_bytes());
        out[20..24].copy_from_slice(&self.crc32c.to_le_bytes());
        out
    }

    /// Parses the header at the start of `buf` and bounds both lengths, so a corrupt length can
    /// never drive an oversized read. The CRC is checked separately by [`Self::verify`].
    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(buf);
        let header = Self {
            compressed_len: r.u32()?,
            uncompressed_len: r.u32()?,
            first_put_seq: r.u64()?,
            dict_id: r.u32()?,
            crc32c: r.u32()?,
        };
        header.check_lengths()?;
        Ok(header)
    }

    /// Checks `compressed` (exactly `compressed_len` bytes) against the stored CRC.
    pub fn verify(&self, compressed: &[u8]) -> Result<(), FormatError> {
        let needed = self.compressed_len as usize;
        if compressed.len() < needed {
            return Err(FormatError::Truncated {
                needed,
                available: compressed.len(),
            });
        }
        if compressed.len() > needed {
            return Err(FormatError::TrailingBytes(compressed.len() - needed));
        }
        let computed = self.crc_of(compressed);
        if computed == self.crc32c {
            Ok(())
        } else {
            Err(FormatError::BadCrc {
                stored: self.crc32c,
                computed,
            })
        }
    }
}

/// Header codec id of an unblocked Pack, `FileHeader | frame* | SealFooter`: the active log's
/// frames as the writer appended them, with no block headers, sealed in place. Its blocks are
/// runs of whole frames that exist only as `.dir` entries, and every frame carries its own CRCs.
pub const FRAMES_LAYOUT: u8 = 3;

/// `put_seq` sentinel meaning "no Put": Seq 0 is never assigned. A Pack with no Put has
/// `min_put_seq == max_put_seq == NO_PUT_SEQ`; a block with no Put has `first_put_seq ==
/// NO_PUT_SEQ` and is not listed in the block directory.
pub const NO_PUT_SEQ: u64 = 0;

/// The last 56 bytes of a sealed Pack.
///
/// Layout: `record_count u64 | last_seq u64 | min_put_seq u64 | max_put_seq u64 |
/// max_committed_at_ms u64 | block_count u32 | footer_len u32 | crc32c u32 | magic "PDSE"`, CRC
/// over bytes `0..48`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealFooter {
    pub record_count: u64,
    /// Seq of the last mutation in the Pack, of any record type.
    pub last_seq: u64,
    /// Smallest and largest `put_seq` of the Pack's Puts: its range in the manifest.
    pub min_put_seq: u64,
    pub max_put_seq: u64,
    /// Latest `committed_at_ms` of the Pack's BatchCommits (a max, not the last one: clocks
    /// step back), so an Operation directory rebuild skips Packs past retention unread.
    pub max_committed_at_ms: u64,
    pub block_count: u32,
}

impl SealFooter {
    pub const LEN: usize = 56;
    pub const MAGIC: [u8; 4] = *b"PDSE";

    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = Vec::with_capacity(Self::LEN);
        out.extend_from_slice(&self.record_count.to_le_bytes());
        out.extend_from_slice(&self.last_seq.to_le_bytes());
        out.extend_from_slice(&self.min_put_seq.to_le_bytes());
        out.extend_from_slice(&self.max_put_seq.to_le_bytes());
        out.extend_from_slice(&self.max_committed_at_ms.to_le_bytes());
        out.extend_from_slice(&self.block_count.to_le_bytes());
        out.extend_from_slice(&(Self::LEN as u32).to_le_bytes());
        out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
        out.extend_from_slice(&Self::MAGIC);
        out.try_into().unwrap()
    }

    /// Decodes the footer from the last [`Self::LEN`] bytes of `file_tail`.
    pub fn decode(file_tail: &[u8]) -> Result<Self, FormatError> {
        if file_tail.len() < Self::LEN {
            return Err(FormatError::Truncated {
                needed: Self::LEN,
                available: file_tail.len(),
            });
        }
        let bytes = &file_tail[file_tail.len() - Self::LEN..];
        let mut r = Reader::new(bytes);
        let footer = Self {
            record_count: r.u64()?,
            last_seq: r.u64()?,
            min_put_seq: r.u64()?,
            max_put_seq: r.u64()?,
            max_committed_at_ms: r.u64()?,
            block_count: r.u32()?,
        };
        let footer_len = r.u32()?;
        let stored = r.u32()?;
        check_magic(r.array()?, Self::MAGIC)?;
        check_crc(&bytes[..Self::LEN - 8], stored)?;
        if footer_len as usize != Self::LEN {
            return Err(FormatError::BadHeaderLen(footer_len));
        }
        if (footer.min_put_seq == NO_PUT_SEQ) != (footer.max_put_seq == NO_PUT_SEQ) {
            return Err(FormatError::Malformed(
                "only one end of the put_seq range is the no-Put sentinel",
            ));
        }
        if footer.min_put_seq > footer.max_put_seq || footer.max_put_seq > footer.last_seq {
            return Err(FormatError::Malformed(
                "seal footer needs min_put_seq <= max_put_seq <= last_seq",
            ));
        }
        Ok(footer)
    }

    pub fn has_puts(&self) -> bool {
        self.max_put_seq != NO_PUT_SEQ
    }
}

/// One block of a Pack: the first `put_seq` it holds and the file offset of its header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirEntry {
    pub first_put_seq: u64,
    pub offset: u64,
}

impl DirEntry {
    pub const LEN: usize = 16;
}

/// Sparse block directory of one Pack, keyed by `first_put_seq`.
///
/// Layout: `FileHeader (kind BlockDirectory) | entry_count u32 | (first_put_seq u64 | offset u64)* |
/// crc32c u32`, CRC over the entry count and entries. Entries are strictly increasing in
/// `first_put_seq`, none of them [`NO_PUT_SEQ`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockDirectory {
    pub header: FileHeader,
    pub entries: Vec<DirEntry>,
}

impl BlockDirectory {
    pub fn encode(&self) -> Vec<u8> {
        debug_assert!(
            entries_are_ordered(&self.entries),
            "block directory entries out of order"
        );
        let mut out = self.header.encode(FileKind::BlockDirectory).to_vec();
        let body_start = out.len();
        out.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for e in &self.entries {
            out.extend_from_slice(&e.first_put_seq.to_le_bytes());
            out.extend_from_slice(&e.offset.to_le_bytes());
        }
        let crc = crc32c::crc32c(&out[body_start..]);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let header = FileHeader::decode(buf, FileKind::BlockDirectory)?;
        let mut r = Reader::new(&buf[FileHeader::LEN..]);
        let count = r.u32()? as usize;
        // Bound the allocation by the bytes actually present before trusting `count`.
        let body = r.bytes(count.saturating_mul(DirEntry::LEN))?;
        let stored = r.u32()?;
        r.finish()?;
        check_crc(
            &buf[FileHeader::LEN..FileHeader::LEN + 4 + body.len()],
            stored,
        )?;
        let mut r = Reader::new(body);
        let entries = (0..count)
            .map(|_| {
                Ok(DirEntry {
                    first_put_seq: r.u64()?,
                    offset: r.u64()?,
                })
            })
            .collect::<Result<Vec<_>, FormatError>>()?;
        if !entries_are_ordered(&entries) {
            return Err(FormatError::Malformed(
                "block directory not strictly increasing from seq 1",
            ));
        }
        Ok(Self { header, entries })
    }

    /// The block that would hold `put_seq`: the last one starting at or before it. Whether the
    /// seq is inside the Pack at all is the manifest's range check, not the directory's.
    pub fn locate(&self, put_seq: u64) -> Option<&DirEntry> {
        let idx = self.entries.partition_point(|e| e.first_put_seq <= put_seq);
        idx.checked_sub(1).map(|i| &self.entries[i])
    }
}

fn entries_are_ordered(entries: &[DirEntry]) -> bool {
    entries
        .first()
        .is_none_or(|e| e.first_put_seq != NO_PUT_SEQ)
        && entries
            .windows(2)
            .all(|w| w[0].first_put_seq < w[1].first_put_seq)
}

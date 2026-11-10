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
    /// compression does not shrink it, so `compressed_len <= uncompressed_len <= MAX_BLOCK_BYTES`,
    /// and always over `BLOCK_TARGET_MAX_BYTES` (F11).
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

    /// The header of a raw block holding exactly the frame whose first
    /// [`FRAME_HEADER_BYTES`](limits::FRAME_HEADER_BYTES) bytes are `frame_head`. The CRC comes
    /// from the frame's stored body CRC, so a writer appends the header before streaming the
    /// body, and must check the body against that CRC as it copies it.
    pub fn for_frame(first_put_seq: u64, frame_head: &[u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(frame_head);
        let len_bytes = r.array::<4>()?;
        let len_crc = r.u32()?;
        let body_crc = r.u32()?;
        let computed = crc32c::crc32c(&len_bytes);
        if computed != len_crc {
            return Err(FormatError::BadCrc {
                stored: len_crc,
                computed,
            });
        }
        let body_len = u32::from_le_bytes(len_bytes) as usize;
        let len = body_len
            .checked_add(limits::FRAME_HEADER_BYTES)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or(FormatError::BlockTooLarge { len: body_len })?;
        let mut header = Self {
            compressed_len: len,
            uncompressed_len: len,
            first_put_seq,
            dict_id: 0,
            crc32c: 0,
        };
        header.check_lengths()?;
        let start = crc32c::crc32c_append(
            crc32c::crc32c(&header.encode()[..Self::LEN - 4]),
            &frame_head[..limits::FRAME_HEADER_BYTES],
        );
        header.crc32c = crc32c::crc32c_combine(start, body_crc, body_len);
        Ok(header)
    }

    /// Whether the block is over the largest block target, so it is raw, holds exactly one
    /// frame, and is read in pieces rather than whole (F11).
    pub fn is_oversized(&self) -> bool {
        self.uncompressed_len as usize > limits::BLOCK_TARGET_MAX_BYTES
    }

    /// For an oversized block read in pieces: checks that the frame whose first bytes are
    /// `frame_head` fills it exactly and that its header is the one that frame implies, CRC
    /// included. The frame's body is left to whoever streams it, against its stored body CRC.
    pub fn check_frame_head(&self, frame_head: &[u8]) -> Result<(), FormatError> {
        let implied = Self::for_frame(self.first_put_seq, frame_head)?;
        if implied.uncompressed_len != self.uncompressed_len {
            return Err(FormatError::Malformed(
                "an oversized block's frame does not fill it",
            ));
        }
        if implied != *self {
            return Err(FormatError::BadCrc {
                stored: self.crc32c,
                computed: implied.crc32c,
            });
        }
        Ok(())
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
        if self.is_oversized() && self.compressed_len != self.uncompressed_len {
            return Err(FormatError::Malformed(
                "a block over the block target max must be stored raw",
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

/// One block of a Pack: the first `put_seq` it holds, the file offset of its header, and where
/// its frame table ends among the `.dir`'s tables, with that table's CRC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirEntry {
    pub first_put_seq: u64,
    pub offset: u64,
    /// Slots in this block's table and every earlier one's: the table is slots
    /// `[previous entry's frames_end, frames_end)`. A block with no table (a blocked Pack's)
    /// adds none.
    pub frames_end: u32,
    /// CRC32C of the table's bytes: 0 for an empty table.
    pub frames_crc: u32,
}

impl DirEntry {
    pub const LEN: usize = 24;
}

/// One Put frame of an unblocked block: its `put_seq` less the block's `first_put_seq`, and its
/// offset and length (header included) within the block (F12).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSlot {
    pub seq_delta: u32,
    pub offset: u32,
    pub len: u32,
}

impl FrameSlot {
    pub const LEN: usize = 12;

    /// One block's table, `(seq_delta u32 | offset u32 | len u32)*`.
    pub fn encode_table(slots: &[FrameSlot]) -> Vec<u8> {
        let mut out = Vec::with_capacity(slots.len() * Self::LEN);
        for s in slots {
            out.extend_from_slice(&s.seq_delta.to_le_bytes());
            out.extend_from_slice(&s.offset.to_le_bytes());
            out.extend_from_slice(&s.len.to_le_bytes());
        }
        out
    }

    /// One block's table, checked against `crc` (its entry's `frames_crc`).
    pub fn decode_table(bytes: &[u8], crc: u32) -> Result<Vec<FrameSlot>, FormatError> {
        if !bytes.len().is_multiple_of(Self::LEN) {
            return Err(FormatError::Malformed("a frame table of partial slots"));
        }
        check_crc(bytes, crc)?;
        let mut r = Reader::new(bytes);
        (0..bytes.len() / Self::LEN)
            .map(|_| {
                Ok(FrameSlot {
                    seq_delta: r.u32()?,
                    offset: r.u32()?,
                    len: r.u32()?,
                })
            })
            .collect()
    }
}

/// Sparse block directory of one Pack, keyed by `first_put_seq`, and each unblocked block's
/// frame table.
///
/// Layout: `FileHeader (kind BlockDirectory) | frame_slot* | (first_put_seq u64 | offset u64 |
/// frames_end u32 | frames_crc u32)* | entry_count u32 | crc32c u32`, CRC over the entries and
/// the count. The tables come first so a seal appends each as its block closes, and the index
/// last, found from the file's end. Entries are strictly increasing in `first_put_seq`, none of
/// them [`NO_PUT_SEQ`], and `frames_end` never decreases.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockDirectory {
    pub header: FileHeader,
    pub entries: Vec<DirEntry>,
}

impl BlockDirectory {
    /// `entry_count u32 | crc32c u32`, the file's last bytes.
    pub const TRAILER_LEN: usize = 8;

    /// The whole file: the header, `frames` (every block's table in entry order, as the
    /// entries' `frames_end` and `frames_crc` describe them), then the index.
    pub fn encode(&self, frames: &[FrameSlot]) -> Vec<u8> {
        debug_assert_eq!(
            self.entries.last().map_or(0, |e| e.frames_end) as usize,
            frames.len()
        );
        let mut out = self.header.encode(FileKind::BlockDirectory).to_vec();
        out.extend_from_slice(&FrameSlot::encode_table(frames));
        out.extend_from_slice(&Self::encode_index(&self.entries));
        out
    }

    /// What follows the frame tables: the entries, their count and the CRC over both.
    pub fn encode_index(entries: &[DirEntry]) -> Vec<u8> {
        debug_assert!(
            entries_are_ordered(entries),
            "block directory entries out of order"
        );
        let mut out = Vec::with_capacity(entries.len() * DirEntry::LEN + Self::TRAILER_LEN);
        for e in entries {
            out.extend_from_slice(&e.first_put_seq.to_le_bytes());
            out.extend_from_slice(&e.offset.to_le_bytes());
            out.extend_from_slice(&e.frames_end.to_le_bytes());
            out.extend_from_slice(&e.frames_crc.to_le_bytes());
        }
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// Bytes of the index of a `.dir` of `file_len` bytes whose last [`Self::TRAILER_LEN`]
    /// bytes are `trailer`, bounded by the file, so a corrupt count never drives a large read.
    pub fn index_len(trailer: &[u8], file_len: u64) -> Result<usize, FormatError> {
        let count = u64::from(Reader::new(trailer).u32()?);
        let needed = count * DirEntry::LEN as u64 + Self::TRAILER_LEN as u64;
        let available = file_len.saturating_sub(FileHeader::LEN as u64);
        if needed > available {
            return Err(FormatError::Truncated {
                needed: needed as usize,
                available: available as usize,
            });
        }
        Ok(needed as usize)
    }

    /// Decodes a `.dir` of `file_len` bytes from its first bytes (`header`) and its index (its
    /// last [`Self::index_len`] bytes), checking that its tables fill the bytes between. The
    /// tables are checked one at a time, as read ([`FrameSlot::decode_table`]).
    pub fn decode_index(header: &[u8], index: &[u8], file_len: u64) -> Result<Self, FormatError> {
        let header = FileHeader::decode(header, FileKind::BlockDirectory)?;
        let n = index.len().saturating_sub(Self::TRAILER_LEN);
        let mut r = Reader::new(&index[n..]);
        let count = r.u32()? as usize;
        let stored = r.u32()?;
        if count.checked_mul(DirEntry::LEN) != Some(n) {
            return Err(FormatError::Malformed(
                "block directory count disagrees with its index",
            ));
        }
        check_crc(&index[..n + 4], stored)?;
        let mut r = Reader::new(&index[..n]);
        let entries = (0..count)
            .map(|_| {
                Ok(DirEntry {
                    first_put_seq: r.u64()?,
                    offset: r.u64()?,
                    frames_end: r.u32()?,
                    frames_crc: r.u32()?,
                })
            })
            .collect::<Result<Vec<_>, FormatError>>()?;
        if !entries_are_ordered(&entries) {
            return Err(FormatError::Malformed(
                "block directory not strictly increasing from seq 1",
            ));
        }
        let frames = u64::from(entries.last().map_or(0, |e| e.frames_end));
        let expected = (FileHeader::LEN + index.len()) as u64 + frames * FrameSlot::LEN as u64;
        if expected != file_len {
            return Err(FormatError::Malformed(
                "block directory's frame tables disagree with its length",
            ));
        }
        Ok(Self { header, entries })
    }

    /// Decodes a whole `.dir`, checking every frame table too.
    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let len = buf.len() as u64;
        let trailer = &buf[buf.len().saturating_sub(Self::TRAILER_LEN)..];
        let n = Self::index_len(trailer, len)?;
        let dir = Self::decode_index(buf, &buf[buf.len() - n..], len)?;
        for (i, e) in dir.entries.iter().enumerate() {
            let (at, n) = dir.frames_at(i);
            FrameSlot::decode_table(&buf[at as usize..at as usize + n], e.frames_crc)?;
        }
        Ok(dir)
    }

    /// Where entry `i`'s frame table lies in the file: its offset and length.
    pub fn frames_at(&self, i: usize) -> (u64, usize) {
        let start = i.checked_sub(1).map_or(0, |p| self.entries[p].frames_end);
        let len = (self.entries[i].frames_end - start) as usize * FrameSlot::LEN;
        let at = FileHeader::LEN as u64 + u64::from(start) * FrameSlot::LEN as u64;
        (at, len)
    }

    /// The block that would hold `put_seq`: the last one starting at or before it. Whether the
    /// seq is inside the Pack at all is the manifest's range check, not the directory's.
    pub fn locate(&self, put_seq: u64) -> Option<&DirEntry> {
        self.position(put_seq).map(|i| &self.entries[i])
    }

    /// The index of the entry [`Self::locate`] returns.
    pub fn position(&self, put_seq: u64) -> Option<usize> {
        let idx = self.entries.partition_point(|e| e.first_put_seq <= put_seq);
        idx.checked_sub(1)
    }
}

fn entries_are_ordered(entries: &[DirEntry]) -> bool {
    entries
        .first()
        .is_none_or(|e| e.first_put_seq != NO_PUT_SEQ)
        && entries
            .windows(2)
            .all(|w| w[0].first_put_seq < w[1].first_put_seq && w[0].frames_end <= w[1].frames_end)
}

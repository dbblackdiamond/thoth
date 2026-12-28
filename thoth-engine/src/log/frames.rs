//! Streaming frame reader over an [`FsFile`], so neither recovery nor sealing loads a whole log.
use super::prefix_crc::PrefixCrcs;
use crate::fs::{FsError, FsFile};
use thoth_format::limits::{FRAME_HEADER_BYTES, FRAME_HEAD_BYTES, MAX_FRAME_BYTES};
use thoth_format::{frame_body_crc, peek_frame_head, FormatError, LogRecord, RecordKind};

pub(crate) struct Frame {
    pub offset: u64,
    pub len: u64,
    pub seq: u64,
    pub kind: RecordKind,
    /// The decoded record; `None` for a frame the reader streamed ([`FrameReader::streaming`]).
    pub record: Option<LogRecord>,
    /// The frame's stored body CRC, which the batch checksum is built from.
    pub body_crc: u32,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ReadError {
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error("invalid frame at offset {offset}: {error}")]
    Invalid { offset: u64, error: FormatError },
}

pub(crate) struct FrameReader<'a> {
    file: &'a dyn FsFile,
    end: u64,
    /// File offset of `buf[0]`.
    buf_at: u64,
    buf: Vec<u8>,
    /// File offset of the next frame.
    pos: u64,
    chunk: usize,
    /// Frames longer than this are checked in pieces and returned undecoded.
    stream_over: usize,
    /// Most bytes the buffer has allocated at once.
    peak: usize,
    /// The CRC32C of the bytes read so far ([`Self::crc`]).
    crc: u32,
    /// Range CRCs over the bytes `next_valid_frame` searches, from its first candidate whose
    /// claim fits, so a search that meets none lays no checkpoints.
    pub(super) prefix: Option<PrefixCrcs>,
    /// Bytes `fill` has moved to the front of the buffer, so tests can bound the copying.
    #[cfg(test)]
    moved: u64,
}

impl<'a> FrameReader<'a> {
    /// Reads frames in `[start, end)`, fetching at least `chunk` bytes per read.
    pub fn new(file: &'a dyn FsFile, start: u64, end: u64, chunk: usize) -> Self {
        Self::streaming(file, start, end, chunk, usize::MAX)
    }

    /// Like [`FrameReader::new`], but a frame longer than `over` bytes is never buffered whole:
    /// its body CRC is checked `chunk` bytes at a time and it comes back with `record: None`.
    /// Its content is not decoded, so a streamed frame whose CRCs pass is taken as written, and
    /// only a mutation streams (a Batch marker that long is `Malformed`).
    pub fn streaming(
        file: &'a dyn FsFile,
        start: u64,
        end: u64,
        chunk: usize,
        over: usize,
    ) -> Self {
        Self {
            file,
            end,
            buf_at: start,
            buf: Vec::new(),
            pos: start,
            chunk,
            stream_over: over,
            peak: 0,
            crc: 0,
            prefix: None,
            #[cfg(test)]
            moved: 0,
        }
    }

    /// Bytes allocated for the read buffer.
    pub fn buffered_bytes(&self) -> usize {
        self.buf.capacity()
    }

    /// Most bytes the read buffer has allocated at once.
    pub fn peak_bytes(&self) -> usize {
        self.peak
    }

    /// The CRC32C of the reader's whole range, once [`Self::next_frame`] returned `None` at its
    /// end: it reads each byte once, in order.
    pub fn crc(&self) -> u32 {
        self.crc
    }

    pub fn next_frame(&mut self) -> Result<Option<Frame>, ReadError> {
        loop {
            if self.pos >= self.end {
                return Ok(None);
            }
            let start = (self.pos - self.buf_at) as usize;
            match LogRecord::decode(&self.buf[start..]) {
                Ok((record, len)) => {
                    let body_crc = frame_body_crc(&self.buf[start..start + len]);
                    let frame = Frame {
                        offset: self.pos,
                        len: len as u64,
                        seq: record.seq,
                        kind: record.body.kind(),
                        record: Some(record),
                        body_crc,
                    };
                    self.pos += len as u64;
                    return Ok(Some(frame));
                }
                // decode checks the length CRC and bound before asking for the body (F5), so
                // `needed` is trustworthy here.
                Err(FormatError::Truncated { needed, .. }) if needed > self.stream_over => {
                    return self.streamed(needed).map(Some)
                }
                Err(FormatError::Truncated { needed, .. }) if self.fill(needed)? => {}
                Err(error) => {
                    return Err(ReadError::Invalid {
                        offset: self.pos,
                        error,
                    })
                }
            }
        }
    }

    /// After [`next_frame`](Self::next_frame) returned `Invalid`, tries every later offset for a
    /// valid frame and returns the first one's offset (F5: corruption if `Some`, a torn tail if
    /// `None`). Streams like `next_frame`: the buffer holds at most `max(chunk, one frame)`, so
    /// classifying a long tail never loads it. Results equal `scan_frames` on the whole range.
    ///
    /// A candidate is found once its header and body CRC pass, and is never decoded: content
    /// that fails after both CRCs is a writer bug, never a torn write (F5), and decoding would
    /// cost each crafted candidate its body (ds2.31). Its body CRC comes from prefix CRCs, so
    /// forged headers whose claims fit cost no hashing of their bodies (ds2.19). The checkpoints
    /// hold 4 bytes per 256 bytes of the searched range.
    pub fn next_valid_frame(&mut self) -> Result<Option<u64>, FsError> {
        self.prefix = None;
        loop {
            self.pos += 1;
            if self.pos >= self.end {
                return Ok(None);
            }
            // A refused streamed frame leaves the buffer empty at its offset.
            if self.pos > self.buf_at + self.buf.len() as u64 {
                self.buf.clear();
                self.buf_at = self.pos;
            }
            if self.crcs_pass()? {
                return Ok(Some(self.pos));
            }
        }
    }

    /// Whether the frame at `pos` passes decode's checks up to its body CRC, in decode's order
    /// (F5): length CRC, length bound, whole frame present, body CRC.
    fn crcs_pass(&mut self) -> Result<bool, FsError> {
        let header: [u8; FRAME_HEADER_BYTES] = loop {
            let start = (self.pos - self.buf_at) as usize;
            if let Some(header) = self.buf.get(start..start + FRAME_HEADER_BYTES) {
                break header.try_into().unwrap();
            }
            if !self.fill(FRAME_HEADER_BYTES)? {
                return Ok(false);
            }
        };
        let word = |i: usize| u32::from_le_bytes(header[i..i + 4].try_into().unwrap());
        let (len, len_crc, stored) = (word(0), word(4), word(8));
        let body = self.pos + FRAME_HEADER_BYTES as u64;
        if crc32c::crc32c(&header[..4]) != len_crc
            || len as usize > MAX_FRAME_BYTES
            || body + len as u64 > self.end
        {
            return Ok(false);
        }
        let prefix = self.prefix.get_or_insert_with(|| PrefixCrcs::new(body));
        Ok(prefix.range_crc(self.file, self.end, body, len)? == stored)
    }

    /// Checks the `len`-byte frame at `pos` without holding it: its body CRC `chunk` bytes at a
    /// time, then its head. Fails as `decode` would: `Truncated` if the range cuts it, `BadCrc`,
    /// then `Malformed`. On failure `pos` stays at the frame, as for `next_frame`.
    fn streamed(&mut self, len: usize) -> Result<Frame, ReadError> {
        let offset = self.pos;
        let invalid = |error| ReadError::Invalid { offset, error };
        let available = self.end - offset;
        if len as u64 > available {
            return Err(invalid(FormatError::Truncated {
                needed: len,
                available: available as usize,
            }));
        }
        let end = offset + len as u64;
        self.fill(FRAME_HEAD_BYTES)?;
        let start = (offset - self.buf_at) as usize;
        let buffered = &self.buf[start..(start + len).min(self.buf.len())];
        let head = buffered[..buffered.len().min(FRAME_HEAD_BYTES)].to_vec();
        let mut crc = crc32c::crc32c(&buffered[FRAME_HEADER_BYTES..]);
        let mut at = offset + buffered.len() as u64;
        // The buffer becomes the piece buffer, then is left empty at `pos` whatever happens.
        self.buf.clear();
        self.buf_at = offset;
        let piece = self.chunk.max(1).min((end - at) as usize);
        self.buf.resize(piece, 0);
        self.peak = self.peak.max(self.buf.capacity());
        while at < end {
            let n = piece.min((end - at) as usize);
            if let Err(e) = self.file.read_at(at, &mut self.buf[..n]) {
                self.buf.clear();
                return Err(e.into());
            }
            crc = crc32c::crc32c_append(crc, &self.buf[..n]);
            self.crc = crc32c::crc32c_append(self.crc, &self.buf[..n]);
            at += n as u64;
        }
        self.buf.clear();
        let stored = frame_body_crc(&head);
        if crc != stored {
            return Err(invalid(FormatError::BadCrc {
                stored,
                computed: crc,
            }));
        }
        let head = peek_frame_head(&head)
            .ok_or_else(|| invalid(FormatError::Malformed("frame body shorter than its fields")))?;
        if matches!(head.kind, RecordKind::BatchStart | RecordKind::BatchCommit) {
            return Err(invalid(FormatError::Malformed(
                "a Batch marker longer than a streamed frame",
            )));
        }
        self.pos = end;
        self.buf_at = end;
        Ok(Frame {
            offset,
            len: len as u64,
            seq: head.seq,
            kind: head.kind,
            record: None,
            body_crc: stored,
        })
    }

    /// Buffers at least `needed` bytes from `pos`, if the range holds them. Returns whether any
    /// bytes were added.
    fn fill(&mut self, needed: usize) -> Result<bool, FsError> {
        let have = self.buf_at + self.buf.len() as u64 - self.pos;
        let available = self.end - self.pos;
        let want = (needed.max(self.chunk) as u64).min(available);
        // Before the drain: a frame refused at the end of the range must not cost a copy.
        if want <= have {
            return Ok(false);
        }
        let start = (self.pos - self.buf_at) as usize;
        #[cfg(test)]
        {
            self.moved += have;
        }
        self.buf.drain(..start);
        self.buf_at = self.pos;
        // Hold what this frame needs, exactly: no doubling for a large frame, and no keeping a
        // large frame's allocation for the small frames after it.
        if self.buf.capacity() > 2 * want as usize {
            self.buf.shrink_to(want as usize);
        }
        self.buf.reserve_exact(want as usize - self.buf.len());
        self.peak = self.peak.max(self.buf.capacity());
        self.buf.resize(want as usize, 0);
        self.file
            .read_at(self.pos + have, &mut self.buf[have as usize..])
            .inspect_err(|_| self.buf.truncate(have as usize))?;
        self.crc = crc32c::crc32c_append(self.crc, &self.buf[have as usize..]);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use thoth_format::{scan_frames, FrameScan, PayloadEncoding, Put, RecordBody, Tail};

    /// Like [`stream`], with frames over `over` bytes checked in pieces and never decoded.
    fn stream_over(bytes: &[u8], chunk: usize, over: usize) -> FrameScan {
        let file = MemFile(bytes.to_vec());
        let mut reader = FrameReader::streaming(&file, 0, file.len(), chunk, over);
        scan_with(&mut reader, bytes.len())
    }

    struct MemFile(Vec<u8>);

    impl FsFile for MemFile {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }
        fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
            self.0.extend_from_slice(buf);
            Ok(())
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
            buf.copy_from_slice(&self.0[offset as usize..offset as usize + buf.len()]);
            Ok(())
        }
        fn set_len(&mut self, len: u64) -> Result<(), FsError> {
            self.0.resize(len as usize, 0);
            Ok(())
        }
        fn sync_data(&self) -> Result<(), FsError> {
            Ok(())
        }
        fn sync_all(&self) -> Result<(), FsError> {
            Ok(())
        }
    }

    fn frame(seq: u64, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        LogRecord {
            seq,
            body: RecordBody::Put(Put {
                pk: b"pk".to_vec(),
                vectors: vec![],
                payload_encoding: PayloadEncoding::Cbor,
                payload: payload.to_vec(),
            }),
        }
        .encode(&mut out)
        .unwrap();
        out
    }

    /// Scans `bytes` with the streaming reader, classifying its end as `scan_frames` does.
    fn stream(bytes: &[u8], chunk: usize) -> FrameScan {
        stream_counting(bytes, chunk).0
    }

    /// Like [`stream`], also returning the bytes the reader moved inside its buffer.
    fn stream_counting(bytes: &[u8], chunk: usize) -> (FrameScan, u64) {
        let file = MemFile(bytes.to_vec());
        let mut reader = FrameReader::new(&file, 0, file.len(), chunk);
        let scan = scan_with(&mut reader, bytes.len());
        (scan, reader.moved)
    }

    fn scan_with(reader: &mut FrameReader, len: usize) -> FrameScan {
        loop {
            match reader.next_frame() {
                Ok(Some(_)) => {}
                Ok(None) => {
                    return FrameScan {
                        valid_len: len,
                        tail: Tail::Clean,
                    }
                }
                Err(ReadError::Fs(e)) => panic!("{e}"),
                Err(ReadError::Invalid { offset, error }) => {
                    let tail = match reader.next_valid_frame().unwrap() {
                        Some(next) => Tail::Corrupt {
                            next_valid: next as usize,
                            error,
                        },
                        None => Tail::Torn,
                    };
                    return FrameScan {
                        valid_len: offset as usize,
                        tail,
                    };
                }
            }
        }
    }

    #[test]
    fn a_valid_frame_after_corruption_is_found_at_every_offset_against_every_chunk() {
        let good = frame(1, b"first");
        let mut bad = frame(2, b"damaged");
        bad[20] ^= 1;
        let later = frame(3, b"later valid frame");
        for chunk in [
            1,
            2,
            3,
            7,
            12,
            13,
            later.len() - 1,
            later.len(),
            later.len() + 1,
        ] {
            // Every gap length puts the later frame at every offset relative to the reader's
            // refills: straddling one, or starting on its last byte.
            for gap in 0..3 * chunk + later.len() {
                let mut bytes = [good.clone(), bad.clone()].concat();
                bytes.resize(bytes.len() + gap, 0xA5);
                let at = bytes.len();
                bytes.extend_from_slice(&later);
                let scan = stream(&bytes, chunk);
                assert_eq!(scan.valid_len, good.len(), "chunk {chunk} gap {gap}");
                assert!(
                    matches!(scan.tail, Tail::Corrupt { next_valid, .. } if next_valid == at),
                    "chunk {chunk} gap {gap}: {:?}",
                    scan.tail
                );
                // Cut by one byte, the later frame is no longer valid: a torn tail.
                bytes.pop();
                assert_eq!(
                    stream(&bytes, chunk).tail,
                    Tail::Torn,
                    "chunk {chunk} gap {gap}"
                );
            }
        }
    }

    #[test]
    fn a_frame_over_the_streaming_size_is_checked_in_pieces_and_never_buffered_whole() {
        let small = frame(1, b"small");
        let big = frame(2, &vec![0x33; 1 << 20]);
        let after = frame(3, b"after");
        let bytes = [small.clone(), big.clone(), after.clone()].concat();
        let file = MemFile(bytes.clone());
        let (chunk, over) = (4096, 64 * 1024);
        let mut reader = FrameReader::streaming(&file, 0, file.len(), chunk, over);
        let first = reader.next_frame().unwrap().unwrap();
        assert!(first.record.is_some(), "a small frame is decoded");
        let large = reader.next_frame().unwrap().unwrap();
        assert_eq!(
            (large.offset, large.len, large.seq, large.kind),
            (small.len() as u64, big.len() as u64, 2, RecordKind::Put)
        );
        assert!(large.record.is_none(), "a large frame is not decoded");
        assert_eq!(large.body_crc, frame_body_crc(&big));
        let last = reader.next_frame().unwrap().unwrap();
        assert_eq!(last.record.unwrap().seq, 3);
        assert!(reader.next_frame().unwrap().is_none());
        assert!(
            reader.peak_bytes() <= over + chunk,
            "{} bytes buffered",
            reader.peak_bytes()
        );

        // A flipped body byte anywhere, first or last piece included, fails the frame at its
        // offset, and the frame after it is found; cut short, it is torn.
        for at in [12, 13, 4095, 4096, 500_000, big.len() - 1] {
            let mut bad = big.clone();
            bad[at] ^= 1;
            let bytes = [small.clone(), bad, after.clone()].concat();
            let scan = stream_over(&bytes, chunk, over);
            assert_eq!(scan.valid_len, small.len(), "byte {at}");
            assert!(
                matches!(
                    scan.tail,
                    Tail::Corrupt { next_valid, error: FormatError::BadCrc { .. } }
                        if next_valid == small.len() + big.len()
                ),
                "byte {at}: {:?}",
                scan.tail
            );
        }
        let cut = [small.clone(), big[..big.len() - 1].to_vec()].concat();
        assert_eq!(
            stream_over(&cut, chunk, over),
            FrameScan {
                valid_len: small.len(),
                tail: Tail::Torn
            }
        );
    }

    #[test]
    fn forged_headers_claiming_more_than_the_file_holds_classify_in_linear_time() {
        // Every 8 bytes a header passes its length CRC and claims a maximal frame, more than the
        // file holds: each is refused at the end of the file, which must not cost a buffer copy.
        let len = (thoth_format::limits::MAX_FRAME_BYTES as u32).to_le_bytes();
        let unit = [&len[..], &crc32c::crc32c(&len).to_le_bytes()].concat();
        let bytes = unit.repeat((1 << 20) / unit.len());
        let (scan, moved) = stream_counting(&bytes, 64 * 1024);
        assert_eq!(scan, scan_frames(&bytes, |_, _| {}));
        assert_eq!(scan.tail, Tail::Torn);
        assert!(moved <= 2 * bytes.len() as u64, "{moved} bytes moved");
    }

    #[test]
    fn forged_headers_whose_claims_fit_classify_in_linear_time() {
        // ds2.19: a 1 MiB tail where every 8 bytes a header passes its length CRC and claims
        // 256 KiB, which fits for the first 768 KiB. Hashing every claimed body took 1.3 s.
        let len = (256u32 << 10).to_le_bytes();
        let unit = [&len[..], &crc32c::crc32c(&len).to_le_bytes()].concat();
        let mut bytes = unit.repeat((1 << 20) / unit.len());
        let file = MemFile(bytes.clone());
        let mut reader = FrameReader::new(&file, 0, file.len(), 64 * 1024);
        let scan = scan_with(&mut reader, bytes.len());
        assert_eq!(scan.tail, Tail::Torn);
        // Laying the checkpoints, then each candidate's ends advancing through their blocks.
        let prefix = reader.prefix.as_ref().unwrap();
        let hashed = prefix.hashed;
        assert!(hashed <= 4 * bytes.len() as u64, "{hashed} bytes hashed");
        let checkpoints = prefix.checkpoint_bytes();
        assert!(
            checkpoints <= bytes.len() / 32,
            "{checkpoints} bytes of checkpoints"
        );

        let at = bytes.len();
        bytes.extend_from_slice(&frame(1, b"later valid frame"));
        let file = MemFile(bytes.clone());
        let mut reader = FrameReader::new(&file, 0, file.len(), 64 * 1024);
        let scan = scan_with(&mut reader, bytes.len());
        assert_eq!(scan.valid_len, 0);
        assert!(
            matches!(scan.tail, Tail::Corrupt { next_valid, .. } if next_valid == at),
            "{:?}",
            scan.tail
        );
        assert!(reader.prefix.unwrap().hashed <= 4 * bytes.len() as u64);
    }

    #[test]
    fn claims_that_jump_between_blocks_cost_a_bounded_hashing_per_candidate() {
        // Every 8 bytes a header claims a fitting length that jumps between blocks, so the range
        // end's cursor rereads and rehashes up to one block per candidate.
        let n = 1 << 20;
        let mut bytes = Vec::with_capacity(n);
        for k in 0u32.. {
            if bytes.len() + 8 > n {
                break;
            }
            let remaining = (n - bytes.len()).saturating_sub(13) as u32;
            let len = (k.wrapping_mul(2_654_435_761) % 4096 * 1000 + 300).min(remaining);
            bytes.extend_from_slice(&forged_header(len)[..8]);
        }
        let file = MemFile(bytes.clone());
        let mut reader = FrameReader::new(&file, 0, file.len(), 64 * 1024);
        assert_eq!(scan_with(&mut reader, n).tail, Tail::Torn);
        let hashed = reader.prefix.unwrap().hashed;
        assert!(hashed <= 64 * n as u64, "{hashed} bytes hashed");
    }

    #[test]
    fn checkpoint_memory_follows_the_claims_not_the_tail() {
        // A run of 64 KiB claims every 8 bytes across 4 MiB: checkpoints behind the candidate
        // are dropped.
        let run = forged_header(64 << 10)[..8].repeat((4 << 20) / 8);
        let file = MemFile(run.clone());
        let mut reader = FrameReader::new(&file, 0, file.len(), 64 * 1024);
        assert_eq!(scan_with(&mut reader, run.len()).tail, Tail::Torn);
        let checkpoints = reader.prefix.unwrap().checkpoint_bytes();
        assert!(checkpoints <= 4096, "{checkpoints} bytes of checkpoints");

        // Two 1 MiB claims 6 MiB apart: the gap between them is neither laid nor hashed.
        let mut bytes = vec![0; 8 << 20];
        let claim = forged_header(1 << 20);
        bytes[1..13].copy_from_slice(&claim);
        bytes[(6 << 20)..(6 << 20) + 12].copy_from_slice(&claim);
        let file = MemFile(bytes.clone());
        let mut reader = FrameReader::new(&file, 0, file.len(), 64 * 1024);
        assert_eq!(scan_with(&mut reader, bytes.len()).tail, Tail::Torn);
        let prefix = reader.prefix.unwrap();
        let (checkpoints, hashed) = (prefix.checkpoint_bytes(), prefix.hashed);
        assert!(
            checkpoints <= 2 * (1 << 20) / 64,
            "{checkpoints} bytes of checkpoints"
        );
        assert!(hashed <= 3 << 20, "{hashed} bytes hashed");
    }

    #[test]
    fn review_a_valid_frame_checked_after_a_longer_claim_in_its_block_is_found() {
        // The range end's cursor, left past a valid frame's end by a longer claim in the same
        // block, must rewind to the block's checkpoint.
        for n in 0..300usize {
            let valid = frame(1, &vec![7; n]);
            let claim = (valid.len() + 5) as u32;
            let mut bytes = vec![0xA5u8; 3];
            bytes.extend_from_slice(&forged_header(claim));
            let at = bytes.len() as u64;
            bytes.extend_from_slice(&valid);
            bytes.extend_from_slice(&[0x5A; 5]);
            let file = MemFile(bytes.clone());
            let mut reader = FrameReader::new(&file, 0, file.len(), 64);
            assert!(reader.next_frame().is_err());
            assert_eq!(reader.next_valid_frame().unwrap(), Some(at), "payload {n}");
        }
    }

    /// Counts the bytes read through it.
    struct Counted(MemFile, std::sync::atomic::AtomicU64);

    impl FsFile for Counted {
        fn len(&self) -> u64 {
            self.0.len()
        }
        fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
            self.0.append(buf)
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
            self.1
                .fetch_add(buf.len() as u64, std::sync::atomic::Ordering::Relaxed);
            self.0.read_at(offset, buf)
        }
        fn set_len(&mut self, len: u64) -> Result<(), FsError> {
            self.0.set_len(len)
        }
        fn sync_data(&self) -> Result<(), FsError> {
            Ok(())
        }
        fn sync_all(&self) -> Result<(), FsError> {
            Ok(())
        }
    }

    /// `n` frames 12 bytes apart, each claiming `len` body bytes, built last first so each
    /// passes both CRCs. Every body starts with the next frame's length (a tag of 0 when its low
    /// byte is 0) or 0xFF filler, so none decodes.
    fn crc_valid_chain(n: usize, len: u32) -> Vec<u8> {
        let mut bytes = vec![0xFF; 12 * n + len as usize];
        for at in (0..n).rev().map(|k| 12 * k) {
            let body = crc32c::crc32c(&bytes[at + 12..at + 12 + len as usize]);
            let l = len.to_le_bytes();
            bytes[at..at + 4].copy_from_slice(&l);
            bytes[at + 4..at + 8].copy_from_slice(&crc32c::crc32c(&l).to_le_bytes());
            bytes[at + 8..at + 12].copy_from_slice(&body.to_le_bytes());
        }
        bytes
    }

    #[test]
    fn frames_that_pass_both_crcs_but_fail_to_decode_cost_no_body_each() {
        // ds2.31: 500 frames 12 bytes apart, each claiming 80 KiB, all CRC-valid and undecodable.
        // Decoding each candidate read (streamed) or copied (buffered) its whole body: 41 MB read
        // for an 88 KB tail. A frame whose CRCs pass is a frame after the damage: corruption.
        let (n, len) = (500, 80 << 10);
        let bytes = crc_valid_chain(n, len);
        let corrupt = |scan: &FrameScan| {
            scan.valid_len == 0 && matches!(scan.tail, Tail::Corrupt { next_valid: 12, .. })
        };
        let file = Counted(MemFile(bytes.clone()), Default::default());
        let mut reader = FrameReader::streaming(&file, 0, file.len(), 4096, 64 << 10);
        let scan = scan_with(&mut reader, bytes.len());
        let read = file.1.load(std::sync::atomic::Ordering::Relaxed);
        assert!(read <= 4 * bytes.len() as u64, "{read} bytes read");
        assert!(corrupt(&scan), "{scan:?}");

        let (scan, moved) = stream_counting(&bytes, 4096);
        assert!(moved <= 2 * bytes.len() as u64, "{moved} bytes moved");
        assert!(corrupt(&scan), "{scan:?}");
        let scan = scan_frames(&bytes, |_, _| {});
        assert!(corrupt(&scan), "{scan:?}");
    }

    /// Bytes that pass the length CRC and claim `len` body bytes, so the reader must refill.
    fn forged_header(len: u32) -> Vec<u8> {
        let len = len.to_le_bytes();
        [&len[..], &crc32c::crc32c(&len).to_le_bytes(), &[0; 4]].concat()
    }

    /// A frame header whose CRCs both pass over `body`, which mostly fails to decode.
    fn checksummed(body: &[u8]) -> Vec<u8> {
        let len = (body.len() as u32).to_le_bytes();
        let len_crc = crc32c::crc32c(&len).to_le_bytes();
        let crc = crc32c::crc32c(body).to_le_bytes();
        [&len[..], &len_crc, &crc, body].concat()
    }

    fn tail() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            Just(vec![]),
            (0usize..200).prop_map(|n| vec![0; n]),
            proptest::collection::vec(any::<u8>(), 0..200),
            (0u32..300, proptest::collection::vec(any::<u8>(), 0..400)).prop_map(|(len, rest)| [
                forged_header(len),
                rest
            ]
            .concat()),
            // Claims that fit and span several prefix-CRC checkpoints (ds2.19).
            proptest::collection::vec(0u32..1200, 1..6).prop_map(|lens| {
                let mut out: Vec<u8> = lens.iter().flat_map(|&l| forged_header(l)).collect();
                out.resize(out.len() + 1300, 0x5A);
                out
            }),
            proptest::collection::vec(any::<u8>(), 0..600).prop_map(|b| checksummed(&b)),
            proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..60), 1..4)
                .prop_map(|ps| ps.iter().flat_map(|p| frame(9, p)).collect()),
            proptest::collection::vec(any::<u8>(), 200..1100).prop_map(|p| frame(9, &p)),
        ]
    }

    proptest! {
        #[test]
        fn streaming_classification_matches_the_in_memory_scan(
            payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..60), 0..5),
            cut in any::<prop::sample::Index>(),
            cut_it in any::<bool>(),
            flip in any::<prop::sample::Index>(),
            flip_it in any::<bool>(),
            tails in proptest::collection::vec(tail(), 0..3),
            chunk in 1usize..96,
            over in 12usize..120,
        ) {
            let mut bytes: Vec<u8> = payloads.iter().enumerate()
                .flat_map(|(i, p)| frame(i as u64 + 1, p)).collect();
            if flip_it && !bytes.is_empty() {
                let i = flip.index(bytes.len());
                bytes[i] ^= 0x10;
            }
            if cut_it && !bytes.is_empty() {
                bytes.truncate(cut.index(bytes.len()));
            }
            // Streaming every frame over a few bytes classifies encoded frames the same way. Not
            // the tails: a streamed frame is not decoded, so one whose CRCs pass over a
            // malformed body (`checksummed`) is taken as written.
            prop_assert_eq!(stream_over(&bytes, chunk, over), scan_frames(&bytes, |_, _| {}));
            for t in &tails {
                bytes.extend_from_slice(t);
            }
            prop_assert_eq!(stream(&bytes, chunk), scan_frames(&bytes, |_, _| {}));
        }
    }
}

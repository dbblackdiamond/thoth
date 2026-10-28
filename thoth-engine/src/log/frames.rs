//! Streaming frame reader over an [`FsFile`], so neither recovery nor sealing loads a whole log.
use crate::fs::{FsError, FsFile};
use thoth_format::{frame_body_crc, FormatError, LogRecord};

pub(crate) struct Frame {
    pub offset: u64,
    pub len: u64,
    pub record: LogRecord,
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
    /// Offset and length of the frame returned last.
    last: (u64, u64),
    /// Most bytes the buffer has allocated at once.
    peak: usize,
    /// Bytes `fill` has moved to the front of the buffer, so tests can bound the copying.
    #[cfg(test)]
    moved: u64,
}

impl<'a> FrameReader<'a> {
    /// Reads frames in `[start, end)`, fetching at least `chunk` bytes per read.
    pub fn new(file: &'a dyn FsFile, start: u64, end: u64, chunk: usize) -> Self {
        Self {
            file,
            end,
            buf_at: start,
            buf: Vec::new(),
            pos: start,
            chunk,
            last: (start, 0),
            peak: 0,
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

    /// Raw bytes of the frame `next_frame` returned last; valid until the next call.
    pub fn last_frame_bytes(&self) -> &[u8] {
        let start = (self.last.0 - self.buf_at) as usize;
        &self.buf[start..start + self.last.1 as usize]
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
                        record,
                        body_crc,
                    };
                    self.last = (self.pos, len as u64);
                    self.pos += len as u64;
                    return Ok(Some(frame));
                }
                // decode checks the length CRC and bound before asking for the body (F5), so
                // `needed` is trustworthy here.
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
    /// classifying a long tail never loads it. Results equal `scan_frames` on the whole range
    /// because a frame's decode reads only that frame's bytes, which `fill` always brings in.
    pub fn next_valid_frame(&mut self) -> Result<Option<u64>, FsError> {
        loop {
            self.pos += 1;
            match self.next_frame() {
                Ok(frame) => return Ok(frame.map(|f| f.offset)),
                Err(ReadError::Fs(e)) => return Err(e),
                Err(ReadError::Invalid { .. }) => {}
            }
        }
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
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use thoth_format::{scan_frames, FrameScan, PayloadEncoding, Put, RecordBody, Tail};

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

    /// Bytes that pass the length CRC and claim `len` body bytes, so the reader must refill.
    fn forged_header(len: u32) -> Vec<u8> {
        let len = len.to_le_bytes();
        [&len[..], &crc32c::crc32c(&len).to_le_bytes(), &[0; 4]].concat()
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
            proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..60), 1..4)
                .prop_map(|ps| ps.iter().flat_map(|p| frame(9, p)).collect()),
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
            for t in &tails {
                bytes.extend_from_slice(t);
            }
            prop_assert_eq!(stream(&bytes, chunk), scan_frames(&bytes, |_, _| {}));
        }
    }
}

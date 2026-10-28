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
        }
    }

    /// Bytes allocated for the read buffer.
    pub fn buffered_bytes(&self) -> usize {
        self.buf.capacity()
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

    /// Buffers at least `needed` bytes from `pos`, if the range holds them. Returns whether any
    /// bytes were added.
    fn fill(&mut self, needed: usize) -> Result<bool, FsError> {
        let start = (self.pos - self.buf_at) as usize;
        self.buf.drain(..start);
        self.buf_at = self.pos;
        let have = self.buf.len() as u64;
        let available = self.end - self.pos;
        let want = (needed.max(self.chunk) as u64).min(available);
        if want <= have {
            return Ok(false);
        }
        // Hold what this frame needs, exactly: no doubling for a large frame, and no keeping a
        // large frame's allocation for the small frames after it.
        if self.buf.capacity() > 2 * want as usize {
            self.buf.shrink_to(want as usize);
        }
        self.buf.reserve_exact(want as usize - self.buf.len());
        self.buf.resize(want as usize, 0);
        self.file
            .read_at(self.pos + have, &mut self.buf[have as usize..])
            .inspect_err(|_| self.buf.truncate(have as usize))?;
        Ok(true)
    }
}

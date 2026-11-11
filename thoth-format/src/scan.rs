//! Positional classification of a log's end, for recovery.
use crate::limits::{FRAME_HEADER_BYTES, MAX_FRAME_BYTES};
use crate::record::verified_frame;
use crate::{FormatError, LogRecord};

/// How a scanned byte range ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Tail {
    /// Every byte belongs to a valid frame.
    Clean,
    /// An invalid frame with no valid frame after it: an interrupted write (a cut frame, or the
    /// zeros or garbage a filesystem leaves when it extended the size before the data landed).
    /// Recovery truncates to `valid_len`.
    Torn,
    /// An invalid frame with a frame whose CRCs pass after it, at `next_valid`: acknowledged
    /// data was damaged. Recovery must refuse to truncate. This is conservative: a payload holding the image
    /// of a valid frame, or a device that wrote a later frame before an earlier one, reads as
    /// corruption, never the other way round.
    Corrupt {
        next_valid: usize,
        error: FormatError,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameScan {
    /// Bytes covered by the leading run of valid frames.
    pub valid_len: usize,
    pub tail: Tail,
}

/// Bytes of the leading whole frames of `buf`, each checked against both its CRCs but not
/// decoded: a block read of an unblocked Pack, which may end mid-frame. Stops before a frame
/// that does not fit `buf`; a frame that fits and fails a CRC, or claims more than any frame,
/// is an error, never a shorter run.
pub fn whole_frames(buf: &[u8]) -> Result<usize, FormatError> {
    let mut pos = 0;
    while let Some(head) = buf.get(pos..pos + FRAME_HEADER_BYTES) {
        let word = |i: usize| u32::from_le_bytes(head[i..i + 4].try_into().unwrap());
        let (len, len_crc, crc) = (word(0), word(4), word(8));
        let computed = crc32c::crc32c(&head[..4]);
        if computed != len_crc {
            return Err(FormatError::BadCrc {
                stored: len_crc,
                computed,
            });
        }
        if len as usize > MAX_FRAME_BYTES {
            return Err(FormatError::RecordTooLarge { len: len as usize });
        }
        let start = pos + FRAME_HEADER_BYTES;
        let Some(body) = buf.get(start..start + len as usize) else {
            break;
        };
        let computed = crc32c::crc32c(body);
        if computed != crc {
            return Err(FormatError::BadCrc {
                stored: crc,
                computed,
            });
        }
        pos = start + len as usize;
    }
    Ok(pos)
}

/// Decodes the leading valid frames of `buf`, passing each with its offset to `visit`, and
/// classifies what follows them.
///
/// After the first invalid frame, every later offset is tried for a frame whose two CRCs pass;
/// its content is not decoded, since content failing after both CRCs is a writer bug, never a
/// torn write (F5), and decoding would cost each crafted frame its body (ds2.31). Each attempt
/// fails on the 12-byte header unless its length CRC matches, so this costs about one CRC of
/// 4 bytes per remaining byte, plus a body CRC per header whose length CRC passes.
pub fn scan_frames(buf: &[u8], mut visit: impl FnMut(usize, LogRecord)) -> FrameScan {
    let mut pos = 0;
    while pos < buf.len() {
        match LogRecord::decode(&buf[pos..]) {
            Ok((record, len)) => {
                visit(pos, record);
                pos += len;
            }
            Err(error) => {
                let tail = (pos + 1..buf.len())
                    .find(|&q| verified_frame(&buf[q..]).is_ok())
                    .map_or(Tail::Torn, |next_valid| Tail::Corrupt { next_valid, error });
                return FrameScan {
                    valid_len: pos,
                    tail,
                };
            }
        }
    }
    FrameScan {
        valid_len: pos,
        tail: Tail::Clean,
    }
}

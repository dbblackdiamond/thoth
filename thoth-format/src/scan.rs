//! Positional classification of a log's end, for recovery.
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
    /// An invalid frame with a valid frame after it, at `next_valid`: acknowledged data was
    /// damaged. Recovery must refuse to truncate. This is conservative: a payload holding the image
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

/// Decodes the leading valid frames of `buf`, passing each with its offset to `visit`, and
/// classifies what follows them.
///
/// After the first invalid frame, every later offset is tried for a valid frame. Each attempt
/// fails on the 12-byte header unless its length CRC matches, so this costs about one CRC of
/// 4 bytes per remaining byte.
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
                    .find(|&q| LogRecord::decode(&buf[q..]).is_ok())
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

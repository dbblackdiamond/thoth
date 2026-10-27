//! On-disk format of the thoth canonical store.
//!
//! Everything is little-endian with fixed widths. Every layout here is pinned by a byte-exact
//! fixture under `tests/golden/`; changing a layout means bumping [`FORMAT_VERSION`].

mod codec;
mod doc_key;
mod error;
mod header;
pub mod limits;
mod pack;
mod payload;
mod record;
mod scan;

pub use doc_key::DocKey;
pub use error::FormatError;
pub use header::{FileHeader, FileKind, FORMAT_VERSION};
pub use pack::{BlockDirectory, BlockHeader, DirEntry, SealFooter, NO_PUT_SEQ};
pub use payload::{decode_payload, encode_payload};
pub use record::{
    frame_body_crc, restamp_frame_seq, BatchCommit, BatchStart, DeleteByFilter, DeleteDocKeys,
    DeleteJobDone, InlineVector, LogRecord, PayloadEncoding, Put, RecordBody,
};
pub use scan::{scan_frames, FrameScan, Tail};

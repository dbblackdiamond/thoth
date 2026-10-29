//! On-disk format of the thoth canonical store.
//!
//! Everything is little-endian with fixed widths. Every layout here is pinned by a byte-exact
//! fixture under `tests/golden/`; changing a layout means bumping [`FORMAT_VERSION`].

mod codec;
mod doc_key;
mod error;
mod fields;
mod header;
mod ivf;
pub mod limits;
mod pack;
mod payload;
mod projection;
mod record;
mod rowset;
mod scan;
mod vectors;

pub use doc_key::DocKey;
pub use error::FormatError;
pub use fields::FieldDictionary;
pub use header::{FileHeader, FileKind, FORMAT_VERSION};
pub use ivf::{l2_squared, Codebook, IvfDirectory, IvfFooter, IvfList, IvfListsWriter, Metric};
pub use pack::{BlockDirectory, BlockHeader, DirEntry, SealFooter, NO_PUT_SEQ};
pub use payload::{decode_payload, encode_payload, validate_payload};
pub use projection::{FieldProjection, Projected, ProjectedValue, TAG_F32_LE_ARRAY};
pub use record::{
    frame_body_crc, peek_frame, restamp_frame_seq, BatchCommit, BatchStart, DeleteByFilter,
    DeleteDocKeys, DeleteJobDone, InlineVector, LogRecord, PayloadEncoding, PeekedFrame, Put,
    RecordBody, RecordKind,
};
pub use rowset::{RowsetFooter, RowsetMap, RowsetVerifier, RowsetWriter};
pub use scan::{scan_frames, FrameScan, Tail};
pub use vectors::{VectorLayout, VectorProjection, VectorRow};

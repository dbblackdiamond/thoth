//! On-disk format of the thoth canonical store.
//!
//! Everything is little-endian with fixed widths. Every layout here is pinned by a byte-exact
//! fixture under `tests/golden/`; once the format is declared stable, changing a layout means
//! bumping [`FORMAT_VERSION`] (before that, layouts change within version 1: INVARIANTS F2).

mod coarse;
mod codec;
mod doc_key;
mod docvalues;
mod error;
mod fields;
mod header;
mod index;
mod ivf;
pub mod limits;
mod pack;
mod payload;
mod positioned;
mod postings;
mod pq;
mod projection;
mod record;
mod replication;
mod rowset;
mod scan;
mod tombstones;

pub use coarse::{Coarse, GROUPED_LISTS, GROUPS_VISITED};
pub use codec::put_varint;
pub use doc_key::DocKey;
pub use docvalues::{
    decode_numeric_block, encode_numeric_index, Number, NumericBlockRef, NumericDirectory,
    NumericIndexWriter,
};
pub use error::FormatError;
pub use fields::FieldDictionary;
pub use header::{FileHeader, FileKind, FORMAT_VERSION};
pub use index::{
    decode_bitmap, encode_bitmap, encode_term_index, verify_index_file, IndexFooter, Lexicon,
    LexiconPage, PageRef, PayloadInfo, TermEntry, TermIndexWriter, TermPayload,
};
pub use ivf::{
    dot, l2_squared, Codebook, EntryShape, IvfDirectory, IvfFooter, IvfList, IvfListsWriter,
    Metric, PreparedQuery,
};
pub use pack::{
    BlockDirectory, BlockHeader, DirEntry, FrameSlot, SealFooter, FRAMES_LAYOUT, NO_PUT_SEQ,
};
pub use payload::{
    decode_field, decode_payload, encode_payload, field_items, payload_shape, validate_payload,
    PayloadShape,
};
pub use positioned::RowError;
pub use postings::{
    block_count, block_postings, decode_postings_block, decode_postings_block_into, decode_tiers,
    encode_postings, tail_len, tail_read_len, Posting, PostingsWriter, SkipEntry, Tier, MAX_TIERS,
    SKIP_ENTRY_LEN,
};
pub use pq::{block_len, code_len, pack_block, unpack_code, Lut, Pq, Term, PQ_BLOCK, PQ_CENTROIDS};
pub use projection::{
    FieldIndex, FieldProjection, FieldRow, Projected, ProjectedValue, TAG_F32_LE_ARRAY,
};
pub use record::{
    frame_body_crc, peek_frame, peek_frame_head, restamp_frame_seq, BatchCommit, BatchStart,
    DeleteByFilter, DeleteDocKeys, DeleteJobDone, EntryId, FrameHead, InlineVector, LogRecord,
    PayloadEncoding, PeekedFrame, Put, PutHead, PutRef, RecordBody, RecordKind, VectorRef,
    ELEMENT_F16,
};
pub use replication::{MembershipRecord, ReplicationCheckpoint, REPLICATION_CHECKPOINT_VERSION};
pub use rowset::{RowsetFooter, RowsetMap, RowsetVerifier, RowsetWriter};
pub use scan::{scan_frames, whole_frames, FrameScan, Tail};
pub use tombstones::{
    decode_tombstone_block, decode_tombstone_entries, encode_tombstones, TombstoneBlockRef,
    TombstoneDirectory, TombstoneWriter,
};

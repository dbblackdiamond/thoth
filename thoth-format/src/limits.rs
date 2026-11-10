//! Provisional format and API limits (spec, "Provisional format and API limits").
//! They are format constants, not tuning knobs: decoders enforce them on untrusted bytes.

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;

/// Primary key size.
pub const MAX_PK_BYTES: usize = 512;
/// Canonical record: payload plus inline vectors.
pub const MAX_RECORD_BYTES: usize = 64 * MIB;
/// Largest frame body accepted: a maximal record plus its PK and vector headers, with headroom.
pub const MAX_FRAME_BYTES: usize = MAX_RECORD_BYTES + 64 * KIB;
/// Client batch, in bytes.
pub const MAX_BATCH_BYTES: usize = 64 * MIB;
/// Client batch, in records.
pub const MAX_BATCH_RECORDS: usize = 10_000;
/// Active fields per collection; field ids are `u16` so orphaned names keep their ids.
pub const MAX_ACTIVE_FIELDS: usize = 4_096;
/// Vector fields per record.
pub const MAX_VECTOR_FIELDS_PER_RECORD: usize = 16;
/// Dimensions per vector.
pub const MAX_VECTOR_DIMS: usize = 16_384;
/// Rows per inline vector: 1 for a single vector, one per token for a multi-vector field.
/// BERT-style encoders stop at 512 tokens; 512 rows of 128 f32 fill one 256 KiB block
/// (ADR-0013).
pub const MAX_VECTOR_ROWS: usize = 512;
/// Compression block target, lower bound (uncompressed bytes).
pub const BLOCK_TARGET_MIN_BYTES: usize = 64 * KIB;
/// Compression block target, upper bound (uncompressed bytes).
pub const BLOCK_TARGET_MAX_BYTES: usize = 256 * KIB;
/// DocKeys per Rowset: ordinals are `u32` but tables and bitmaps should stay cache-friendly.
pub const MAX_ROWSET_DOC_KEYS: u64 = 64 * 1024 * 1024;
/// Client-supplied op id length.
pub const MAX_OP_ID_BYTES: usize = 128;
/// Frame header bytes in front of each frame body: `len u32 | len_crc32c u32 | crc32c u32`.
pub const FRAME_HEADER_BYTES: usize = 12;
/// Bytes from a frame's start that hold its head: frame header, tag, Seq, and a Primary key of
/// at most [`MAX_PK_BYTES`] with its length.
pub const FRAME_HEAD_BYTES: usize = FRAME_HEADER_BYTES + 1 + 8 + 2 + MAX_PK_BYTES;
/// Largest block: a block closes once it reaches the target, so it can overrun the largest
/// target by at most one frame; an oversized record gets a block of its own. A block over
/// [`BLOCK_TARGET_MAX_BYTES`] is stored raw and holds exactly one frame, so readers stream it
/// (F11).
pub const MAX_BLOCK_BYTES: usize = BLOCK_TARGET_MAX_BYTES + FRAME_HEADER_BYTES + MAX_FRAME_BYTES;
/// Field name in the field dictionary, UTF-8 bytes.
pub const MAX_FIELD_NAME_BYTES: usize = 256;
/// Names a field dictionary may ever hold, orphaned ones included: the whole `u16` id space.
/// At most [`MAX_ACTIVE_FIELDS`] of them are active, which the schema enforces.
pub const MAX_FIELD_IDS: usize = 1 << 16;
/// A term in a lexicon: an analyzed token or an encoded filter value, in bytes. Longer tokens
/// are dropped by the analyzer; longer filter values are not indexed.
pub const MAX_TERM_BYTES: usize = 255;
/// Entries per postings block or numeric block: bounds what one block read allocates.
pub const MAX_INDEX_BLOCK_ENTRIES: u32 = 1 << 16;
/// Coarse centroids per Codebook, which keeps an IVF list directory at most 512 KiB.
pub const MAX_IVF_LISTS: usize = 1 << 16;

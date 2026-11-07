/// Every way a byte sequence can fail to be a valid thoth format object.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    #[error("truncated: needed {needed} bytes, {available} available")]
    Truncated { needed: usize, available: usize },
    #[error("bad magic: expected {expected:?}, found {found:?}")]
    BadMagic { expected: [u8; 4], found: [u8; 4] },
    #[error("bad crc32c: stored {stored:#010x}, computed {computed:#010x}")]
    BadCrc { stored: u32, computed: u32 },
    #[error("unsupported format version {0}")]
    UnsupportedVersion(u16),
    #[error("unexpected header length {0}")]
    BadHeaderLen(u32),
    #[error("unknown record tag {0:#04x}")]
    UnknownRecordTag(u8),
    #[error("unknown payload encoding {0:#04x}")]
    UnknownPayloadEncoding(u8),
    #[error("primary key of {len} bytes exceeds the limit")]
    PkTooLarge { len: usize },
    #[error("record of {len} bytes exceeds the limit")]
    RecordTooLarge { len: usize },
    #[error("{count} vector fields exceed the per-record limit")]
    TooManyVectors { count: usize },
    #[error("vector of {dims} dimensions exceeds the limit")]
    VectorTooLarge { dims: usize },
    #[error("vector of {rows} rows: rows must be 1 to the limit")]
    VectorRowsOutOfRange { rows: usize },
    #[error("unknown vector element type {0:#04x}")]
    UnknownVectorElement(u8),
    #[error("vector of field {field_id} has a value outside f16's finite range")]
    VectorValueOutOfRange { field_id: u16 },
    #[error("op id of {len} bytes exceeds the limit")]
    OpIdTooLarge { len: usize },
    #[error("block of {len} bytes exceeds the limit")]
    BlockTooLarge { len: usize },
    #[error("batch of {count} records exceeds the limit")]
    BatchTooLarge { count: usize },
    /// Checksums pass but the content is impossible: a writer bug, never a torn write.
    #[error("malformed: {0}")]
    Malformed(&'static str),
    #[error("{0} trailing bytes after a complete object")]
    TrailingBytes(usize),
    #[error("invalid payload: {0}")]
    InvalidPayload(String),
}

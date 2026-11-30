use crate::codec::Reader;
use crate::FormatError;
use serde::{Deserialize, Serialize};

/// Persisted identity of a Revision inside a Shard: `(origin_shard_id, put_seq)`.
/// The collection is implied by the containing file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DocKey {
    pub origin_shard_id: u32,
    pub put_seq: u64,
}

impl DocKey {
    pub const ENCODED_LEN: usize = 12;

    pub fn encode(&self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[..4].copy_from_slice(&self.origin_shard_id.to_le_bytes());
        out[4..].copy_from_slice(&self.put_seq.to_le_bytes());
        out
    }

    /// Decodes exactly one DocKey; trailing bytes are an error.
    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(buf);
        let key = Self::read(&mut r)?;
        r.finish()?;
        Ok(key)
    }

    pub(crate) fn read(r: &mut Reader<'_>) -> Result<Self, FormatError> {
        Ok(Self {
            origin_shard_id: r.u32()?,
            put_seq: r.u64()?,
        })
    }
}

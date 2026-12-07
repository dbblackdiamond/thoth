use crate::codec::Reader;
use crate::FormatError;
use serde::{Deserialize, Serialize};

/// Persisted identity of a Revision inside a Shard: `(origin_shard_id, put_seq)`.
/// The collection is implied by the containing file. Through serde, the pair
/// `[origin_shard_id, put_seq]`, not a map naming each: a search's candidates cross between
/// Nodes by the hundred (thoth-ng-yyyx.74).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "(u32, u64)", into = "(u32, u64)")]
pub struct DocKey {
    pub origin_shard_id: u32,
    pub put_seq: u64,
}

impl From<(u32, u64)> for DocKey {
    fn from((origin_shard_id, put_seq): (u32, u64)) -> Self {
        Self {
            origin_shard_id,
            put_seq,
        }
    }
}

impl From<DocKey> for (u32, u64) {
    fn from(k: DocKey) -> Self {
        (k.origin_shard_id, k.put_seq)
    }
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

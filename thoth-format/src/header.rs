use crate::codec::{check_crc, check_magic, Reader};
use crate::FormatError;

/// Current version written into every file header. Decoders reject any other value.
pub const FORMAT_VERSION: u16 = 1;

/// Which file a [`FileHeader`] opens; each kind has its own magic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    /// Active log or sealed Pack: header, blocks, then (once sealed) a [`crate::SealFooter`].
    Pack,
    /// Sparse block directory (`.dir`) of one Pack.
    BlockDirectory,
}

impl FileKind {
    pub const fn magic(self) -> [u8; 4] {
        match self {
            FileKind::Pack => *b"PDSH",
            FileKind::BlockDirectory => *b"PDSD",
        }
    }
}

/// Fixed 64-byte header carrying the owning identity and format version of a file.
///
/// Layout: `magic 4 | version u16 | header_len u16 | tenant_id u64 | collection_id u128 |
/// origin_shard_id u32 | segment_id u64 | first_seq u64 | flags u32 | reserved u32 | crc32c u32`,
/// CRC over bytes `0..60`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileHeader {
    pub tenant_id: u64,
    pub collection_id: u128,
    pub origin_shard_id: u32,
    pub segment_id: u64,
    pub first_seq: u64,
    /// Bits 0..8: block codec, 0 = uncompressed (codec values are assigned by the Pack writer);
    /// other bits reserved and written as 0.
    pub flags: u32,
}

impl FileHeader {
    pub const LEN: usize = 64;

    pub fn encode(&self, kind: FileKind) -> [u8; Self::LEN] {
        let mut out = Vec::with_capacity(Self::LEN);
        out.extend_from_slice(&kind.magic());
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&(Self::LEN as u16).to_le_bytes());
        out.extend_from_slice(&self.tenant_id.to_le_bytes());
        out.extend_from_slice(&self.collection_id.to_le_bytes());
        out.extend_from_slice(&self.origin_shard_id.to_le_bytes());
        out.extend_from_slice(&self.segment_id.to_le_bytes());
        out.extend_from_slice(&self.first_seq.to_le_bytes());
        out.extend_from_slice(&self.flags.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&crc32c::crc32c(&out).to_le_bytes());
        out.try_into().unwrap()
    }

    /// Decodes the first [`Self::LEN`] bytes of `buf`; the rest of the file is ignored.
    pub fn decode(buf: &[u8], kind: FileKind) -> Result<Self, FormatError> {
        let mut r = Reader::new(buf);
        let bytes = r.bytes(Self::LEN)?;
        let mut r = Reader::new(bytes);
        check_magic(r.array()?, kind.magic())?;
        let version = r.u16()?;
        let header_len = r.u16()?;
        let tenant_id = r.u64()?;
        let collection_id = r.u128()?;
        let origin_shard_id = r.u32()?;
        let segment_id = r.u64()?;
        let first_seq = r.u64()?;
        let flags = r.u32()?;
        let _reserved = r.u32()?;
        check_crc(&bytes[..Self::LEN - 4], r.u32()?)?;
        // Version is checked after the CRC so a corrupt version byte reports as corruption.
        if version != FORMAT_VERSION {
            return Err(FormatError::UnsupportedVersion(version));
        }
        if header_len as usize != Self::LEN {
            return Err(FormatError::BadHeaderLen(header_len.into()));
        }
        Ok(Self {
            tenant_id,
            collection_id,
            origin_shard_id,
            segment_id,
            first_seq,
            flags,
        })
    }
}

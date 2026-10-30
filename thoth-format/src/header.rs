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
    /// Rowset map of one Segment: ordinal -> DocKey.
    Rowset,
    /// One field's Projection over a seq range.
    FieldProjection,
    /// One vector field's raw f32 rows over a seq range.
    VectorProjection,
    /// A Collection's field dictionary version.
    FieldDictionary,
    /// One text field's BM25 postings and lexicon over one Segment.
    TextIndex,
    /// One field's equality bitmaps (text and bool values) and lexicon over one Segment.
    EqualityIndex,
    /// One field's numbers sorted by value over one Segment.
    NumericIndex,
    /// A vector Index definition's Codebook version: coarse centroids and SQ8 parameters.
    Codebook,
    /// One Segment's IVF lists of (ordinal, SQ8 code).
    IvfLists,
    /// One run of a visibility generation: excluded put_seqs, sorted.
    Tombstones,
}

impl FileKind {
    pub const fn magic(self) -> [u8; 4] {
        match self {
            FileKind::Pack => *b"PDSH",
            FileKind::BlockDirectory => *b"PDSD",
            FileKind::Rowset => *b"PDSR",
            FileKind::FieldProjection => *b"PDSF",
            FileKind::VectorProjection => *b"PDSV",
            FileKind::FieldDictionary => *b"PDSK",
            FileKind::TextIndex => *b"PDSB",
            FileKind::EqualityIndex => *b"PDSM",
            FileKind::NumericIndex => *b"PDSN",
            FileKind::Codebook => *b"PDSC",
            FileKind::IvfLists => *b"PDSI",
            FileKind::Tombstones => *b"PDST",
        }
    }
}

/// Fixed 64-byte header carrying the owning identity and format version of a file.
///
/// Layout: `magic 4 | version u16 | header_len u16 | tenant_id u64 | collection_id u128 |
/// origin_shard_id u32 | pack_id u64 | first_seq u64 | flags u32 | reserved u32 | crc32c u32`,
/// CRC over bytes `0..60`. `flags` bits 0..8 hold the block codec; bits 8..32 and `reserved` are
/// written as 0 and rejected otherwise, so they stay available to a future version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileHeader {
    pub tenant_id: u64,
    pub collection_id: u128,
    pub origin_shard_id: u32,
    /// Identity of the Pack (the design doc's `segment_id`; Segment means the index unit here).
    pub pack_id: u64,
    pub first_seq: u64,
    /// Block codec, 0 = uncompressed (codec values are assigned by the Pack writer).
    pub block_codec: u8,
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
        out.extend_from_slice(&self.pack_id.to_le_bytes());
        out.extend_from_slice(&self.first_seq.to_le_bytes());
        out.extend_from_slice(&u32::from(self.block_codec).to_le_bytes());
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
        let pack_id = r.u64()?;
        let first_seq = r.u64()?;
        let flags = r.u32()?;
        let reserved = r.u32()?;
        check_crc(&bytes[..Self::LEN - 4], r.u32()?)?;
        // Version is checked after the CRC so a corrupt version byte reports as corruption.
        if version != FORMAT_VERSION {
            return Err(FormatError::UnsupportedVersion(version));
        }
        if header_len as usize != Self::LEN {
            return Err(FormatError::BadHeaderLen(header_len.into()));
        }
        if flags & !0xff != 0 || reserved != 0 {
            return Err(FormatError::Malformed("reserved header bits set"));
        }
        Ok(Self {
            tenant_id,
            collection_id,
            origin_shard_id,
            pack_id,
            first_seq,
            block_codec: flags as u8,
        })
    }
}

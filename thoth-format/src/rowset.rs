//! Rowset map: `FileHeader(PDSR) | DocKey* | RowsetFooter`. Ordinal `i` is the `i`-th DocKey.
//! Every DocKey has the header's `origin_shard_id` (a Rowset is single-origin until Shard splits
//! redefine it), put_seqs are strictly increasing and inside `[first_seq, last_seq]`.
//!
//! The footer is `rowset_id u64 | last_seq u64 | count u64 | footer_len u32 | crc32c u32 |
//! "PDRE"`, the CRC over the entries and footer bytes `0..28`. The count sits at the end so a
//! writer streams entries without knowing it, and a reader verifies the file in bounded chunks.
use crate::codec::{check_magic, Reader};
use crate::limits::MAX_ROWSET_DOC_KEYS;
use crate::{DocKey, FileHeader, FileKind, FormatError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowsetFooter {
    pub rowset_id: u64,
    /// Last Seq of the Segment the Rowset belongs to; the header's `first_seq` is its first.
    pub last_seq: u64,
    pub count: u64,
}

impl RowsetFooter {
    pub const LEN: usize = 36;
    pub const MAGIC: [u8; 4] = *b"PDRE";

    /// `entries_crc` is the CRC32C of the encoded entries (`crc32c_append` from 0).
    pub fn encode(&self, entries_crc: u32) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0..8].copy_from_slice(&self.rowset_id.to_le_bytes());
        out[8..16].copy_from_slice(&self.last_seq.to_le_bytes());
        out[16..24].copy_from_slice(&self.count.to_le_bytes());
        out[24..28].copy_from_slice(&(Self::LEN as u32).to_le_bytes());
        let crc = crc32c::crc32c_append(entries_crc, &out[..28]);
        out[28..32].copy_from_slice(&crc.to_le_bytes());
        out[32..36].copy_from_slice(&Self::MAGIC);
        out
    }

    /// Byte length of the whole file this footer closes.
    pub fn file_len(&self) -> u64 {
        (FileHeader::LEN + Self::LEN) as u64 + self.count * DocKey::ENCODED_LEN as u64
    }
}

/// Appends DocKeys one at a time, enforcing order, and produces the footer.
#[derive(Debug, Clone)]
pub struct RowsetWriter {
    crc: u32,
    count: u64,
    first_seq: u64,
    origin_shard_id: u32,
    last: Option<DocKey>,
}

impl RowsetWriter {
    /// `first_seq` and `origin_shard_id` are the header's: every DocKey has that origin and
    /// none comes before `first_seq`.
    pub fn new(first_seq: u64, origin_shard_id: u32) -> Self {
        Self {
            crc: 0,
            count: 0,
            first_seq,
            origin_shard_id,
            last: None,
        }
    }

    /// Appends `key`'s 12 bytes to `out`; on refusal `out` is untouched.
    pub fn push(&mut self, key: DocKey, out: &mut Vec<u8>) -> Result<(), FormatError> {
        if key.origin_shard_id != self.origin_shard_id {
            return Err(FormatError::Malformed(
                "rowset DocKey of another origin shard",
            ));
        }
        check_next(self.first_seq, self.last, key, self.count)?;
        let bytes = key.encode();
        self.crc = crc32c::crc32c_append(self.crc, &bytes);
        out.extend_from_slice(&bytes);
        self.count += 1;
        self.last = Some(key);
        Ok(())
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    /// The footer bytes, refused when `last_seq` is before `first_seq` or the last DocKey.
    pub fn finish(
        &self,
        rowset_id: u64,
        last_seq: u64,
    ) -> Result<[u8; RowsetFooter::LEN], FormatError> {
        check_last_seq(self.first_seq, self.last, last_seq)?;
        Ok(RowsetFooter {
            rowset_id,
            last_seq,
            count: self.count,
        }
        .encode(self.crc))
    }
}

fn check_next(
    first_seq: u64,
    last: Option<DocKey>,
    key: DocKey,
    count: u64,
) -> Result<(), FormatError> {
    if count >= MAX_ROWSET_DOC_KEYS {
        return Err(FormatError::Malformed(
            "rowset holds more DocKeys than the limit",
        ));
    }
    if key.put_seq < first_seq || last.is_some_and(|l| l.put_seq >= key.put_seq) {
        return Err(FormatError::Malformed(
            "rowset DocKeys not strictly increasing from first_seq",
        ));
    }
    Ok(())
}

fn check_last_seq(first_seq: u64, last: Option<DocKey>, last_seq: u64) -> Result<(), FormatError> {
    if last_seq < first_seq || last.is_some_and(|k| k.put_seq > last_seq) {
        return Err(FormatError::Malformed(
            "rowset last_seq before its first_seq or its last DocKey",
        ));
    }
    Ok(())
}

/// Checks a Rowset's entries fed in any chunking, then its footer.
#[derive(Debug, Clone)]
pub struct RowsetVerifier {
    writer: RowsetWriter,
    scratch: Vec<u8>,
}

impl RowsetVerifier {
    pub fn new(first_seq: u64, origin_shard_id: u32) -> Self {
        Self {
            writer: RowsetWriter::new(first_seq, origin_shard_id),
            scratch: Vec::with_capacity(DocKey::ENCODED_LEN),
        }
    }

    /// Feeds whole entries; `bytes.len()` must be a multiple of 12.
    pub fn feed(&mut self, bytes: &[u8]) -> Result<(), FormatError> {
        if !bytes.len().is_multiple_of(DocKey::ENCODED_LEN) {
            return Err(FormatError::Malformed(
                "rowset entries are not whole DocKeys",
            ));
        }
        for chunk in bytes.as_chunks::<{ DocKey::ENCODED_LEN }>().0 {
            self.scratch.clear();
            self.writer
                .push(DocKey::decode(chunk)?, &mut self.scratch)?;
        }
        Ok(())
    }

    /// Verifies the footer in the last [`RowsetFooter::LEN`] bytes of `tail` against what was fed.
    pub fn finish(&self, tail: &[u8]) -> Result<RowsetFooter, FormatError> {
        if tail.len() < RowsetFooter::LEN {
            return Err(FormatError::Truncated {
                needed: RowsetFooter::LEN,
                available: tail.len(),
            });
        }
        let bytes = &tail[tail.len() - RowsetFooter::LEN..];
        let mut r = Reader::new(bytes);
        let footer = RowsetFooter {
            rowset_id: r.u64()?,
            last_seq: r.u64()?,
            count: r.u64()?,
        };
        let footer_len = r.u32()?;
        let stored = r.u32()?;
        check_magic(r.array()?, RowsetFooter::MAGIC)?;
        let computed = crc32c::crc32c_append(self.writer.crc, &bytes[..28]);
        if computed != stored {
            return Err(FormatError::BadCrc { stored, computed });
        }
        if footer_len as usize != RowsetFooter::LEN {
            return Err(FormatError::BadHeaderLen(footer_len));
        }
        if footer.count > MAX_ROWSET_DOC_KEYS {
            return Err(FormatError::Malformed("rowset count beyond the limit"));
        }
        if footer.count != self.writer.count {
            return Err(FormatError::Malformed(
                "rowset count disagrees with its entries",
            ));
        }
        if self
            .writer
            .last
            .is_some_and(|k| k.put_seq > footer.last_seq)
            || footer.last_seq < self.writer.first_seq
        {
            return Err(FormatError::Malformed("rowset DocKey past its last_seq"));
        }
        Ok(footer)
    }
}

/// A whole Rowset map in memory: for fixtures and small Rowsets. Large ones are read in
/// chunks through [`RowsetVerifier`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowsetMap {
    pub header: FileHeader,
    pub footer: RowsetFooter,
    pub doc_keys: Vec<DocKey>,
}

impl RowsetMap {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        check_derived_header(&self.header)?;
        let mut w = RowsetWriter::new(self.header.first_seq, self.header.origin_shard_id);
        let mut out = self.header.encode(FileKind::Rowset).to_vec();
        for k in &self.doc_keys {
            w.push(*k, &mut out)?;
        }
        if w.count() != self.footer.count {
            return Err(FormatError::Malformed(
                "rowset count disagrees with its entries",
            ));
        }
        out.extend_from_slice(&w.finish(self.footer.rowset_id, self.footer.last_seq)?);
        Ok(out)
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let header = FileHeader::decode(buf, FileKind::Rowset)?;
        check_derived_header(&header)?;
        if buf.len() < FileHeader::LEN + RowsetFooter::LEN {
            return Err(FormatError::Truncated {
                needed: FileHeader::LEN + RowsetFooter::LEN,
                available: buf.len(),
            });
        }
        let entries = &buf[FileHeader::LEN..buf.len() - RowsetFooter::LEN];
        let mut v = RowsetVerifier::new(header.first_seq, header.origin_shard_id);
        v.feed(entries)?;
        let footer = v.finish(buf)?;
        let doc_keys = entries
            .as_chunks::<{ DocKey::ENCODED_LEN }>()
            .0
            .iter()
            .map(|c| DocKey::decode(c))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            header,
            footer,
            doc_keys,
        })
    }
}

/// Derived files are not Packs: their header's `pack_id` and codec are 0.
pub(crate) fn check_derived_header(h: &FileHeader) -> Result<(), FormatError> {
    if h.pack_id != 0 || h.block_codec != 0 {
        return Err(FormatError::Malformed(
            "a derived file's header names a pack_id or codec",
        ));
    }
    Ok(())
}

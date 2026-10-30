//! A visibility generation's run: the put_seqs of excluded DocKeys of one Shard (the header's
//! origin), sorted. Layout (`PDST`): `FileHeader | blocks | directory | IndexFooter` (see
//! [`crate::index`]; rowset fields 0, `block_size` keys per block, `entry_count` keys).
//!
//! A block is up to `block_size` put_seqs as LEB128 `u64`s, the first absolute and the rest
//! gaps of at least 1; every block but the last is full. The directory, resident while a run
//! is read, is `block_count u32 | (first u64 | last u64 | count u32 | len u32 | crc32c u32)*`,
//! blocks following each other from the header's end, strictly increasing across blocks.
use crate::codec::{check_crc, put_varint64, Reader};
use crate::index::IndexFooter;
use crate::projection::behind_crc;
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};

fn bad<T>(m: &'static str) -> Result<T, FormatError> {
    Err(FormatError::Malformed(m))
}

const BLOCK_REF_LEN: usize = 28;
/// A put_seq takes 1 to 10 bytes.
const KEY_MAX: usize = 10;

/// One block as the directory lists it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TombstoneBlockRef {
    pub first: u64,
    pub last: u64,
    pub count: u32,
    pub offset: u64,
    pub len: u32,
    pub crc: u32,
}

/// The resident block directory of a run.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TombstoneDirectory {
    pub blocks: Vec<TombstoneBlockRef>,
}

impl TombstoneDirectory {
    pub fn decode(dir: &[u8], footer: &IndexFooter) -> Result<Self, FormatError> {
        if dir.len() != footer.dir_len as usize {
            return bad("tombstone directory length disagrees with the footer");
        }
        check_crc(dir, footer.dir_crc)?;
        Self::decode_checked(dir, footer).map_err(behind_crc)
    }

    fn decode_checked(dir: &[u8], footer: &IndexFooter) -> Result<Self, FormatError> {
        let mut r = Reader::new(dir);
        let n = r.u32()? as usize;
        let mut blocks: Vec<TombstoneBlockRef> =
            Vec::with_capacity(n.min(r.remaining() / BLOCK_REF_LEN));
        let (mut offset, mut keys) = (FileHeader::LEN as u64, 0u64);
        for _ in 0..n {
            let b = TombstoneBlockRef {
                first: r.u64()?,
                last: r.u64()?,
                count: r.u32()?,
                offset,
                len: r.u32()?,
                crc: r.u32()?,
            };
            let ordered = match blocks.last() {
                None => true,
                Some(p) => p.count == footer.block_size && p.last < b.first,
            };
            let span = b.last - b.first.min(b.last);
            let len_ok =
                (b.count as usize..=b.count as usize * KEY_MAX).contains(&(b.len as usize));
            if !ordered
                || b.count == 0
                || b.count > footer.block_size
                || b.first > b.last
                || span < u64::from(b.count) - 1
                || !len_ok
            {
                return bad("tombstone blocks out of order or size");
            }
            offset += u64::from(b.len);
            keys += u64::from(b.count);
            blocks.push(b);
        }
        r.finish()?;
        if offset != footer.dir_offset || keys != footer.entry_count {
            return bad("tombstone blocks disagree with the footer");
        }
        Ok(Self { blocks })
    }

    /// The blocks that can hold a put_seq in `[lo, hi]`.
    pub fn overlapping(&self, lo: u64, hi: u64) -> &[TombstoneBlockRef] {
        let start = self.blocks.partition_point(|b| b.last < lo);
        let end = self.blocks.partition_point(|b| b.first <= hi);
        &self.blocks[start..end.max(start)]
    }

    pub fn heap_bytes(&self) -> usize {
        self.blocks.capacity() * std::mem::size_of::<TombstoneBlockRef>()
    }
}

/// Decodes one block's put_seqs.
pub fn decode_tombstone_block(
    bytes: &[u8],
    block: &TombstoneBlockRef,
) -> Result<Vec<u64>, FormatError> {
    if bytes.len() != block.len as usize {
        return bad("tombstone block length disagrees with the directory");
    }
    check_crc(bytes, block.crc)?;
    decode_block_checked(bytes, block).map_err(behind_crc)
}

fn decode_block_checked(bytes: &[u8], block: &TombstoneBlockRef) -> Result<Vec<u64>, FormatError> {
    let mut r = Reader::new(bytes);
    let mut out = Vec::with_capacity(block.count as usize);
    let mut prev: Option<u64> = None;
    for _ in 0..block.count {
        let v = r.varint64()?;
        let seq = match prev {
            None => v,
            Some(_) if v == 0 => return bad("tombstone gap of zero"),
            Some(p) => p
                .checked_add(v)
                .ok_or(FormatError::Malformed("tombstone put_seq overflows"))?,
        };
        out.push(seq);
        prev = Some(seq);
    }
    r.finish()?;
    if out.first() != Some(&block.first) || prev != Some(block.last) {
        return bad("tombstone block disagrees with the directory");
    }
    Ok(out)
}

/// Streams a run: the header, then blocks as put_seqs arrive strictly increasing, then
/// [`TombstoneWriter::finish`]'s directory and footer. It holds one block and the directory,
/// and decodes every block, the directory and the footer before handing them out (F9).
pub struct TombstoneWriter {
    header: FileHeader,
    footer: IndexFooter,
    block: Vec<u8>,
    count: u32,
    first: Option<u64>,
    prev: Option<u64>,
    dir: Vec<u8>,
    blocks: u32,
    end: u64,
}

impl TombstoneWriter {
    /// `block_size` put_seqs per block.
    pub fn new(header: FileHeader, block_size: u32) -> Result<Self, FormatError> {
        check_derived_header(&header)?;
        if block_size == 0 || block_size > crate::limits::MAX_INDEX_BLOCK_ENTRIES {
            return bad("tombstone block size out of range");
        }
        Ok(Self {
            header,
            footer: IndexFooter {
                block_size,
                ..Default::default()
            },
            block: Vec::new(),
            count: 0,
            first: None,
            prev: None,
            dir: Vec::new(),
            blocks: 0,
            end: FileHeader::LEN as u64,
        })
    }

    pub fn header_bytes(&self) -> [u8; FileHeader::LEN] {
        self.header.encode(FileKind::Tombstones)
    }

    /// Adds the next put_seq; a filled block is appended to `out`. A refused one changes
    /// nothing.
    pub fn push(&mut self, put_seq: u64, out: &mut Vec<u8>) -> Result<(), FormatError> {
        let gap = match self.prev {
            Some(p) if p >= put_seq => return bad("tombstones not strictly increasing"),
            Some(p) if self.count > 0 => put_seq - p,
            _ => put_seq,
        };
        put_varint64(&mut self.block, gap);
        self.first.get_or_insert(put_seq);
        self.prev = Some(put_seq);
        self.count += 1;
        self.footer.entry_count += 1;
        if self.count == self.footer.block_size {
            self.close_block(out)?;
        }
        Ok(())
    }

    fn close_block(&mut self, out: &mut Vec<u8>) -> Result<(), FormatError> {
        let Some(first) = self.first.take() else {
            return Ok(());
        };
        let b = TombstoneBlockRef {
            first,
            last: self.prev.expect("a block holds a key"),
            count: self.count,
            offset: self.end,
            len: self.block.len() as u32,
            crc: crc32c::crc32c(&self.block),
        };
        decode_tombstone_block(&self.block, &b)?;
        for v in [b.first, b.last] {
            self.dir.extend_from_slice(&v.to_le_bytes());
        }
        for v in [b.count, b.len, b.crc] {
            self.dir.extend_from_slice(&v.to_le_bytes());
        }
        out.extend_from_slice(&self.block);
        self.end += self.block.len() as u64;
        self.block.clear();
        self.count = 0;
        self.blocks += 1;
        Ok(())
    }

    /// Bytes held: the open block and the directory.
    pub fn heap_bytes(&self) -> usize {
        self.block.capacity() + self.dir.capacity()
    }

    /// Closes the last block into `out`; returns the directory and footer, which end the file.
    pub fn finish(mut self, out: &mut Vec<u8>) -> Result<Vec<u8>, FormatError> {
        self.close_block(out)?;
        let mut d = self.blocks.to_le_bytes().to_vec();
        d.extend_from_slice(&self.dir);
        let f = &mut self.footer;
        f.pages_offset = self.end;
        f.dir_offset = self.end;
        f.dir_len =
            u32::try_from(d.len()).map_err(|_| FormatError::Malformed("directory beyond 4 GiB"))?;
        f.dir_crc = crc32c::crc32c(&d);
        let footer = f.encode();
        let file_len = self.end + u64::from(f.dir_len) + IndexFooter::LEN as u64;
        let checked = IndexFooter::decode(&footer, file_len, FileKind::Tombstones)?;
        TombstoneDirectory::decode(&d, &checked)?;
        d.extend_from_slice(&footer);
        Ok(d)
    }
}

/// A whole run in one buffer.
pub fn encode_tombstones(
    header: FileHeader,
    block_size: u32,
    put_seqs: &[u64],
) -> Result<Vec<u8>, FormatError> {
    let mut w = TombstoneWriter::new(header, block_size)?;
    let mut out = w.header_bytes().to_vec();
    for &s in put_seqs {
        w.push(s, &mut out)?;
    }
    let tail = w.finish(&mut out)?;
    out.extend_from_slice(&tail);
    crate::index::verify_index_file(&out, FileKind::Tombstones)?;
    Ok(out)
}

//! Point reads of one Revision by DocKey: the manifest's Seq ranges pick a Pack, its block
//! directory picks a block, and one block is read, verified and decompressed through the block
//! cache. A DocKey in the active log is found through the active log's sparse frame index.
use super::active::{inconsistent, read_header};
use super::cache::{allocated, HeapBytes, Lru};
use super::frames::{FrameReader, ReadError};
use super::pack::{decompress, dir_path, pack_path};
use super::{LogError, Shared};
use crate::config::BlockCodec;
use crate::fs::{Fs, FsFile};
use crate::manifest::Manifest;
use std::path::Path;
use thoth_format::{
    BlockDirectory, BlockHeader, DocKey, FormatError, InlineVector, LogRecord, PayloadEncoding,
    RecordBody,
};

/// One committed Put as `get` returns it.
#[derive(Debug, Clone, PartialEq)]
pub struct Revision {
    pub doc_key: DocKey,
    pub pk: Vec<u8>,
    pub payload_encoding: PayloadEncoding,
    pub payload: Vec<u8>,
    pub vectors: Vec<InlineVector>,
}

/// A Pack's decoded `.dir`, codec and open read handle. The handle lives and dies with the cache
/// entry, so `pack.max_open_packs` bounds the read path's file descriptors.
pub(crate) struct PackDirectory {
    codec: BlockCodec,
    dir: BlockDirectory,
    file: Box<dyn FsFile>,
}

impl HeapBytes for PackDirectory {
    /// The `.dir` entries and the handle's box. A `RealFile` owns no further heap.
    fn heap_bytes(&self) -> u64 {
        self.dir.heap_bytes() + allocated(std::mem::size_of_val(&*self.file))
    }
}

pub(crate) struct Caches {
    /// Decompressed blocks keyed by `(pack_id, block offset)`: `memory.block_cache_bytes`.
    pub blocks: Lru<(u64, u64), Vec<u8>>,
    /// Decoded `.dir` files and the Pack's codec: `memory.block_dir_cache_bytes`.
    pub dirs: Lru<u64, PackDirectory>,
}

fn corrupt(path: &Path, offset: u64, error: FormatError) -> LogError {
    LogError::Corrupt {
        path: path.to_owned(),
        offset,
        error,
    }
}

fn read_file(fs: &dyn Fs, path: &Path) -> Result<Vec<u8>, LogError> {
    let file = fs.open(path)?;
    let mut buf = vec![0u8; file.len() as usize];
    file.read_at(0, &mut buf)?;
    Ok(buf)
}

impl Shared {
    /// The Put at `doc_key`, which the PK directory named, so it is committed.
    pub(crate) fn read_revision(&self, doc_key: DocKey) -> Result<Revision, LogError> {
        let seq = doc_key.put_seq;
        self.read_put(doc_key)?
            .ok_or_else(|| inconsistent(&self.paths.segments, format!("no Pack holds Seq {seq}")))
    }

    /// The Put at a sealed or committed `doc_key`, `None` when no Pack holds it any more: no
    /// Pack's Seq range covers it, its `.dir` names no block for it, or the verified block it
    /// names skips it. Compaction drops only dead revisions, so such a DocKey is dead. Damage
    /// and I/O errors are still errors.
    pub(crate) fn read_put(&self, doc_key: DocKey) -> Result<Option<Revision>, LogError> {
        let view = self.view();
        self.read_put_by(&view, view.pin.manifest(), doc_key)
    }

    /// [`Self::read_put`] through `manifest`'s Packs, which the caller keeps pinned, so a
    /// reader holding an older pin reads the Packs it pinned. Seqs past them go to the current
    /// view.
    pub(crate) fn read_put_in(
        &self,
        manifest: &Manifest,
        doc_key: DocKey,
    ) -> Result<Option<Revision>, LogError> {
        if doc_key.put_seq > manifest.canonical_checkpoint() {
            return self.read_put(doc_key);
        }
        self.read_put_by(&self.view(), manifest, doc_key)
    }

    fn read_put_by(
        &self,
        view: &super::View,
        manifest: &Manifest,
        doc_key: DocKey,
    ) -> Result<Option<Revision>, LogError> {
        let seq = doc_key.put_seq;
        let record = if seq > manifest.canonical_checkpoint() {
            self.read_active(view, seq)?
        } else {
            let Some(pack) = manifest.pack_for(seq) else {
                return Ok(None);
            };
            match self.read_from_pack(pack.pack_id, seq)? {
                Some(r) => r,
                None => return Ok(None),
            }
        };
        match record.body {
            RecordBody::Put(p) => Ok(Some(Revision {
                doc_key,
                pk: p.pk,
                payload_encoding: p.payload_encoding,
                payload: p.payload,
                vectors: p.vectors,
            })),
            _ => Err(inconsistent(
                &self.paths.docs,
                format!("Seq {seq} named by the PK directory is not a Put"),
            )),
        }
    }

    fn read_active(&self, view: &super::View, seq: u64) -> Result<LogRecord, LogError> {
        let path = &self.paths.active;
        let start = self
            .active_index()
            .start_for(seq)
            .ok_or_else(|| inconsistent(path, format!("Seq {seq} precedes the active log")))?;
        let end = self.committed().len;
        let mut reader = FrameReader::new(&*view.active, start, end, self.index_stride as usize);
        loop {
            match reader.next_frame() {
                Ok(Some(f)) if f.record.seq == seq => return Ok(f.record),
                Ok(Some(f)) if f.record.seq < seq => {}
                Ok(_) => {
                    return Err(inconsistent(
                        path,
                        format!("Seq {seq} is not in the committed active log"),
                    ))
                }
                Err(ReadError::Fs(e)) => return Err(e.into()),
                Err(ReadError::Invalid { offset, error }) => {
                    return Err(corrupt(path, offset, error))
                }
            }
        }
    }

    /// `None` when the Pack holds no frame at `seq`.
    fn read_from_pack(&self, pack_id: u64, seq: u64) -> Result<Option<LogRecord>, LogError> {
        let fs = &*self.fs;
        let pack = pack_path(&self.paths.segments, pack_id);
        let dir = self.caches.dirs.get_or_load(&pack_id, || {
            let path = dir_path(&self.paths.segments, pack_id);
            let dir =
                BlockDirectory::decode(&read_file(fs, &path)?).map_err(|e| corrupt(&path, 0, e))?;
            let file = fs.open(&pack)?;
            let header = read_header(&*file, &pack)?;
            let codec = BlockCodec::from_id(header.block_codec).ok_or_else(|| {
                inconsistent(&pack, format!("unknown block codec {}", header.block_codec))
            })?;
            Ok::<_, LogError>(PackDirectory { codec, dir, file })
        })?;
        let Some(entry) = dir.dir.locate(seq) else {
            return Ok(None);
        };
        let block = self
            .caches
            .blocks
            .get_or_load(&(pack_id, entry.offset), || {
                let file = &dir.file;
                let mut head = [0u8; BlockHeader::LEN];
                file.read_at(entry.offset, &mut head)?;
                let block =
                    BlockHeader::decode(&head).map_err(|e| corrupt(&pack, entry.offset, e))?;
                let mut stored = vec![0u8; block.compressed_len as usize];
                file.read_at(entry.offset + BlockHeader::LEN as u64, &mut stored)?;
                block
                    .verify(&stored)
                    .map_err(|e| corrupt(&pack, entry.offset, e))?;
                let raw = decompress(dir.codec, &block, stored).ok_or_else(|| {
                    corrupt(
                        &pack,
                        entry.offset,
                        FormatError::Malformed("block does not decompress"),
                    )
                })?;
                Ok::<_, LogError>(raw)
            })?;
        find_frame(&block, seq).map_err(|e| corrupt(&pack, entry.offset, e))
    }
}

/// The frame with `seq` in a verified block, `None` if the block skips it. Frames are `len u32 | len_crc u32 | crc u32 | tag
/// u8 | seq u64 | body` with `len` counting `tag..body`, so frames are skipped by length and
/// only the match is decoded (and its CRCs checked again).
fn find_frame(block: &[u8], seq: u64) -> Result<Option<LogRecord>, FormatError> {
    const SEQ_AT: usize = 13;
    let mut pos = 0;
    while let Some(head) = block.get(pos..pos + SEQ_AT + 8) {
        let len = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
        let at = u64::from_le_bytes(head[SEQ_AT..].try_into().unwrap());
        if at == seq {
            return LogRecord::decode(&block[pos..]).map(|(r, _)| Some(r));
        }
        if at > seq {
            break;
        }
        pos += thoth_format::limits::FRAME_HEADER_BYTES + len;
    }
    Ok(None)
}

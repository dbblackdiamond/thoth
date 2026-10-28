//! Point reads of one Revision by DocKey: the manifest's Seq ranges pick a Pack, its block
//! directory picks a block, and one block is read, verified and decompressed through the block
//! cache. A DocKey in the active log is found through the active log's sparse frame index.
use super::active::{inconsistent, read_header};
use super::cache::{allocated, HeapBytes, Lru};
use super::frames::{FrameReader, ReadError};
use super::pack::{decompress, dir_path, pack_path};
use super::{LogError, Shared};
use crate::config::{BlockCodec, EngineConfig, Pool};
use crate::fs::{Fs, FsFile};
use crate::manifest::Manifest;
use crate::telemetry::POOL_BYTES;
use std::path::Path;
use thoth_format::{
    BlockDirectory, BlockHeader, DocKey, FieldIndex, FormatError, InlineVector, LogRecord,
    PayloadEncoding, RecordBody, VectorIndex,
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

/// A Pack's decoded `.dir` and codec.
pub(crate) struct PackDirectory {
    codec: BlockCodec,
    dir: BlockDirectory,
}

impl HeapBytes for PackDirectory {
    fn heap_bytes(&self) -> u64 {
        self.dir.heap_bytes()
    }
}

/// A verified Projection's index, cached for positioned row reads.
pub(crate) enum ProjectionIndex {
    Field(FieldIndex),
    Vector(VectorIndex),
}

impl ProjectionIndex {
    pub fn last_seq(&self) -> u64 {
        match self {
            ProjectionIndex::Field(i) => i.last_seq,
            ProjectionIndex::Vector(i) => i.last_seq,
        }
    }

    pub fn file_len(&self) -> u64 {
        match self {
            ProjectionIndex::Field(i) => i.file_len(),
            ProjectionIndex::Vector(i) => i.file_len(),
        }
    }
}

impl HeapBytes for Box<ProjectionIndex> {
    /// The box and each buffer the index holds.
    fn heap_bytes(&self) -> u64 {
        let buffers: u64 = match &**self {
            ProjectionIndex::Field(i) => i.heap_buffers().into_iter().map(allocated).sum(),
            ProjectionIndex::Vector(i) => i.heap_buffers().into_iter().map(allocated).sum(),
        };
        allocated(std::mem::size_of::<ProjectionIndex>()) + buffers
    }
}

/// Keys the Projection cache: `(cache tag, chunk first_seq, kind << 16 | field id)`, kind 0
/// for a field Projection and 1 for a vector one.
pub(crate) type ProjectionKey = (u64, u64, u64);

impl HeapBytes for Box<dyn FsFile> {
    /// The handle's box. A `RealFile` owns no further heap.
    fn heap_bytes(&self) -> u64 {
        allocated(std::mem::size_of_val(&**self))
    }
}

/// One per Engine, shared by its Shards. Keys lead with the reading Shard's cache tag, unique per
/// open Shard, since every Shard numbers its Packs alike.
pub(crate) struct Caches {
    /// Decompressed blocks keyed by `(cache tag, pack_id, block offset)`:
    /// `memory.block_cache_bytes`.
    blocks: Lru<(u64, u64, u64), Vec<u8>>,
    /// Decoded `.dir` files and the Pack's codec, keyed by `(cache tag, pack_id)`:
    /// `memory.block_dir_cache_bytes`.
    dirs: Lru<(u64, u64), PackDirectory>,
    /// Open Pack read handles, keyed by `(cache tag, pack_id)`: at most `pack.max_open_packs`,
    /// the read path's file descriptors. Only block and `.dir` misses need one, so the cap never
    /// limits how many Packs' blocks stay cached. Bounded by count, outside the pools: each
    /// costs [`Lru::ENTRY_BYTES`] and its box.
    handles: Lru<(u64, u64), Box<dyn FsFile>>,
    /// Verified Projection indexes for positioned row reads: `memory.projection_cache_bytes`.
    pub projections: Lru<ProjectionKey, Box<ProjectionIndex>>,
}

impl Caches {
    /// Creates the pools' gauges, so call it in the Engine's telemetry scope.
    pub fn new(config: &EngineConfig) -> Self {
        Self {
            blocks: Lru::new(
                config.memory.block_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::BlockCache.name()),
            ),
            dirs: Lru::new(
                config.memory.block_dir_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::BlockDirCache.name()),
            ),
            handles: Lru::with_max_entries(
                u64::MAX,
                config.pack.max_open_packs as usize,
                ::metrics::Gauge::noop(),
            ),
            projections: Lru::new(
                config.memory.projection_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::ProjectionCache.name()),
            ),
        }
    }

    /// Drops a closing Shard's entries, closing its cached Pack handles.
    pub fn release(&self, tag: u64) {
        self.blocks.retain(|k| k.0 != tag);
        self.dirs.retain(|k| k.0 != tag);
        self.handles.retain(|k| k.0 != tag);
        self.projections.retain(|k| k.0 != tag);
    }

    /// Drops one Shard's entries for `pack_ids`, closing their handles, so a replaced Pack's
    /// file is freed once GC deletes it.
    pub fn evict_packs(&self, tag: u64, pack_ids: &[u64]) {
        let gone = |t: u64, pack_id: u64| t == tag && pack_ids.contains(&pack_id);
        self.blocks.retain(|k| !gone(k.0, k.1));
        self.dirs.retain(|k| !gone(k.0, k.1));
        self.handles.retain(|k| !gone(k.0, k.1));
    }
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
        // Held through read_from_pack: P6 and CC8's final eviction of replaced Packs rely on it.
        let view = self.view();
        let manifest: &Manifest = view.pin.manifest();
        let record = if seq > manifest.canonical_checkpoint() {
            self.read_active(&view, seq)?
        } else {
            let pack = manifest.pack_for(seq).ok_or_else(|| {
                inconsistent(&self.paths.segments, format!("no Pack holds Seq {seq}"))
            })?;
            self.read_from_pack(pack.pack_id, seq)?
        };
        match record.body {
            RecordBody::Put(p) => Ok(Revision {
                doc_key,
                pk: p.pk,
                payload_encoding: p.payload_encoding,
                payload: p.payload,
                vectors: p.vectors,
            }),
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

    fn read_from_pack(&self, pack_id: u64, seq: u64) -> Result<LogRecord, LogError> {
        let fs = &*self.fs;
        let pack = pack_path(&self.paths.segments, pack_id);
        let caches = &self.engine.caches;
        let key = (self.cache_tag, pack_id);
        let handle = || {
            caches
                .handles
                .get_or_load(&key, || Ok::<_, LogError>(fs.open(&pack)?))
        };
        let dir = caches.dirs.get_or_load(&key, || {
            let path = dir_path(&self.paths.segments, pack_id);
            let dir =
                BlockDirectory::decode(&read_file(fs, &path)?).map_err(|e| corrupt(&path, 0, e))?;
            let header = read_header(&**handle()?, &pack)?;
            let codec = BlockCodec::from_id(header.block_codec).ok_or_else(|| {
                inconsistent(&pack, format!("unknown block codec {}", header.block_codec))
            })?;
            Ok::<_, LogError>(PackDirectory { codec, dir })
        })?;
        let entry = dir
            .dir
            .locate(seq)
            .ok_or_else(|| inconsistent(&pack, format!("no block holds Seq {seq}")))?;
        let block = caches
            .blocks
            .get_or_load(&(self.cache_tag, pack_id, entry.offset), || {
                let file = handle()?;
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

/// The frame with `seq` in a verified block. Frames are `len u32 | len_crc u32 | crc u32 | tag
/// u8 | seq u64 | body` with `len` counting `tag..body`, so frames are skipped by length and
/// only the match is decoded (and its CRCs checked again).
fn find_frame(block: &[u8], seq: u64) -> Result<LogRecord, FormatError> {
    const SEQ_AT: usize = 13;
    let mut pos = 0;
    while let Some(head) = block.get(pos..pos + SEQ_AT + 8) {
        let len = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
        let at = u64::from_le_bytes(head[SEQ_AT..].try_into().unwrap());
        if at == seq {
            return LogRecord::decode(&block[pos..]).map(|(r, _)| r);
        }
        if at > seq {
            break;
        }
        pos += thoth_format::limits::FRAME_HEADER_BYTES + len;
    }
    Err(FormatError::Malformed("the block does not hold the Seq"))
}

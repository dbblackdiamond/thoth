//! Point reads of one Revision by DocKey: the manifest's Seq ranges pick a Pack, its block
//! directory picks a block, and one block is read, verified and decompressed through the block
//! cache (`get` and rerank read only the Put's frame of a block with a frame table:
//! [`table_frame`]). A DocKey in the active log is found through the active log's sparse frame
//! index.
use super::active::{inconsistent, read_header};
use super::cache::{allocated, HeapBytes, Lru};
use super::frames::{FrameReader, ReadError};
use super::pack::{
    decompress, dir_path, frames_read_len, pack_path, read_dir, read_frames, Layout,
};
use super::{LogError, Shared};
use crate::config::{EngineConfig, Pool};
use crate::fs::FsFile;
use crate::manifest::Manifest;
use crate::telemetry::POOL_BYTES;
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;
use thoth_format::limits::{
    BLOCK_TARGET_MAX_BYTES, FRAME_HEADER_BYTES, MAX_BLOCK_BYTES, MAX_FRAME_BYTES,
};
use thoth_format::{
    peek_frame_head, whole_frames, BlockDirectory, BlockHeader, DocKey, FieldIndex, FormatError,
    FrameSlot, InlineVector, LogRecord, PayloadEncoding, PutHead, PutRef, RecordBody, RecordKind,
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

/// One Pack's directory, read handle and frame tables, taken from the caches once for a run of
/// reads ([`Shared::read_field_in`]) and reused while they stay in that Pack, and the frames
/// the run read, cached together by [`PackMemo::flush`]: rerank's 32,000 candidates at top_k
/// 1000 took six cache locks each, and threads queued on them (thoth-ng-7wq9). Holds only
/// while the run's reads do: no read after it is served from it.
#[derive(Default)]
pub(crate) struct PackMemo {
    pack_id: Option<u64>,
    dir: Option<Arc<PackDirectory>>,
    handle: Option<Arc<Box<dyn FsFile>>>,
    tables: Option<Arc<Vec<FrameSlot>>>,
    frames: Vec<(BlockKey, Arc<Vec<u8>>)>,
    /// The frames' bytes, flushed at a large block's worth (256 KiB): held uncharged until
    /// cached, as a block read's buffer is.
    pending: usize,
}

impl PackMemo {
    /// The memo of `pack_id`, its Pack's part emptied if it held another Pack's.
    fn of(&mut self, pack_id: u64) -> &mut Self {
        if self.pack_id != Some(pack_id) {
            (self.pack_id, self.dir, self.handle, self.tables) = (Some(pack_id), None, None, None);
        }
        self
    }

    /// Caches the frames read since the last flush, under one lock.
    pub(crate) fn flush(&mut self, shared: &Shared) {
        if !self.frames.is_empty() {
            (shared.engine.caches.blocks).put_all(self.frames.drain(..));
        }
        self.pending = 0;
    }

    fn cache(&mut self, shared: &Shared, key: BlockKey, frame: Arc<Vec<u8>>) {
        self.pending += frame.len();
        self.frames.push((key, frame));
        if self.pending >= BLOCK_TARGET_MAX_BYTES {
            self.flush(shared);
        }
    }
}

/// A Pack's decoded `.dir`, its layout and where its body ends (the footer's offset).
pub(crate) struct PackDirectory {
    layout: Layout,
    end: u64,
    dir: BlockDirectory,
}

impl PackDirectory {
    fn load(file: &dyn FsFile, pack: &Path, dir: BlockDirectory) -> Result<Self, LogError> {
        let layout = Layout::of(&read_header(file, pack)?, pack)?;
        let end = file
            .len()
            .saturating_sub(thoth_format::SealFooter::LEN as u64);
        Ok(Self { layout, end, dir })
    }

    /// The entry of the block holding `seq`, its offset, and where a read of it stops: the next
    /// block listed, or the footer. Unlisted blocks between them hold no Put.
    fn locate(&self, seq: u64) -> Option<(usize, u64, u64)> {
        let i = self.dir.position(seq)?;
        let entries = &self.dir.entries;
        let offset = entries[i].offset;
        let next = entries[entries.partition_point(|e| e.offset <= offset)..].first();
        Some((i, offset, next.map_or(self.end, |e| e.offset)))
    }

    /// Block `i`'s slots among the Pack's frame tables, in file order.
    fn slots(&self, i: usize) -> std::ops::Range<usize> {
        let entries = &self.dir.entries;
        let start = i.checked_sub(1).map_or(0, |p| entries[p].frames_end);
        start as usize..entries[i].frames_end as usize
    }

    /// Whether block `i` has a frame table: an unblocked Pack's or a blocked Pack's raw block,
    /// unless a Put of it overflowed a slot.
    fn has_frames(&self, i: usize) -> bool {
        self.dir.frames_at(i).1 > 0
    }
}

impl HeapBytes for PackDirectory {
    fn heap_bytes(&self) -> u64 {
        self.dir.heap_bytes()
    }
}

/// A verified field Projection's index, cached for positioned row reads.
pub(crate) type ProjectionIndex = FieldIndex;

impl HeapBytes for Box<ProjectionIndex> {
    /// The box and each buffer the index holds.
    fn heap_bytes(&self) -> u64 {
        let buffers: u64 = self.heap_buffers().into_iter().map(allocated).sum();
        allocated(std::mem::size_of::<ProjectionIndex>()) + buffers
    }
}

/// Keys the Projection cache: `(cache tag, chunk first_seq, generation << 17 | field id)`.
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
    /// Each Pack's verified frame tables, all its blocks' in one entry (so the flat entry
    /// charge spreads over the Pack), keyed by `(cache tag, pack_id)`:
    /// `memory.frame_table_cache_bytes`.
    frame_tables: Lru<(u64, u64), Vec<FrameSlot>>,
    /// Open Pack read handles, keyed by `(cache tag, pack_id)`, and `.dir` handles for frame
    /// table reads, keyed by `(cache tag, pack_id | DIR_HANDLE)`: at most `pack.max_open_packs`
    /// together, the read path's file descriptors. Only block, frame and `.dir` misses need one,
    /// so the cap never limits how many Packs' blocks stay cached. Bounded by count, outside the pools: each
    /// costs [`Lru::ENTRY_BYTES`] and its box.
    handles: Lru<(u64, u64), Box<dyn FsFile>>,
    /// Open index file handles, keyed by `(cache tag, path in the Shard)`: their own
    /// `pack.max_open_packs`, so a search sweeping more Segments than that never evicts the
    /// Pack handles gets hold, nor gets a search's. Bounded and charged as `handles` are.
    pub index_handles: Lru<(u64, String), Box<dyn FsFile>>,
    /// Verified Projection indexes for positioned row reads: `memory.projection_cache_bytes`.
    pub projections: Lru<ProjectionKey, Box<ProjectionIndex>>,
    /// Index files' roots and lexicon pages, keyed by `(cache tag, file, page)`:
    /// `memory.lexicon_cache_bytes`.
    pub lexicons: crate::search::LexiconCache,
    /// Numeric filters' matches that took many blocks to read, keyed by
    /// `(cache tag, file and bounds, u32::MAX - 1)`: `memory.filter_cache_bytes` (B7).
    pub filters: crate::search::LexiconCache,
    /// Vector Index definitions' Codebooks, keyed by `(Collection hash, definition id,
    /// version)`, so the Shards of a Collection on this Engine share one copy of a version
    /// (ADR 0015), each hit checked against its Collection and its manifest's CRC;
    /// LRU-evicted, not released with a Shard: `memory.ann_cache_bytes`.
    pub codebooks: Lru<(u64, u64, u64), thoth_format::Codebook>,
    /// Whole IVF lists files verified at load, keyed by `(cache tag, lists path)`, admitted
    /// into free room only and released when GC drops the file or the Shard closes:
    /// `memory.ann_resident_bytes` (ADR-0011).
    pub resident_lists: Lru<(u64, String), crate::vector::ResidentLists>,
    /// Whether a background thread is loading a lists file into `resident_lists`: one at a
    /// time per Engine, its file charged to the pool while it reads ([`Lru::reserve`]).
    pub resident_loading: std::sync::atomic::AtomicBool,
    /// Each visibility run file's put_seqs, keyed by `(cache tag, run id)`:
    /// `memory.query_bytes`, beside what filters, text cursors and vector searches [`Lru::hold`] while
    /// they run.
    pub exclusions: Lru<(u64, u64), super::view::Excluded>,
}

/// The Codebook cache's key for a Collection: a hash of `(tenant, Collection)`, so its Shards
/// share one entry per version (ADR 0015). A reader checks the owner of what it finds.
pub(crate) fn collection_key(tenant_id: u64, collection_id: u128) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (tenant_id, collection_id).hash(&mut h);
    h.finish()
}

impl Caches {
    /// Creates the pools' gauges, so call it in the Engine's telemetry scope.
    pub fn new(config: &EngineConfig) -> Self {
        Self {
            blocks: Lru::new(
                config.memory.block_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::BlockCache.name()),
            )
            .counted(Pool::BlockCache),
            dirs: Lru::new(
                config.memory.block_dir_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::BlockDirCache.name()),
            )
            .counted(Pool::BlockDirCache),
            frame_tables: Lru::new(
                config.memory.frame_table_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::FrameTableCache.name()),
            )
            .counted(Pool::FrameTableCache),
            handles: Lru::with_max_entries(
                u64::MAX,
                config.pack.max_open_packs as usize,
                ::metrics::Gauge::noop(),
            ),
            index_handles: Lru::with_max_entries(
                u64::MAX,
                config.pack.max_open_packs as usize,
                ::metrics::Gauge::noop(),
            ),
            projections: Lru::new(
                config.memory.projection_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::ProjectionCache.name()),
            )
            .counted(Pool::ProjectionCache),
            lexicons: Lru::new(
                config.memory.lexicon_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::LexiconCache.name()),
            )
            .counted(Pool::LexiconCache),
            filters: Lru::new(
                config.memory.filter_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::FilterCache.name()),
            )
            .counted(Pool::FilterCache),
            codebooks: Lru::new(
                config.memory.ann_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::AnnCache.name()),
            )
            .counted(Pool::AnnCache),
            resident_lists: Lru::new(
                config.memory.ann_resident_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::AnnResident.name()),
            )
            .counted(Pool::AnnResident),
            resident_loading: std::sync::atomic::AtomicBool::new(false),
            exclusions: Lru::new(
                config.memory.query_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::Query.name()),
            )
            .counted(Pool::Query)
            .by_kind(),
        }
    }

    /// Drops the Codebooks of `(tenant, Collection)`: a Shard of it closes, so the next open
    /// reads and verifies them again (the Collection's other Shards read them back once).
    pub fn release_codebooks(&self, tenant_id: u64, collection_id: u128) {
        let key = collection_key(tenant_id, collection_id);
        self.codebooks.retain(|k| k.0 != key);
    }

    /// Drops a closing Shard's entries, closing its cached Pack handles.
    pub fn release(&self, tag: u64) {
        self.blocks.retain(|k| k.0 != tag);
        self.dirs.retain(|k| k.0 != tag);
        self.frame_tables.retain(|k| k.0 != tag);
        self.handles.retain(|k| k.0 != tag);
        self.index_handles.retain(|k| k.0 != tag);
        self.projections.retain(|k| k.0 != tag);
        self.lexicons.retain(|k| k.0 != tag);
        self.filters.retain(|k| k.0 != tag);
        self.resident_lists.retain(|k| k.0 != tag);
        self.exclusions.retain(|k| k.0 != tag);
    }

    /// Drops one Shard's resident lists and index file handles whose file `live` no longer
    /// names, after GC removed the files no root reaches, so a merged-away or rebuilt Segment's
    /// lists free their room and no handle keeps a deleted file open.
    pub fn release_files(&self, tag: u64, live: impl Fn(&str) -> bool) {
        self.resident_lists.retain(|k| k.0 != tag || live(&k.1));
        self.index_handles.retain(|k| k.0 != tag || live(&k.1));
    }

    /// Drops one Shard's entries for `pack_ids`, closing their handles, so a replaced Pack's
    /// file is freed once GC deletes it.
    pub fn evict_packs(&self, tag: u64, pack_ids: &[u64]) {
        let gone = |t: u64, pack_id: u64| t == tag && pack_ids.contains(&pack_id);
        self.blocks.retain(|k| !gone(k.0, k.1));
        self.dirs.retain(|k| !gone(k.0, k.1));
        self.frame_tables.retain(|k| !gone(k.0, k.1));
        self.handles.retain(|k| !gone(k.0, k.1 & !DIR_HANDLE));
    }
}

fn corrupt(path: &Path, offset: u64, error: FormatError) -> LogError {
    LogError::Corrupt {
        path: path.to_owned(),
        offset,
        error,
    }
}

/// Set on a `handles` key's pack_id to name the Pack's `.dir` handle, which rerank reads frame
/// tables through: pack_ids stay below 2^63.
const DIR_HANDLE: u64 = 1 << 63;

impl Shared {
    /// The Current revision of `pk`: the Put at `found`, which the PK directory named for it. If
    /// no Pack holds that Put any more, a compaction published since the lookup dropped it, as
    /// it does only once its key was deleted or written again (CC4): `pk` is looked up again,
    /// and the get answers as of then (thoth-ng-6xc9.97). A key still naming a Put no Pack
    /// holds is `Inconsistent`.
    pub(crate) fn read_current(
        &self,
        pk: &[u8],
        mut found: Option<DocKey>,
    ) -> Result<Option<Revision>, LogError> {
        while let Some(doc_key) = found {
            if let Some(revision) = self.read_put(doc_key)? {
                return Ok(Some(revision));
            }
            let again = self.pk.get(pk)?;
            if again == found {
                let seq = doc_key.put_seq;
                return Err(inconsistent(
                    &self.paths.segments,
                    format!("no Pack holds Seq {seq}"),
                ));
            }
            found = again;
        }
        Ok(None)
    }

    /// The Put at a sealed or committed `doc_key`, `None` when no Pack holds it any more: no
    /// Pack's Seq range covers it, its `.dir` names no block for it, or the verified block it
    /// names skips it. Compaction drops only dead revisions, so such a DocKey is dead. Damage
    /// and I/O errors are still errors. A Pack's Put is read as [`Self::read_frame_in`] reads
    /// it: only its frame where it can, cached on its own.
    pub(crate) fn read_put(&self, doc_key: DocKey) -> Result<Option<Revision>, LogError> {
        let seq = doc_key.put_seq;
        // Held through read_from_pack: P6 and CC8's final eviction of replaced Packs rely on it.
        let view = self.view();
        let manifest: &Manifest = view.pin.manifest();
        let sealing = view.sealing.as_deref().filter(|s| seq <= s.last_seq);
        let record = if seq > manifest.canonical_checkpoint() {
            Some(match sealing {
                // Its Pack is not in this view's manifest yet: the sealing log holds the Seq.
                Some(s) => {
                    let start = s.index.start_for(seq).ok_or_else(|| {
                        inconsistent(&self.paths.sealing, format!("Seq {seq} precedes the log"))
                    })?;
                    read_log(
                        &*s.file,
                        &self.paths.sealing,
                        start,
                        s.len,
                        self.index_stride,
                        seq,
                    )?
                }
                None => self.read_active(&view, seq)?,
            })
        } else {
            match manifest.pack_for(seq) {
                // A get reads the frame alone as rerank does (thoth-ng-122): one wanted Put
                // per 64-256 KiB block, so the block read was ~14x the bytes.
                Some(pack) => self.read_from_pack(pack.pack_id, seq, true, true)?,
                None => None,
            }
        };
        record
            .map(|r| put_of(doc_key, r, &self.paths.docs))
            .transpose()
    }

    /// [`Self::read_put`] through `manifest`'s Packs, which the caller keeps pinned, so a
    /// reader holding an older pin reads the Packs it pinned. A Pack the readers' view no
    /// longer lists (a compaction input) is read without the caches, as replays read, so CC8's
    /// final eviction holds. A put_seq past `manifest`'s Packs is `None`: it is in no Pack of
    /// the pin, so it is not current as of it.
    pub(crate) fn read_put_in(
        &self,
        manifest: &Manifest,
        doc_key: DocKey,
    ) -> Result<Option<Revision>, LogError> {
        self.read_pinned(manifest, doc_key, None)
    }

    /// [`Self::read_put_in`] of each of `keys`, ascending, handed to `visit` in turn: the Puts
    /// of one block share one directory and block lookup. Per Put, the lookups, locks and
    /// paths cost an exact scan most of its ~5 µs a Put (thoth-ng-swv). Each is checked as a
    /// decode checks it but read in place ([`PutRef`]): its payload is neither copied nor its
    /// vectors widened (thoth-ng-e6m).
    pub(crate) fn read_puts_in<E: From<LogError>>(
        &self,
        manifest: &Manifest,
        keys: impl IntoIterator<Item = DocKey>,
        mut visit: impl FnMut(DocKey, Option<PutRef<'_>>) -> Result<(), E>,
    ) -> Result<(), E> {
        // The last key's Pack (path, directory) if the readers' view listed it, and block.
        let mut pack: Option<(u64, std::path::PathBuf, Arc<PackDirectory>)> = None;
        let mut block: Option<(u64, Arc<Vec<u8>>)> = None;
        // Where the last key's frame starts in `block`: keys ascend, so the next is not before
        // it, and a block's frames are walked once, not once per key.
        let mut from = 0;
        for key in keys {
            let seq = key.put_seq;
            let Some(id) = manifest.pack_for(seq).map(|p| p.pack_id) else {
                visit(key, None)?;
                continue;
            };
            // As read_pinned: only a Pack the readers' view lists is read through the caches,
            // and the view is held through the load.
            let listed = |v: &super::View| v.pin.manifest().packs.iter().any(|q| q.pack_id == id);
            if pack.as_ref().is_none_or(|h| h.0 != id) {
                (pack, block) = (None, None);
                let view = self.view();
                if listed(&view) {
                    let path = pack_path(&self.paths.segments, id);
                    let dir = self.cached_dir(id, &path)?;
                    pack = Some((id, path, dir));
                }
            }
            // The block (or an uncached copy of it) holding `seq`, and its offset.
            let owned;
            let found = match &pack {
                None => {
                    owned = self.uncached_bytes(id, seq, None)?;
                    owned.as_ref().map(|(b, at)| (&b[..], *at, 0))
                }
                Some((_, path, dir)) => match dir.locate(seq) {
                    None => None,
                    Some((_, offset, until)) => {
                        if block.as_ref().is_none_or(|b| b.0 != offset) {
                            let view = self.view();
                            block = None;
                            if listed(&view) {
                                let caches = &self.engine.caches;
                                let handle =
                                    caches.handles.get_or_load(&(self.cache_tag, id), || {
                                        Ok::<_, LogError>(self.fs.open(path)?)
                                    })?;
                                let load =
                                    || read_block(&**handle, path, dir.layout, offset, until);
                                let b = caches
                                    .blocks
                                    .get_or_load(&(self.cache_tag, id, offset), load)?;
                                (block, from) = (Some((offset, b)), 0);
                            }
                        }
                        match &block {
                            Some((_, b)) => Some((&b[..], offset, from)),
                            None => {
                                owned = self.uncached_bytes(id, seq, None)?;
                                owned.as_ref().map(|(b, at)| (&b[..], *at, 0))
                            }
                        }
                    }
                },
            };
            // A miss past `from` is looked for from the block's start: keys out of order still
            // find their frames.
            let find = |b, start| frame_at(b, start, seq).or_else(|| frame_at(b, 0, seq));
            let frame = found.and_then(|(b, at, start)| Some((b, find(b, start)?, at)));
            let put = match frame {
                None => None,
                Some((b, pos, at)) => {
                    // Kept for a cached block only: any other is replaced before its next use.
                    from = pos;
                    match PutRef::decode(&b[pos..]) {
                        Ok(Some((_, put))) => Some(put),
                        Ok(None) => Err(not_a_put(&self.paths.docs, seq))?,
                        Err(e) => Err(corrupt(&pack_path(&self.paths.segments, id), at, e))?,
                    }
                }
            };
            visit(key, put)?;
        }
        Ok(())
    }

    /// Pack `pack_id`'s directory, through the cache.
    fn cached_dir(&self, pack_id: u64, pack: &Path) -> Result<Arc<PackDirectory>, LogError> {
        let (fs, caches, key) = (&*self.fs, &self.engine.caches, (self.cache_tag, pack_id));
        let dir_path = dir_path(&self.paths.segments, pack_id);
        caches.dirs.get_or_load(&key, || {
            let dir = read_dir(&*fs.open(&dir_path)?, &dir_path)?;
            let handle = caches
                .handles
                .get_or_load(&key, || Ok::<_, LogError>(fs.open(pack)?))?;
            PackDirectory::load(&**handle, pack, dir)
        })
    }

    /// [`Self::read_put_in`] for one of many scattered Puts (rerank): from a block with a frame
    /// table that the cache does not hold, only the Put's frame is read ([`table_frame`]) and
    /// cached on its own, keyed by its Seq with the top bit set, so it never names a block.
    pub(crate) fn read_frame_in(
        &self,
        manifest: &Manifest,
        doc_key: DocKey,
    ) -> Result<Option<Revision>, LogError> {
        self.read_pinned(manifest, doc_key, Some(Want::Whole))
    }

    /// The Put at `doc_key` in `manifest`'s Packs, its frame read alone where it can if `want`.
    fn read_pinned(
        &self,
        manifest: &Manifest,
        doc_key: DocKey,
        want: Option<Want>,
    ) -> Result<Option<Revision>, LogError> {
        let memo = &mut PackMemo::default();
        let found = self.pinned_bytes(manifest, doc_key.put_seq, want, true, memo)?;
        memo.flush(self);
        let Some(f) = found else {
            return Ok(None);
        };
        let (record, _) = LogRecord::decode(f.frame()).map_err(|e| f.corrupt(e))?;
        put_of(doc_key, record, &self.paths.docs).map(Some)
    }

    /// `doc_key`'s Primary key and inline vectors of `field_id`, read as
    /// [`Self::read_frame_in`] reads, but where it reads the frame alone, only the frame's head
    /// and the field's values, each checked by its own CRC (thoth-ng-nre.11): a candidate's
    /// other fields' rows and its payload are neither read nor checked. `cache`: false for a
    /// training sample, so a retrain's 32,768 one-off reads do not replace the block cache,
    /// whose entries the other threads' arenas then hold freed until a trim (+150-250 MB
    /// resident, thoth-ng-cge).
    pub(crate) fn read_field_in(
        &self,
        manifest: &Manifest,
        doc_key: DocKey,
        field_id: u16,
        cache: bool,
        memo: &mut PackMemo,
    ) -> Result<Option<FieldRead>, LogError> {
        let seq = doc_key.put_seq;
        let want = Some(Want::Field(field_id));
        let Some(f) = self.pinned_bytes(manifest, seq, want, cache, memo)? else {
            return Ok(None);
        };
        let frame = f.frame();
        if peek_frame_head(frame).is_none_or(|h| h.kind != RecordKind::Put) {
            return Err(not_a_put(&self.paths.docs, seq));
        }
        let read = || {
            let head = PutHead::decode(frame)?;
            let vectors = head.vectors_of(frame, field_id)?;
            Ok(FieldRead {
                pk: head.pk.to_vec(),
                vectors: vectors.iter().map(|v| v.to_inline()).collect(),
            })
        };
        read().map(Some).map_err(|e| f.corrupt(e))
    }

    /// Where the frame at `seq` lies in `manifest`'s Packs: in its block, or alone or the part
    /// of it `want` needs; `None` if no pinned Pack holds it. A Pack the readers' view no longer
    /// lists is read without the caches (CC8).
    fn pinned_bytes(
        &self,
        manifest: &Manifest,
        seq: u64,
        want: Option<Want>,
        cache: bool,
        memo: &mut PackMemo,
    ) -> Result<Option<Located>, LogError> {
        let Some(pack) = manifest.pack_for(seq) else {
            return Ok(None);
        };
        let view = self.view();
        let current = view
            .pin
            .manifest()
            .packs
            .iter()
            .any(|p| p.pack_id == pack.pack_id);
        let found = if current {
            self.pack_bytes(pack.pack_id, seq, want, cache, memo)?
        } else {
            drop(view);
            let found = self.uncached_bytes(pack.pack_id, seq, want)?;
            found.map(|(b, offset)| (Arc::new(b), offset))
        };
        let Some((bytes, offset)) = found else {
            return Ok(None);
        };
        let pack = pack_path(&self.paths.segments, pack.pack_id);
        Ok(frame_at(&bytes, 0, seq).map(|at| Located {
            bytes,
            at,
            pack,
            offset,
        }))
    }

    /// What a read of Pack `pack_id` without the caches finds `seq`'s frame in: its frame
    /// alone, or the part of it `want` needs, where its block has a table (`want` `None`: never),
    /// else its block; and the block's offset.
    fn uncached_bytes(
        &self,
        pack_id: u64,
        seq: u64,
        want: Option<Want>,
    ) -> Result<Option<(Vec<u8>, u64)>, LogError> {
        let fs = &*self.fs;
        let pack = pack_path(&self.paths.segments, pack_id);
        let path = dir_path(&self.paths.segments, pack_id);
        let dir_file = fs.open(&path)?;
        let dir = read_dir(&*dir_file, &path)?;
        let file = fs.open(&pack)?;
        let dir = PackDirectory::load(&*file, &pack, dir)?;
        let Some((i, offset, until)) = dir.locate(seq) else {
            return Ok(None);
        };
        if let Some(want) = want.filter(|_| dir.has_frames(i)) {
            if let Some(slots) = read_table(&*dir_file, &dir, i)? {
                if let Some(f) = table_frame(&*file, &dir, i, until, seq, &slots, want)? {
                    return Ok(Some((f, offset)));
                }
            }
        }
        let raw = read_block(&*file, &pack, dir.layout, offset, until)?;
        Ok(Some((raw, offset)))
    }

    fn read_active(&self, view: &super::View, seq: u64) -> Result<LogRecord, LogError> {
        let path = &self.paths.active;
        let start = self
            .active_index()
            .start_for(seq)
            .ok_or_else(|| inconsistent(path, format!("Seq {seq} precedes the active log")))?;
        let end = self.committed().len;
        read_log(&*view.active, path, start, end, self.index_stride, seq)
    }

    /// `None` when the Pack holds no frame at `seq`. `frame`: as [`Self::read_frame_in`].
    /// `cache`: whether the frame or block read is cached (lookups are made either way).
    fn read_from_pack(
        &self,
        pack_id: u64,
        seq: u64,
        frame: bool,
        cache: bool,
    ) -> Result<Option<LogRecord>, LogError> {
        let want = frame.then_some(Want::Whole);
        let memo = &mut PackMemo::default();
        let found = self.pack_bytes(pack_id, seq, want, cache, memo)?;
        memo.flush(self);
        let Some((bytes, offset)) = found else {
            return Ok(None);
        };
        let pack = pack_path(&self.paths.segments, pack_id);
        find_frame(&bytes, seq).map_err(|e| corrupt(&pack, offset, e))
    }

    /// What Pack `pack_id` holds `seq`'s frame in, through the caches: the frame alone or the
    /// part of it `want` needs, where its block has a frame table (`want` `None`: never), cached
    /// on its own, keyed by its Seq with the top bit set, so it never names a block; else its
    /// verified block. With the block's offset; `None` when the Pack holds no frame at `seq`.
    /// `cache`: whether what is read is cached (lookups are made either way).
    fn pack_bytes(
        &self,
        pack_id: u64,
        seq: u64,
        want: Option<Want>,
        cache: bool,
        memo: &mut PackMemo,
    ) -> Result<Option<Found>, LogError> {
        let fs = &*self.fs;
        let pack = pack_path(&self.paths.segments, pack_id);
        let caches = &self.engine.caches;
        let key = (self.cache_tag, pack_id);
        let memo = memo.of(pack_id);
        let held = memo.handle.clone();
        let handle = || match &held {
            Some(h) => Ok(Arc::clone(h)),
            None => (caches.handles).get_or_load(&key, || Ok::<_, LogError>(fs.open(&pack)?)),
        };
        let dir_path = dir_path(&self.paths.segments, pack_id);
        let dir = match &memo.dir {
            Some(d) => Arc::clone(d),
            None => {
                let d = self.cached_dir(pack_id, &pack)?;
                memo.dir = Some(Arc::clone(&d));
                d
            }
        };
        let Some((i, offset, until)) = dir.locate(seq) else {
            return Ok(None);
        };
        if let Some(want) = want.filter(|_| dir.has_frames(i)) {
            let frame_key = (self.cache_tag, pack_id, seq | 1 << 63);
            // A cached part of the frame serves only a reader it holds enough for.
            let block = (self.cache_tag, pack_id, offset);
            let cached = (caches.blocks).get_either(&frame_key, |f| want.held_by(f), &block);
            let found = match cached {
                Some(b) => Some(b),
                None => {
                    // A miss reads the Pack's every table only if they fit the pool's free
                    // room, and caches them without evicting anything; else, or if one is
                    // damaged, the block's own table is read alone and nothing is cached.
                    let tables = memo.tables.clone();
                    let slots = match tables.or_else(|| caches.frame_tables.get(&key)) {
                        Some(t) => {
                            memo.tables = Some(Arc::clone(&t));
                            Some((t, dir.slots(i)))
                        }
                        None => {
                            let dir_file = caches
                                .handles
                                .get_or_load(&(self.cache_tag, pack_id | DIR_HANDLE), || {
                                    Ok::<_, LogError>(fs.open(&dir_path)?)
                                })?;
                            let total = dir.dir.entries.last().map_or(0, |e| e.frames_end);
                            let charge = allocated(total as usize * size_of::<FrameSlot>())
                                + Lru::<(u64, u64), Vec<FrameSlot>>::ENTRY_BYTES;
                            let whole = match caches.frame_tables.has_room(charge) {
                                true => read_tables(&**dir_file, &dir)?,
                                false => None,
                            };
                            match whole {
                                Some(t) => {
                                    let t = Arc::new(t);
                                    caches.frame_tables.put_if_room(key, Arc::clone(&t));
                                    memo.tables = Some(Arc::clone(&t));
                                    Some((t, dir.slots(i)))
                                }
                                None => read_table(&**dir_file, &dir, i)?.map(|s| {
                                    let n = s.len();
                                    (Arc::new(s), 0..n)
                                }),
                            }
                        }
                    };
                    let f = match slots.as_ref().and_then(|(t, r)| t.get(r.clone())) {
                        Some(s) => {
                            let h = handle()?;
                            memo.handle = Some(Arc::clone(&h));
                            table_frame(&**h, &dir, i, until, seq, s, want)?
                        }
                        None => None,
                    };
                    f.map(|f| {
                        let f = Arc::new(f);
                        if cache {
                            memo.cache(self, frame_key, Arc::clone(&f));
                        }
                        f
                    })
                }
            };
            if let Some(b) = found {
                return Ok(Some((b, offset)));
            }
        }
        let key = (self.cache_tag, pack_id, offset);
        let load = || read_block(&**handle()?, &pack, dir.layout, offset, until);
        let block = match cache {
            true => caches.blocks.get_or_load(&key, load)?,
            false => caches
                .blocks
                .get(&key)
                .map_or_else(|| load().map(Arc::new), Ok)?,
        };
        Ok(Some((block, offset)))
    }
}

/// The record at `seq` in a log's committed `[start, end)`, scanning forward from an indexed
/// frame at or before it.
fn read_log(
    file: &dyn FsFile,
    path: &Path,
    start: u64,
    end: u64,
    chunk: u64,
    seq: u64,
) -> Result<LogRecord, LogError> {
    let mut reader = FrameReader::new(file, start, end, chunk as usize);
    loop {
        match reader.next_frame() {
            Ok(Some(f)) if f.seq == seq => {
                return Ok(f
                    .record
                    .expect("a reader that does not stream decodes every frame"))
            }
            Ok(Some(f)) if f.seq < seq => {}
            Ok(_) => {
                return Err(inconsistent(
                    path,
                    format!("Seq {seq} is not in the committed log"),
                ))
            }
            Err(ReadError::Fs(e)) => return Err(e.into()),
            Err(ReadError::Invalid { offset, error }) => return Err(corrupt(path, offset, error)),
        }
    }
}

/// The Put `record` is, as the Revision of `doc_key`; any other record is `Inconsistent`.
fn put_of(doc_key: DocKey, record: LogRecord, docs: &Path) -> Result<Revision, LogError> {
    match record.body {
        RecordBody::Put(p) => Ok(Revision {
            doc_key,
            pk: p.pk,
            payload_encoding: p.payload_encoding,
            payload: p.payload,
            vectors: p.vectors,
        }),
        _ => Err(not_a_put(docs, doc_key.put_seq)),
    }
}

fn not_a_put(docs: &Path, seq: u64) -> LogError {
    inconsistent(
        docs,
        format!("Seq {seq} named by the PK directory is not a Put"),
    )
}

/// The block at `offset` of `file`, read, verified and decompressed. An unblocked Pack's block
/// is the whole frames from `offset` within the format's block target before `until`.
fn read_block(
    file: &dyn FsFile,
    pack: &Path,
    layout: Layout,
    offset: u64,
    until: u64,
) -> Result<Vec<u8>, LogError> {
    let codec = match layout {
        Layout::Frames => {
            let n = frames_read_len(file, pack, offset, until)?;
            crate::readers::count_pack_bytes(n);
            return read_frames(file, pack, offset, n);
        }
        Layout::Blocks(codec) => codec,
    };
    let mut head = [0u8; BlockHeader::LEN];
    file.read_at(offset, &mut head)?;
    let block = BlockHeader::decode(&head).map_err(|e| corrupt(pack, offset, e))?;
    let mut stored = vec![0u8; block.compressed_len as usize];
    file.read_at(offset + BlockHeader::LEN as u64, &mut stored)?;
    crate::readers::count_pack_bytes((BlockHeader::LEN + stored.len()) as u64);
    block
        .verify(&stored)
        .map_err(|e| corrupt(pack, offset, e))?;
    decompress(codec, &block, stored).ok_or_else(|| {
        corrupt(
            pack,
            offset,
            FormatError::Malformed("block does not decompress"),
        )
    })
}

/// Every frame table of a Pack's `.dir` (F12) in one read, in file order, each block's checked
/// against its entry's CRC; `None` if one fails.
fn read_tables(
    dir_file: &dyn FsFile,
    dir: &PackDirectory,
) -> Result<Option<Vec<FrameSlot>>, LogError> {
    let entries = &dir.dir.entries;
    let total = entries.last().map_or(0, |e| e.frames_end) as usize;
    let mut bytes = vec![0u8; total * FrameSlot::LEN];
    dir_file.read_at(thoth_format::FileHeader::LEN as u64, &mut bytes)?;
    let mut slots = Vec::with_capacity(total);
    for (i, e) in entries.iter().enumerate() {
        let r = dir.slots(i);
        let table = &bytes[r.start * FrameSlot::LEN..r.end * FrameSlot::LEN];
        match FrameSlot::decode_table(table, e.frames_crc) {
            Ok(s) => slots.extend(s),
            Err(_) => return Ok(None),
        }
    }
    Ok(Some(slots))
}

/// Block `i`'s frame table (F12), read from the `.dir` and checked against its entry's CRC;
/// `None` if it fails, for the caller to read the whole block.
fn read_table(
    dir_file: &dyn FsFile,
    dir: &PackDirectory,
    i: usize,
) -> Result<Option<Vec<FrameSlot>>, LogError> {
    let (at, n) = dir.dir.frames_at(i);
    let mut table = vec![0u8; n];
    dir_file.read_at(at, &mut table)?;
    Ok(FrameSlot::decode_table(&table, dir.dir.entries[i].frames_crc).ok())
}

/// What holds a Pack's frame (its verified block, or the frame alone or a verified part of
/// it) and the block's offset.
type Found = (Arc<Vec<u8>>, u64);

/// A block cache key: `(cache tag, pack_id, block offset or Seq with the top bit set)`.
type BlockKey = (u64, u64, u64);

/// A frame found in a pinned Pack: what holds it, where it starts there, and the Pack and
/// block offset damage is reported at.
struct Located {
    bytes: Arc<Vec<u8>>,
    at: usize,
    pack: std::path::PathBuf,
    offset: u64,
}

impl Located {
    fn frame(&self) -> &[u8] {
        &self.bytes[self.at..]
    }

    fn corrupt(&self, error: FormatError) -> LogError {
        corrupt(&self.pack, self.offset, error)
    }
}

/// What a frame read wants of a Put (thoth-ng-nre.11).
#[derive(Debug, Clone, Copy)]
pub(crate) enum Want {
    /// The whole frame, checked against both its CRCs.
    Whole,
    /// The frame's head and this field's values, checked against the length CRC, the head
    /// CRC and each section's own CRC ([`PutHead`]).
    Field(u16),
}

impl Want {
    /// Whether `frame`, a verified frame or a verified start of one, holds what this wants.
    fn held_by(self, frame: &[u8]) -> bool {
        match self {
            Want::Whole => peek_frame_head(frame).is_some_and(|h| h.len == frame.len()),
            Want::Field(f) => PutHead::decode(frame).is_ok_and(|h| h.end_of(f) <= frame.len()),
        }
    }
}

/// A frame no longer than this is read whole whatever a reader wants: as many bytes and reads
/// as before thoth-ng-nre.11 for a Put without token rows (a single 1024-dim vector and a
/// 1 KiB payload come to about 3.4 KB).
const WHOLE_FRAME_BYTES: usize = 8 * 1024;
/// What a reader of one field reads first of a longer frame: the head and, unless they are
/// longer, the single-row vectors, which come before any token rows. A field past it takes a
/// second read.
const FIRST_READ_BYTES: usize = 4 * 1024;

/// One Put's Primary key and its inline vectors of a field ([`Shared::read_field_in`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FieldRead {
    pub pk: Vec<u8>,
    pub vectors: Vec<InlineVector>,
}

/// The frame at `seq` in block `i`, read alone (F12): the block's verified frame table `slots`
/// names the frame's offset and length, and the frame is read whole and checked against both
/// its CRCs and its Seq, or for [`Want::Field`] read only up to the field's values (whole if
/// short, [`WHOLE_FRAME_BYTES`]) and checked as [`PutHead`] checks it. `None` on anything else
/// (a table lacking the Seq, a slot outside what the block read keeps, a frame failing a
/// check), for the caller to read the whole block, which answers as a block read always has:
/// the frame, `None` if the block skips it, or the damage.
fn table_frame(
    pack: &dyn FsFile,
    dir: &PackDirectory,
    i: usize,
    until: u64,
    seq: u64,
    slots: &[FrameSlot],
    want: Want,
) -> Result<Option<Vec<u8>>, LogError> {
    let entry = &dir.dir.entries[i];
    let delta = seq - entry.first_put_seq;
    let Some(slot) = slots.iter().find(|s| u64::from(s.seq_delta) == delta) else {
        return Ok(None);
    };
    let (off, len) = (u64::from(slot.offset), u64::from(slot.len));
    let span = until.saturating_sub(entry.offset);
    let kept = match dir.layout {
        // What read_block keeps: whole frames within the target max before `until`, or the
        // oversized frame the block starts with.
        Layout::Frames => {
            off + len <= span.min(BLOCK_TARGET_MAX_BYTES as u64)
                || off == 0 && len <= span.min((FRAME_HEADER_BYTES + MAX_FRAME_BYTES) as u64)
        }
        // A raw block (only those have tables): its stored bytes after its header, before
        // `until`.
        Layout::Blocks(_) => {
            let head = BlockHeader::LEN as u64;
            off >= head && off + len <= span.min(head + MAX_BLOCK_BYTES as u64)
        }
    };
    if !kept {
        return Ok(None);
    }
    let (at, len) = (entry.offset + off, len as usize);
    let first = match want {
        Want::Field(_) if len > WHOLE_FRAME_BYTES => FIRST_READ_BYTES,
        _ => len,
    };
    let mut frame = vec![0u8; first];
    pack.read_at(at, &mut frame)?;
    crate::readers::count_pack_bytes(frame.len() as u64);
    let ok = match want {
        // `len u32 | len_crc u32 | crc u32 | tag u8 | seq u64` (F6).
        Want::Whole => {
            whole_frames(&frame) == Ok(len) && frame.get(13..21) == Some(&seq.to_le_bytes()[..])
        }
        Want::Field(f) => {
            let end = match PutHead::decode(&frame) {
                Ok(h) if h.seq == seq && h.frame_len() == len => h.end_of(f),
                _ => return Ok(None),
            };
            if let Some(more) = end.checked_sub(frame.len()).filter(|&n| n > 0) {
                let read = frame.len();
                frame.resize(end, 0);
                pack.read_at(at + read as u64, &mut frame[read..])?;
                crate::readers::count_pack_bytes(more as u64);
            }
            PutHead::decode(&frame).is_ok_and(|h| h.vectors_of(&frame, f).is_ok())
        }
    };
    Ok(ok.then_some(frame))
}

/// The frame with `seq` in a verified block, `None` if the block skips it. Frames are `len u32 | len_crc u32 | crc u32 | tag
/// u8 | seq u64 | body` with `len` counting `tag..body`, so frames are skipped by length and
/// only the match is decoded (and its CRCs checked again).
fn find_frame(block: &[u8], seq: u64) -> Result<Option<LogRecord>, FormatError> {
    frame_at(block, 0, seq)
        .map(|pos| LogRecord::decode(&block[pos..]).map(|(r, _)| r))
        .transpose()
}

/// Where the frame with `seq` starts in a verified block, walking from the frame at `pos`.
fn frame_at(block: &[u8], mut pos: usize, seq: u64) -> Option<usize> {
    const SEQ_AT: usize = 13;
    while let Some(head) = block.get(pos..pos + SEQ_AT + 8) {
        let len = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
        let at = u64::from_le_bytes(head[SEQ_AT..].try_into().unwrap());
        if at == seq {
            return Some(pos);
        }
        if at > seq {
            break;
        }
        pos += thoth_format::limits::FRAME_HEADER_BYTES + len;
    }
    None
}

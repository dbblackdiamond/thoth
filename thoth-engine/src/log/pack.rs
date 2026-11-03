//! Sealing the active log into a Pack, reading Packs back, and listing them on open.
use super::active::{check_identity, inconsistent, read_header};
use super::compaction::PoolHold;
use super::frames::{FrameReader, ReadError};
use super::{LogError, ShardIdentity};
use crate::config::{BlockCodec, PackConfig};
use crate::fs::{Fs, FsFile};
use std::path::{Path, PathBuf};
use thoth_format::{
    scan_frames, BlockDirectory, BlockHeader, DirEntry, FileHeader, FileKind, FormatError,
    LogRecord, RecordBody, SealFooter, Tail, NO_PUT_SEQ,
};

/// A sealed Pack: its Seq range and its put_seq range in the manifest.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PackInfo {
    pub pack_id: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    /// `[min_put_seq, max_put_seq]`, both `NO_PUT_SEQ` when the Pack holds no Put.
    pub min_put_seq: u64,
    pub max_put_seq: u64,
    pub record_count: u64,
    pub block_count: u32,
    pub bytes: u64,
    /// Largest commit time of the Pack's Batches, Unix ms (the seal footer's). Manifests written
    /// before ds2.15 lack it and decode as 0.
    #[serde(default)]
    pub max_committed_at_ms: u64,
}

pub(crate) fn pack_path(segments: &Path, pack_id: u64) -> PathBuf {
    segments.join(format!("doc-{pack_id:06}.pack"))
}

pub(crate) fn dir_path(segments: &Path, pack_id: u64) -> PathBuf {
    segments.join(format!("doc-{pack_id:06}.dir"))
}

fn staged(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".tmp");
    PathBuf::from(s)
}

/// `doc-{id}.pack`, `doc-{id}.dir`, or either with `.tmp`: the Pack id and whether staged.
pub(crate) fn parse_name(name: &str) -> Option<(u64, &str, bool)> {
    let rest = name.strip_prefix("doc-")?;
    let (rest, staged) = match rest.strip_suffix(".tmp") {
        Some(r) => (r, true),
        None => (rest, false),
    };
    let (id, ext) = rest.split_once('.')?;
    matches!(ext, "pack" | "dir").then_some(())?;
    Some((id.parse().ok()?, ext, staged))
}

pub(crate) fn any_pack(fs: &dyn Fs, segments: &Path) -> Result<bool, LogError> {
    Ok(fs
        .list(segments)?
        .iter()
        .any(|n| matches!(parse_name(n), Some((_, "pack", false)))))
}

/// The sealed Packs, and the leftovers of an interrupted seal to remove once every open check
/// has passed. A leftover is a staged `.tmp` file (never committed), or a `.pack`/`.dir` of the
/// active log's own `pack_id` whose header also names the active log's `first_seq`: the active
/// log still holds those records and a later seal rewrites them. Any other file at or past the
/// active `pack_id` means the active log went back in time: refuse rather than delete.
pub(crate) fn open_packs(
    fs: &dyn Fs,
    segments: &Path,
    identity: &ShardIdentity,
    active: &FileHeader,
) -> Result<(Vec<PackInfo>, Vec<PathBuf>), LogError> {
    let mut leftovers = Vec::new();
    let mut packs = Vec::new();
    let mut dirs = Vec::new();
    for name in fs.list(segments)? {
        let Some((id, ext, is_staged)) = parse_name(&name) else {
            continue;
        };
        let path = segments.join(&name);
        if is_staged {
            leftovers.push(path);
        } else if id >= active.pack_id {
            let kind = match ext {
                "pack" => FileKind::Pack,
                _ => FileKind::BlockDirectory,
            };
            let file = fs.open(&path)?;
            let mut buf = [0u8; FileHeader::LEN];
            file.read_at(0, &mut buf)?;
            let header = FileHeader::decode(&buf, kind).map_err(|e| corrupt(&path, 0, e))?;
            if id != active.pack_id
                || header.pack_id != active.pack_id
                || header.first_seq != active.first_seq
            {
                return Err(inconsistent(
                    &path,
                    format!(
                        "sealed file at or past the active log's pack_id {} that the active log \
                         did not produce",
                        active.pack_id
                    ),
                ));
            }
            leftovers.push(path);
        } else if ext == "pack" {
            packs.push(id);
        } else {
            dirs.push(id);
        }
    }
    packs.sort_unstable();
    let packs = packs
        .into_iter()
        .map(|id| {
            if !dirs.contains(&id) {
                return Err(inconsistent(
                    &pack_path(segments, id),
                    "sealed Pack has no block directory",
                ));
            }
            read_info(fs, &pack_path(segments, id), identity, id)
        })
        .collect::<Result<_, _>>()?;
    Ok((packs, leftovers))
}

/// Removes the leftovers [`open_packs`] found, durably.
pub(crate) fn remove_leftovers(
    fs: &dyn Fs,
    segments: &Path,
    leftovers: &[PathBuf],
) -> Result<(), LogError> {
    for path in leftovers {
        tracing::warn!(path = %path.display(), "removing the output of an interrupted seal");
        fs.remove(path)?;
    }
    if !leftovers.is_empty() {
        fs.sync_dir(segments)?;
    }
    Ok(())
}

fn read_info(
    fs: &dyn Fs,
    path: &Path,
    identity: &ShardIdentity,
    pack_id: u64,
) -> Result<PackInfo, LogError> {
    let file = fs.open(path)?;
    let header = read_header(&*file, path)?;
    check_identity(&header, identity, path)?;
    if header.pack_id != pack_id {
        return Err(inconsistent(path, "Pack header names another pack_id"));
    }
    let footer = read_footer(&*file, path)?;
    Ok(PackInfo {
        pack_id,
        first_seq: header.first_seq,
        last_seq: footer.last_seq,
        min_put_seq: footer.min_put_seq,
        max_put_seq: footer.max_put_seq,
        record_count: footer.record_count,
        block_count: footer.block_count,
        bytes: file.len(),
        max_committed_at_ms: footer.max_committed_at_ms,
    })
}

fn corrupt(path: &Path, offset: u64, error: FormatError) -> LogError {
    LogError::Corrupt {
        path: path.to_owned(),
        offset,
        error,
    }
}

fn read_footer(file: &dyn FsFile, path: &Path) -> Result<SealFooter, LogError> {
    let len = file.len();
    let min = (FileHeader::LEN + SealFooter::LEN) as u64;
    if len < min {
        return Err(corrupt(
            path,
            0,
            FormatError::Truncated {
                needed: min as usize,
                available: len as usize,
            },
        ));
    }
    let mut buf = [0u8; SealFooter::LEN];
    let at = len - SealFooter::LEN as u64;
    file.read_at(at, &mut buf)?;
    SealFooter::decode(&buf).map_err(|e| corrupt(path, at, e))
}

/// Reads a Pack block by block: each block's header first, so a caller can budget the block
/// before reading it, then the block itself, verified and decompressed.
pub(crate) struct PackBlocks {
    file: Box<dyn FsFile>,
    path: PathBuf,
    pub header: FileHeader,
    pub footer: SealFooter,
    codec: BlockCodec,
    pos: u64,
    end: u64,
    blocks: u32,
}

impl PackBlocks {
    pub fn open(fs: &dyn Fs, path: &Path) -> Result<Self, LogError> {
        let file = fs.open(path)?;
        let header = read_header(&*file, path)?;
        let footer = read_footer(&*file, path)?;
        let codec = BlockCodec::from_id(header.block_codec).ok_or_else(|| {
            inconsistent(path, format!("unknown block codec {}", header.block_codec))
        })?;
        let end = file.len() - SealFooter::LEN as u64;
        Ok(Self {
            file,
            path: path.to_owned(),
            header,
            footer,
            codec,
            pos: FileHeader::LEN as u64,
            end,
            blocks: 0,
        })
    }

    /// The next block's header, or `None` after the last block, once the block count matches
    /// the footer's.
    pub fn next_header(&mut self) -> Result<Option<BlockHeader>, LogError> {
        if self.pos >= self.end {
            if self.blocks != self.footer.block_count {
                return Err(inconsistent(
                    &self.path,
                    "block count disagrees with the footer",
                ));
            }
            return Ok(None);
        }
        let mut head = [0u8; BlockHeader::LEN];
        self.file.read_at(self.pos, &mut head)?;
        BlockHeader::decode(&head)
            .map(Some)
            .map_err(|e| corrupt(&self.path, self.pos, e))
    }

    /// Bytes [`PackBlocks::read`] allocates for `block`: the stored bytes, plus the raw ones
    /// when the block is compressed.
    pub fn read_bytes(block: &BlockHeader) -> u64 {
        let stored = u64::from(block.compressed_len);
        if block.compressed_len == block.uncompressed_len {
            stored
        } else {
            stored + u64::from(block.uncompressed_len)
        }
    }

    /// Moves to the block at `offset`, as a `.dir` entry names it.
    pub fn seek(&mut self, offset: u64) {
        self.pos = offset;
    }

    /// Reads, verifies and decompresses the block whose header [`PackBlocks::next_header`] just
    /// returned.
    pub fn read(&mut self, block: &BlockHeader) -> Result<Vec<u8>, LogError> {
        let pos = self.pos;
        let mut stored = vec![0u8; block.compressed_len as usize];
        self.file
            .read_at(pos + BlockHeader::LEN as u64, &mut stored)?;
        block
            .verify(&stored)
            .map_err(|e| corrupt(&self.path, pos, e))?;
        let raw = decompress(self.codec, block, stored).ok_or_else(|| {
            corrupt(
                &self.path,
                pos,
                FormatError::Malformed("block does not decompress"),
            )
        })?;
        self.pos += (BlockHeader::LEN + block.compressed_len as usize) as u64;
        self.blocks += 1;
        Ok(raw)
    }
}

/// Bytes of a Pack [`read_pack`] asks the OS for ahead of the block it reads
/// ([`FsFile::will_need`]), so a build feeding on it seldom waits on a page read (thoth-ng-0q4).
const READ_AHEAD_BYTES: u64 = 8 << 20;

/// Visits every record of a Pack in order, verifying each block and the footer's counts, and
/// reads ahead of the blocks it verifies.
pub(crate) fn read_pack(
    fs: &dyn Fs,
    path: &Path,
    mut visit: impl FnMut(&LogRecord),
) -> Result<(), LogError> {
    let mut blocks = PackBlocks::open(fs, path)?;
    let mut records = 0u64;
    let mut advised = blocks.pos;
    loop {
        // Asks for the next window while half the last is still ahead, so the reads below
        // seldom wait on the disk and each hint covers at least half a window.
        if advised < blocks.end && advised < blocks.pos + READ_AHEAD_BYTES / 2 {
            let from = advised.max(blocks.pos);
            advised = (blocks.pos + READ_AHEAD_BYTES).min(blocks.end);
            blocks.file.will_need(from, advised - from);
        }
        let Some(block) = blocks.next_header()? else {
            break;
        };
        let pos = blocks.pos;
        let raw = blocks.read(&block)?;
        let scan = scan_frames(&raw, |_, record| {
            records += 1;
            visit(&record);
        });
        if scan.tail != Tail::Clean {
            return Err(corrupt(
                path,
                pos,
                FormatError::Malformed("invalid frame inside a verified block"),
            ));
        }
    }
    if records != blocks.footer.record_count {
        return Err(inconsistent(path, "record count disagrees with the footer"));
    }
    Ok(())
}

/// A block whose stored length equals its raw length is raw: the writer keeps compressed bytes
/// only when they are strictly shorter.
pub(crate) fn decompress(
    codec: BlockCodec,
    block: &BlockHeader,
    stored: Vec<u8>,
) -> Option<Vec<u8>> {
    let raw_len = block.uncompressed_len as usize;
    if block.compressed_len == block.uncompressed_len {
        return Some(stored);
    }
    let raw = match codec {
        BlockCodec::None => return None,
        BlockCodec::Lz4 => lz4_flex::block::decompress(&stored, raw_len).ok()?,
        BlockCodec::Zstd => zstd::bulk::decompress(&stored, raw_len).ok()?,
    };
    (raw.len() == raw_len).then_some(raw)
}

/// Compressed bytes if the codec shrinks `raw`, else `None` (store raw).
fn compress(config: &PackConfig, raw: &[u8]) -> Result<Option<Vec<u8>>, LogError> {
    let out = match config.block_codec {
        BlockCodec::None => return Ok(None),
        BlockCodec::Lz4 => lz4_flex::block::compress(raw),
        BlockCodec::Zstd => {
            zstd::bulk::compress(raw, config.zstd_level).map_err(crate::fs::FsError::Io)?
        }
    };
    Ok((out.len() < raw.len()).then_some(out))
}

/// Bytes a compressed copy of `n` raw bytes may take, whatever the codec.
pub(crate) fn compressed_bound(codec: BlockCodec, n: usize) -> usize {
    match codec {
        BlockCodec::None => 0,
        BlockCodec::Lz4 => lz4_flex::block::get_maximum_output_size(n),
        BlockCodec::Zstd => zstd::compress_bound(n),
    }
}

/// What the footer needs to know of a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrameKind {
    Put,
    Commit { committed_at_ms: u64 },
    Other,
}

impl FrameKind {
    pub fn of(body: &RecordBody) -> Self {
        match body {
            RecordBody::Put(_) => FrameKind::Put,
            RecordBody::BatchCommit(c) => FrameKind::Commit {
                committed_at_ms: c.committed_at_ms,
            },
            _ => FrameKind::Other,
        }
    }
}

/// A Pack written to its staged names and synced, not yet renamed into place.
pub(crate) struct Built {
    pub info: PackInfo,
    /// Most bytes the builder and its reader held at once.
    pub peak: usize,
}

/// Writes one Pack, the seal's and compaction's alike. Blocks: one closes once it reaches
/// `block_target_min_bytes`, and a frame that would push it past `block_target_max_bytes`
/// starts a new one, so an oversized record sits alone.
pub(crate) struct PackBuilder<'a> {
    config: &'a PackConfig,
    header: FileHeader,
    out: Box<dyn FsFile>,
    path: PathBuf,
    block: Vec<u8>,
    block_first_put: u64,
    entries: Vec<DirEntry>,
    footer: SealFooter,
    /// The seal reports its buffers here; compaction reserves its own bytes before each block.
    pool: Option<&'a PoolHold>,
    /// Bytes the caller's frame reader holds right now.
    pub reader_bytes: usize,
    /// Most bytes held at once by the builder's and the reader's buffers.
    pub peak: usize,
}

impl<'a> PackBuilder<'a> {
    /// Creates `doc-{header.pack_id}.pack.tmp` holding the Pack header. `header.first_seq` is the
    /// first Seq the Pack covers.
    pub fn create(
        fs: &dyn Fs,
        segments: &Path,
        header: &FileHeader,
        config: &'a PackConfig,
        pool: Option<&'a PoolHold>,
    ) -> Result<Self, LogError> {
        let header = FileHeader {
            block_codec: config.block_codec.id(),
            ..*header
        };
        let path = pack_path(segments, header.pack_id);
        let mut out = fs.create(&staged(&path))?;
        out.append(&header.encode(FileKind::Pack))?;
        Ok(Self {
            config,
            header,
            out,
            path,
            // Fixed size: a block never grows past the target max, so this never reallocates and
            // `working_bytes` bounds it.
            block: Vec::with_capacity(config.block_target_max_bytes as usize),
            block_first_put: NO_PUT_SEQ,
            entries: Vec::new(),
            footer: SealFooter {
                record_count: 0,
                last_seq: header.first_seq - 1,
                min_put_seq: NO_PUT_SEQ,
                max_put_seq: NO_PUT_SEQ,
                max_committed_at_ms: 0,
                block_count: 0,
            },
            pool,
            reader_bytes: 0,
            peak: 0,
        })
    }

    /// Bytes the builder holds at most between frames: one block buffer and its compressed copy.
    pub fn working_bytes(config: &PackConfig) -> u64 {
        let max = config.block_target_max_bytes as usize;
        (max + compressed_bound(config.block_codec, max)) as u64
    }

    /// Bytes of the Pack written so far, header included.
    pub fn len(&self) -> u64 {
        self.out.len() + self.block.len() as u64
    }

    /// Last Seq of the frames added so far.
    pub fn last_seq(&self) -> u64 {
        self.footer.last_seq
    }

    /// Reports every buffer held now: the reader's, the block's and `transient`.
    fn report(&mut self, transient: usize) {
        let held = self.reader_bytes + self.block.capacity() + transient;
        if let Some(pool) = self.pool {
            pool.set_seal(held as u64);
        }
        self.peak = self.peak.max(held);
    }

    pub fn add(&mut self, frame: &[u8], seq: u64, kind: FrameKind) -> Result<(), LogError> {
        let max = self.config.block_target_max_bytes;
        if !self.block.is_empty() && (self.block.len() + frame.len()) as u64 > max {
            self.flush()?;
        }
        let f = &mut self.footer;
        f.record_count += 1;
        f.last_seq = seq;
        let put_seq = match kind {
            FrameKind::Put => seq,
            FrameKind::Commit { committed_at_ms } => {
                f.max_committed_at_ms = f.max_committed_at_ms.max(committed_at_ms);
                NO_PUT_SEQ
            }
            FrameKind::Other => NO_PUT_SEQ,
        };
        if put_seq != NO_PUT_SEQ {
            if f.min_put_seq == NO_PUT_SEQ {
                f.min_put_seq = put_seq;
            }
            f.max_put_seq = put_seq;
        }
        if frame.len() as u64 > max {
            // An oversized record is its own block, written straight from the reader's buffer so
            // it is held once. shortcut: stored raw; compress it once ds2.13 streams blocks.
            self.report(0);
            return self.emit(frame, put_seq, None);
        }
        if self.block_first_put == NO_PUT_SEQ {
            self.block_first_put = put_seq;
        }
        self.block.extend_from_slice(frame);
        if self.block.len() as u64 >= self.config.block_target_min_bytes {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), LogError> {
        if self.block.is_empty() {
            return Ok(());
        }
        let compressed = compress(self.config, &self.block)?;
        self.report(compressed.as_ref().map_or(0, Vec::capacity));
        let block = std::mem::take(&mut self.block);
        let result = self.emit(&block, self.block_first_put, compressed);
        self.block = block;
        self.block.clear();
        self.block_first_put = NO_PUT_SEQ;
        result
    }

    /// Appends one block: `compressed` if given (strictly shorter), else `raw`.
    fn emit(
        &mut self,
        raw: &[u8],
        first_put_seq: u64,
        compressed: Option<Vec<u8>>,
    ) -> Result<(), LogError> {
        let stored = compressed.as_deref().unwrap_or(raw);
        let header = BlockHeader::new(first_put_seq, 0, raw.len() as u32, stored)
            .map_err(|e| corrupt(&self.path, self.out.len(), e))?;
        if first_put_seq != NO_PUT_SEQ {
            self.entries.push(DirEntry {
                first_put_seq,
                offset: self.out.len(),
            });
        }
        self.out.append(&header.encode())?;
        self.out.append(stored)?;
        self.footer.block_count += 1;
        Ok(())
    }

    /// Writes the footer, with the Pack covering Seqs up to `last_seq`, and syncs the staged
    /// Pack (crash point `points[0]`); then writes and syncs its staged `.dir` (`points[1]`).
    pub fn finish(
        mut self,
        fs: &dyn Fs,
        last_seq: u64,
        points: [&str; 2],
    ) -> Result<Built, LogError> {
        self.flush()?;
        self.reader_bytes = 0;
        if let Some(pool) = self.pool {
            pool.set_seal(0);
        }
        let mut footer = self.footer;
        footer.last_seq = last_seq;
        let mut out = self.out;
        out.append(&footer.encode())?;
        out.sync_data()?;
        let bytes = out.len();
        drop(out);
        fs.crash_point(points[0])?;

        let header = self.header;
        let directory = BlockDirectory {
            header: FileHeader {
                block_codec: 0,
                ..header
            },
            entries: self.entries,
        };
        let dir = dir_path(
            self.path.parent().expect("a Pack is in segments"),
            header.pack_id,
        );
        let mut out = fs.create(&staged(&dir))?;
        out.append(&directory.encode())?;
        out.sync_data()?;
        drop(out);
        fs.crash_point(points[1])?;
        Ok(Built {
            info: PackInfo {
                pack_id: header.pack_id,
                first_seq: header.first_seq,
                last_seq,
                min_put_seq: footer.min_put_seq,
                max_put_seq: footer.max_put_seq,
                record_count: footer.record_count,
                block_count: footer.block_count,
                bytes,
                max_committed_at_ms: footer.max_committed_at_ms,
            },
            peak: self.peak,
        })
    }
}

/// Renames a staged `.pack` or `.dir` of `pack_id` into place.
pub(crate) fn install(
    fs: &dyn Fs,
    segments: &Path,
    pack_id: u64,
    ext: &str,
) -> Result<(), LogError> {
    let path = match ext {
        "pack" => pack_path(segments, pack_id),
        _ => dir_path(segments, pack_id),
    };
    Ok(fs.rename(&staged(&path), &path)?)
}

/// Seals `[header, committed_len)` of the active log into Pack `header.pack_id`, durably:
/// stage and sync the Pack and its `.dir`, rename the `.dir` then the Pack, sync the directory.
/// The Pack is durable once `seal.segments_synced` passes; until the active log is swapped, the
/// next open discards it and seals again.
pub(crate) fn seal(
    fs: &dyn Fs,
    active: &dyn FsFile,
    header: &FileHeader,
    committed_len: u64,
    segments: &Path,
    config: &PackConfig,
    pool: &PoolHold,
) -> Result<Built, LogError> {
    let pack = pack_path(segments, header.pack_id);
    let mut builder = PackBuilder::create(fs, segments, header, config, Some(pool))?;
    let chunk = config.block_target_max_bytes as usize;
    let mut reader = FrameReader::new(active, FileHeader::LEN as u64, committed_len, chunk);
    loop {
        let frame = match reader.next_frame() {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(ReadError::Fs(e)) => return Err(e.into()),
            Err(ReadError::Invalid { offset, error }) => {
                return Err(corrupt(&staged(&pack), offset, error))
            }
        };
        builder.reader_bytes = reader.buffered_bytes();
        let kind = FrameKind::of(&frame.record.body);
        builder.add(reader.last_frame_bytes(), frame.record.seq, kind)?;
    }
    let last_seq = builder.last_seq();
    let built = builder.finish(fs, last_seq, ["seal.pack_synced", "seal.dir_synced"])?;
    install(fs, segments, header.pack_id, "dir")?;
    fs.crash_point("seal.dir_renamed")?;
    // The Pack's id is below the active log's, where open lists Packs and refuses one without
    // its .dir, and a power cut may keep any subset of unsynced renames (S5).
    fs.sync_dir(segments)?;
    fs.crash_point("seal.dirs_synced")?;
    install(fs, segments, header.pack_id, "pack")?;
    fs.crash_point("seal.pack_renamed")?;
    fs.sync_dir(segments)?;
    fs.crash_point("seal.segments_synced")?;
    Ok(built)
}

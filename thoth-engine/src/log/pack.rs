//! Sealing the active log into a Pack, reading Packs back, and listing them on open.
//!
//! A seal turns the rotated log into a Pack in place: the log's frames stay where the writer
//! appended them (the unblocked layout, F11), and the seal adds only the footer and the `.dir`.
//! Compaction writes blocked Packs (block headers, compressed with `pack.block_codec`).
use super::active::{check_identity, inconsistent, read_header};
use super::compaction::PoolHold;
use super::frames::{FrameReader, ReadError};
use super::{LogError, ShardIdentity};
use crate::config::{BlockCodec, PackConfig};
use crate::fs::{summed, FileSum, Fs, FsFile, Sum};
use crate::manifest::pack_files;
use std::path::{Path, PathBuf};
use thoth_format::limits::{
    BLOCK_TARGET_MAX_BYTES, FRAME_HEADER_BYTES, FRAME_HEAD_BYTES, MAX_FRAME_BYTES,
};
use thoth_format::{
    frame_body_crc, peek_frame, whole_frames, BlockDirectory, BlockHeader, DirEntry, FileHeader,
    FileKind, FormatError, FrameSlot, LogRecord, PeekedFrame, RecordBody, RecordKind, SealFooter,
    FRAMES_LAYOUT, NO_PUT_SEQ,
};

/// How a Pack's body is laid out, from its header's codec id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Layout {
    /// `(BlockHeader | stored bytes)*`, each block compressed with the codec or raw.
    Blocks(BlockCodec),
    /// The log's frames as written: a sealed log.
    Frames,
}

impl Layout {
    pub fn of(header: &FileHeader, path: &Path) -> Result<Self, LogError> {
        if header.block_codec == FRAMES_LAYOUT {
            return Ok(Layout::Frames);
        }
        BlockCodec::from_id(header.block_codec)
            .map(Layout::Blocks)
            .ok_or_else(|| {
                inconsistent(path, format!("unknown block codec {}", header.block_codec))
            })
    }
}

/// Bytes a block read of an unblocked Pack takes at `at`, a frame boundary: up to
/// [`BLOCK_TARGET_MAX_BYTES`] before `limit` (whole frames of them are kept), or the frame at
/// `at` if it is larger. Every block the seal cut fits: a block reaches past the target max
/// only as one oversized frame, and config never raises the target past the format's.
pub(crate) fn frames_read_len(
    file: &dyn FsFile,
    path: &Path,
    at: u64,
    limit: u64,
) -> Result<u64, LogError> {
    let head = FRAME_HEADER_BYTES as u64;
    if at + head > limit {
        let available = limit.saturating_sub(at) as usize;
        let error = FormatError::Truncated {
            needed: FRAME_HEADER_BYTES,
            available,
        };
        return Err(corrupt(path, at, error));
    }
    let mut buf = [0u8; FRAME_HEADER_BYTES];
    file.read_at(at, &mut buf)?;
    let len_bytes: [u8; 4] = buf[..4].try_into().unwrap();
    let (stored, computed) = (
        u32::from_le_bytes(buf[4..8].try_into().unwrap()),
        crc32c::crc32c(&len_bytes),
    );
    if stored != computed {
        return Err(corrupt(path, at, FormatError::BadCrc { stored, computed }));
    }
    let len = u32::from_le_bytes(len_bytes) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(corrupt(path, at, FormatError::RecordTooLarge { len }));
    }
    let frame = head + len as u64;
    if at + frame > limit {
        let error = FormatError::Malformed("a frame runs past its block");
        return Err(corrupt(path, at, error));
    }
    Ok(frame.max((limit - at).min(BLOCK_TARGET_MAX_BYTES as u64)))
}

/// The whole frames of the `n` bytes at `at` of an unblocked Pack, each checked against its
/// CRCs: at least the frame at `at`, which [`frames_read_len`] sized `n` to hold.
pub(crate) fn read_frames(
    file: &dyn FsFile,
    path: &Path,
    at: u64,
    n: u64,
) -> Result<Vec<u8>, LogError> {
    let mut buf = vec![0u8; n as usize];
    file.read_at(at, &mut buf)?;
    let len = whole_frames(&buf).map_err(|e| corrupt(path, at, e))?;
    if len == 0 {
        let error = FormatError::Malformed("no whole frame where a block starts");
        return Err(corrupt(path, at, error));
    }
    buf.truncate(len);
    Ok(buf)
}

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
/// before reading it, then the block itself, verified and decompressed. An unblocked Pack has
/// no block headers: its "header" is a synthetic one naming the bytes the next read takes at
/// most ([`frames_read_len`]), and a read returns the whole frames among them.
pub(crate) struct PackBlocks {
    file: Box<dyn FsFile>,
    path: PathBuf,
    pub header: FileHeader,
    pub footer: SealFooter,
    layout: Layout,
    pos: u64,
    end: u64,
    /// An unblocked Pack's reads stop here: the next `.dir` entry after a [`Self::seek`].
    until: u64,
    blocks: u32,
    /// Read from the first block: no [`Self::seek`], so the footer's counts can be checked.
    whole: bool,
}

impl PackBlocks {
    pub fn open(fs: &dyn Fs, path: &Path) -> Result<Self, LogError> {
        let file = fs.open(path)?;
        let header = read_header(&*file, path)?;
        let footer = read_footer(&*file, path)?;
        let layout = Layout::of(&header, path)?;
        let end = file.len() - SealFooter::LEN as u64;
        Ok(Self {
            file,
            path: path.to_owned(),
            header,
            footer,
            layout,
            pos: FileHeader::LEN as u64,
            end,
            until: end,
            blocks: 0,
            whole: true,
        })
    }

    /// The next block's header, or `None` after the last block, once a blocked Pack's block
    /// count matches the footer's (an unblocked Pack's reads are not its blocks).
    pub fn next_header(&mut self) -> Result<Option<BlockHeader>, LogError> {
        if self.pos >= self.end {
            if self.whole && self.layout != Layout::Frames && self.blocks != self.footer.block_count
            {
                return Err(inconsistent(
                    &self.path,
                    "block count disagrees with the footer",
                ));
            }
            return Ok(None);
        }
        if self.layout == Layout::Frames {
            let limit = self.until.min(self.end);
            let n = frames_read_len(&*self.file, &self.path, self.pos, limit)? as u32;
            return Ok(Some(BlockHeader {
                compressed_len: n,
                uncompressed_len: n,
                first_put_seq: NO_PUT_SEQ,
                dict_id: 0,
                crc32c: 0,
            }));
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

    /// Moves to the block at `offset`, as a `.dir` entry names it; `until` is the next entry's
    /// offset (or `u64::MAX`), where an unblocked Pack's block read stops. The blocks before it
    /// go uncounted, so the footer's counts are no longer checked.
    pub fn seek(&mut self, offset: u64, until: u64) {
        self.pos = offset;
        self.until = until;
        self.whole = false;
    }

    /// Offset of the current block's first frame: past its header in a blocked Pack.
    fn frame_at(&self) -> u64 {
        match self.layout {
            Layout::Frames => self.pos,
            Layout::Blocks(_) => self.pos + BlockHeader::LEN as u64,
        }
    }

    /// For an oversized block ([`BlockHeader::is_oversized`], F11), never read whole: its frame's
    /// first [`FRAME_HEAD_BYTES`]. In a blocked Pack it also checks the block is that one frame,
    /// raw, its header's CRC included; an unblocked Pack's oversized block is one frame by
    /// construction ([`frames_read_len`]). The body is checked by [`PackBlocks::stream`].
    pub fn read_frame_head(&mut self, block: &BlockHeader) -> Result<Vec<u8>, LogError> {
        let mut head = vec![0u8; FRAME_HEAD_BYTES];
        self.file.read_at(self.frame_at(), &mut head)?;
        if let Layout::Blocks(_) = self.layout {
            block
                .check_frame_head(&head)
                .map_err(|e| corrupt(&self.path, self.pos, e))?;
        }
        Ok(head)
    }

    /// Hands the oversized `block`'s frame to `sink` `chunk` bytes at a time, `head` (from
    /// [`PackBlocks::read_frame_head`]) first, checking its body against the CRC `head` stores,
    /// so every byte `sink` got is checked before this returns `Ok`; then moves past the block.
    pub fn stream(
        &mut self,
        block: &BlockHeader,
        head: &[u8],
        chunk: usize,
        mut sink: impl FnMut(&[u8]) -> Result<(), LogError>,
    ) -> Result<(), LogError> {
        let (at, len) = (self.frame_at(), u64::from(block.uncompressed_len));
        let head = &head[..FRAME_HEADER_BYTES];
        let body_len = u64::from(u32::from_le_bytes(head[..4].try_into().unwrap()));
        if body_len + FRAME_HEADER_BYTES as u64 != len {
            let error = FormatError::Malformed("an oversized block's frame does not fill it");
            return Err(corrupt(&self.path, at, error));
        }
        sink(head)?;
        let chunk = chunk.max(1);
        let mut buf = vec![0u8; chunk.min(body_len as usize)];
        let (mut pos, end, mut crc) = (at + FRAME_HEADER_BYTES as u64, at + len, 0);
        while pos < end {
            let piece = &mut buf[..(end - pos).min(chunk as u64) as usize];
            self.file.read_at(pos, piece)?;
            crc = crc32c::crc32c_append(crc, piece);
            sink(piece)?;
            pos += piece.len() as u64;
        }
        let stored = frame_body_crc(head);
        if crc != stored {
            let error = FormatError::BadCrc {
                stored,
                computed: crc,
            };
            return Err(corrupt(&self.path, at, error));
        }
        self.pos = end;
        self.blocks += 1;
        Ok(())
    }

    /// Reads, verifies and decompresses the block whose header [`PackBlocks::next_header`] just
    /// returned.
    pub fn read(&mut self, block: &BlockHeader) -> Result<Vec<u8>, LogError> {
        let pos = self.pos;
        let codec = match self.layout {
            Layout::Frames => {
                let raw = read_frames(&*self.file, &self.path, pos, block.compressed_len.into())?;
                self.pos += raw.len() as u64;
                self.blocks += 1;
                return Ok(raw);
            }
            Layout::Blocks(codec) => codec,
        };
        let mut stored = vec![0u8; block.compressed_len as usize];
        self.file
            .read_at(pos + BlockHeader::LEN as u64, &mut stored)?;
        block
            .verify(&stored)
            .map_err(|e| corrupt(&self.path, pos, e))?;
        let raw = decompress(codec, block, stored).ok_or_else(|| {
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

/// Bytes of a Pack [`read_pack_while`] asks the OS for ahead of the block it reads
/// ([`FsFile::will_need`]), so a build feeding on it seldom waits on a page read (thoth-ng-0q4).
const READ_AHEAD_BYTES: u64 = 8 << 20;

/// Visits every record of a Pack in order, verifying each block and the footer's counts, and
/// reads ahead of the blocks it verifies, until `visit` returns false; the rest of that block
/// is read, not visited. From `offset`, a block's ([`seq_offset`]), it visits the records from
/// that block on, the footer's counts unchecked.
pub(crate) fn read_pack_while(
    fs: &dyn Fs,
    path: &Path,
    offset: Option<u64>,
    mut visit: impl FnMut(&LogRecord) -> bool,
) -> Result<(), LogError> {
    read_pack_from(fs, path, offset, |_| Some(()), |r, _| visit(&r))
}

/// [`read_pack_while`], handing `visit` each record by value. Before an oversized block (F11)
/// is read, `hold` is asked with the bytes its read takes, and what it returns goes to `visit`
/// with the block's record; `None` stops the read there, the block unread.
pub(crate) fn read_pack_holding<H>(
    fs: &dyn Fs,
    path: &Path,
    hold: impl FnMut(u64) -> Option<H>,
    visit: impl FnMut(LogRecord, Option<H>) -> bool,
) -> Result<(), LogError> {
    read_pack_from(fs, path, None, hold, visit)
}

/// The offset of the block of Pack `pack_id` a read starts at to find every record from `seq`
/// on: the last block its `.dir` lists whose first Put is at or before `seq`, for the blocks
/// before it hold only Seqs below that Put's. `None` when no block listed is, so the read
/// starts at the Pack's start.
pub(crate) fn seq_offset(
    fs: &dyn Fs,
    segments: &Path,
    pack_id: u64,
    seq: u64,
) -> Result<Option<u64>, LogError> {
    let path = dir_path(segments, pack_id);
    let dir = read_dir(&*fs.open(&path)?, &path)?;
    Ok(dir.locate(seq).map(|e| e.offset))
}

fn read_pack_from<H>(
    fs: &dyn Fs,
    path: &Path,
    offset: Option<u64>,
    mut hold: impl FnMut(u64) -> Option<H>,
    mut visit: impl FnMut(LogRecord, Option<H>) -> bool,
) -> Result<(), LogError> {
    read_blocks(fs, path, offset, |blocks, block| {
        let pos = blocks.pos;
        let held = if block.is_oversized() {
            let Some(h) = hold(PackBlocks::read_bytes(&block)) else {
                return Ok(None);
            };
            Some(h)
        } else {
            None
        };
        let raw = blocks.read(&block)?;
        let invalid = || {
            let error = FormatError::Malformed("invalid frame inside a verified block");
            corrupt(path, pos, error)
        };
        // An oversized block is one raw frame (F11): its Put takes the read buffer over, so the
        // record is held once, not as the block and its decoding (thoth-ng-ds2.69).
        if block.is_oversized() {
            let record = LogRecord::decode_owned(raw).map_err(|_| invalid())?;
            return Ok(visit(record, held).then_some(1));
        }
        // Any invalid frame fails the read, so no search after it (ds2.31).
        let (mut at, mut more, mut records) = (0, true, 0);
        while at < raw.len() {
            let (record, len) = LogRecord::decode(&raw[at..]).map_err(|_| invalid())?;
            records += 1;
            more = more && visit(record, None);
            at += len;
        }
        Ok(more.then_some(records))
    })
}

/// [`read_pack_while`] handing `visit` each frame as stored, unparsed: its block's CRC covers it,
/// or in an unblocked Pack its own. A part of a Move's catch-up ships these (thoth-ng-yyyx.88).
pub(crate) fn read_pack_frames(
    fs: &dyn Fs,
    path: &Path,
    offset: Option<u64>,
    mut visit: impl FnMut(PeekedFrame<'_>) -> bool,
) -> Result<(), LogError> {
    read_blocks(fs, path, offset, |blocks, block| {
        let pos = blocks.pos;
        visit_frames(&blocks.read(&block)?, path, pos, &mut visit)
    })
}

/// Hands `visit` each frame of `raw`, frames at `pos` of `path` whose CRCs passed, their block's
/// or their own, until it returns false: how many there were, or `None` if it stopped.
pub(crate) fn visit_frames(
    raw: &[u8],
    path: &Path,
    pos: u64,
    visit: &mut impl FnMut(PeekedFrame<'_>) -> bool,
) -> Result<Option<u64>, LogError> {
    let (mut at, mut frames) = (0, 0);
    while at < raw.len() {
        let frame = peek_frame(&raw[at..]).ok_or_else(|| {
            let error = FormatError::Malformed("invalid frame inside a verified block");
            corrupt(path, pos, error)
        })?;
        if !visit(frame) {
            return Ok(None);
        }
        (at, frames) = (at + frame.bytes.len(), frames + 1);
    }
    Ok(Some(frames))
}

/// Reads the blocks of a Pack in order, from its start or from `offset`, a block's, reading
/// ahead of them, and hands `block` each one's header and the reader to read it with, until it
/// returns `None`. Each `Some` counts its block's records, which a read from the start checks
/// against the footer's.
fn read_blocks(
    fs: &dyn Fs,
    path: &Path,
    offset: Option<u64>,
    mut block: impl FnMut(&mut PackBlocks, BlockHeader) -> Result<Option<u64>, LogError>,
) -> Result<(), LogError> {
    let mut blocks = PackBlocks::open(fs, path)?;
    if let Some(offset) = offset {
        // Past the blocks, a read would end at once, the records from there unvisited.
        if offset >= blocks.end {
            return Err(inconsistent(path, "a .dir entry points past the blocks"));
        }
        blocks.seek(offset, u64::MAX);
    }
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
        let Some(header) = blocks.next_header()? else {
            break;
        };
        match block(&mut blocks, header)? {
            Some(n) => records += n,
            None => return Ok(()),
        }
    }
    if blocks.whole && records != blocks.footer.record_count {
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

/// A block is stored compressed only if that saves at least 1/`MIN_SAVING` of it: raw, its
/// frames can be read alone (F12). lz4 saves 7% of the soak's blocks and 4% of Cohere wiki's,
/// almost all of it in the text; text alone saves 26-33% (thoth-ng-dcg).
const MIN_SAVING: usize = 8;

/// Compressed bytes if the codec shrinks `raw` by at least 1/[`MIN_SAVING`], else `None`
/// (store raw).
fn compress(config: &PackConfig, raw: &[u8]) -> Result<Option<Vec<u8>>, LogError> {
    let out = match config.block_codec {
        BlockCodec::None => return Ok(None),
        BlockCodec::Lz4 => lz4_flex::block::compress(raw),
        BlockCodec::Zstd => {
            zstd::bulk::compress(raw, config.zstd_level).map_err(crate::fs::FsError::Io)?
        }
    };
    Ok((out.len() + raw.len() / MIN_SAVING < raw.len()).then_some(out))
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

/// A Pack written and synced, its `.dir` staged and synced.
pub(crate) struct Built {
    pub info: PackInfo,
    /// The length and CRC32C of its log and of its `.dir`, by path ([`pack_files`]).
    pub sums: [(String, FileSum); 2],
    /// Most bytes the writer and its reader held at once.
    pub peak: usize,
}

/// [`Built::sums`] of Pack `pack_id`, whose log sums to `log` and `.dir` to `dir`.
fn sums(pack_id: u64, log: FileSum, dir: FileSum) -> [(String, FileSum); 2] {
    let [log_path, dir_path] = pack_files(pack_id);
    [(log_path, log), (dir_path, dir)]
}

/// A footer before its first frame: the Pack covers nothing yet.
fn empty_footer(first_seq: u64) -> SealFooter {
    SealFooter {
        record_count: 0,
        last_seq: first_seq - 1,
        min_put_seq: NO_PUT_SEQ,
        max_put_seq: NO_PUT_SEQ,
        max_committed_at_ms: 0,
        block_count: 0,
    }
}

/// Counts a frame of `kind` at `seq` into `footer`; returns its put_seq, or [`NO_PUT_SEQ`].
fn count(footer: &mut SealFooter, seq: u64, kind: FrameKind) -> u64 {
    footer.record_count += 1;
    footer.last_seq = seq;
    let put_seq = match kind {
        FrameKind::Put => seq,
        FrameKind::Commit { committed_at_ms } => {
            footer.max_committed_at_ms = footer.max_committed_at_ms.max(committed_at_ms);
            NO_PUT_SEQ
        }
        FrameKind::Other => NO_PUT_SEQ,
    };
    if put_seq != NO_PUT_SEQ {
        if footer.min_put_seq == NO_PUT_SEQ {
            footer.min_put_seq = put_seq;
        }
        footer.max_put_seq = put_seq;
    }
    put_seq
}

/// Creates the staged `.dir` of the Pack `header` names, holding its file header: its frame
/// tables, then [`finish_dir`]'s index, follow. With what it sums to as it is written.
fn create_dir(
    fs: &dyn Fs,
    segments: &Path,
    header: &FileHeader,
) -> Result<(Box<dyn FsFile>, Sum), LogError> {
    let header = FileHeader {
        block_codec: 0,
        ..*header
    };
    let sum = Sum::default();
    let out = fs.create(&staged(&dir_path(segments, header.pack_id)))?;
    let mut out = summed(out, sum.clone());
    out.append(&header.encode(FileKind::BlockDirectory))?;
    Ok((out, sum))
}

/// Appends the index of `entries` to a staged `.dir` and syncs it (crash point `point`).
fn finish_dir(
    fs: &dyn Fs,
    mut out: Box<dyn FsFile>,
    entries: &[DirEntry],
    point: &str,
) -> Result<(), LogError> {
    out.append(&BlockDirectory::encode_index(entries))?;
    out.sync_data()?;
    drop(out);
    fs.crash_point(point)?;
    Ok(())
}

/// The `.dir` at `path`, its header and index read (three small reads); its frame tables stay
/// on disk, read one block's at a time.
pub(crate) fn read_dir(file: &dyn FsFile, path: &Path) -> Result<BlockDirectory, LogError> {
    let len = file.len();
    let min = (FileHeader::LEN + BlockDirectory::TRAILER_LEN) as u64;
    if len < min {
        let error = FormatError::Truncated {
            needed: min as usize,
            available: len as usize,
        };
        return Err(corrupt(path, 0, error));
    }
    let mut header = [0u8; FileHeader::LEN];
    file.read_at(0, &mut header)?;
    let mut trailer = [0u8; BlockDirectory::TRAILER_LEN];
    let at = len - trailer.len() as u64;
    file.read_at(at, &mut trailer)?;
    let n = BlockDirectory::index_len(&trailer, len).map_err(|e| corrupt(path, at, e))?;
    let mut index = vec![0u8; n];
    file.read_at(len - n as u64, &mut index)?;
    BlockDirectory::decode_index(&header, &index, len).map_err(|e| corrupt(path, 0, e))
}

/// Writes one blocked Pack: compaction's. Blocks: one closes once it reaches
/// `block_target_min_bytes`, and a frame that would push it past `block_target_max_bytes`
/// starts a new one, so an oversized record sits alone. A block stored raw gets a frame table,
/// so gets and rerank read its frames alone (F12).
pub(crate) struct PackBuilder<'a> {
    config: &'a PackConfig,
    header: FileHeader,
    out: Box<dyn FsFile>,
    /// What `out` sums to as it is written.
    sum: Sum,
    path: PathBuf,
    block: Vec<u8>,
    block_first_put: u64,
    table: Table,
    entries: Vec<DirEntry>,
    footer: SealFooter,
    /// Most bytes held at once by the builder's buffers.
    peak: usize,
}

impl<'a> PackBuilder<'a> {
    /// Creates `doc-{header.pack_id}.pack.tmp` holding the Pack header. `header.first_seq` is the
    /// first Seq the Pack covers.
    pub fn create(
        fs: &dyn Fs,
        segments: &Path,
        header: &FileHeader,
        config: &'a PackConfig,
    ) -> Result<Self, LogError> {
        let header = FileHeader {
            block_codec: config.block_codec.id(),
            ..*header
        };
        let path = pack_path(segments, header.pack_id);
        let sum = Sum::default();
        let mut out = summed(fs.create(&staged(&path))?, sum.clone());
        out.append(&header.encode(FileKind::Pack))?;
        Ok(Self {
            config,
            header,
            out,
            sum,
            path,
            // Fixed size: a block never grows past the target max, so this never reallocates and
            // `working_bytes` bounds it.
            block: Vec::with_capacity(config.block_target_max_bytes as usize),
            block_first_put: NO_PUT_SEQ,
            table: Table::new(create_dir(fs, segments, &header)?),
            entries: Vec::new(),
            footer: empty_footer(header.first_seq),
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

    /// Notes the buffers held now: the block's and `transient`.
    fn report(&mut self, transient: usize) {
        self.peak = self.peak.max(self.block.capacity() + transient);
    }

    pub fn add(&mut self, frame: &[u8], seq: u64, kind: FrameKind) -> Result<(), LogError> {
        let max = self.config.block_target_max_bytes;
        if !self.block.is_empty() && (self.block.len() + frame.len()) as u64 > max {
            self.flush()?;
        }
        let put_seq = count(&mut self.footer, seq, kind);
        // A raw block's frames follow its header: slots count from the header (F12).
        let head = BlockHeader::LEN as u64;
        if frame.len() as u64 > max {
            // An oversized record is its own raw block (F11), written straight from the reader's
            // buffer so it is held once. shortcut: never compressed; compressing records over
            // 256 KiB needs chunked blocks, a format change.
            self.report(0);
            if put_seq != NO_PUT_SEQ {
                self.table.add(0, head, frame.len() as u64);
            }
            return self.emit(frame, put_seq, None);
        }
        if self.block_first_put == NO_PUT_SEQ {
            self.block_first_put = put_seq;
        }
        if put_seq != NO_PUT_SEQ {
            let at = head + self.block.len() as u64;
            self.table
                .add(put_seq - self.block_first_put, at, frame.len() as u64);
        }
        self.block.extend_from_slice(frame);
        if self.block.len() as u64 >= self.config.block_target_min_bytes {
            self.flush()?;
        }
        Ok(())
    }

    /// Adds the oversized frame of `input`'s current `block` as a raw block of its own, copied
    /// `block_target_max_bytes` at a time and checked on the way ([`PackBlocks::stream`]): no
    /// one holds it whole. `head` is its first bytes, from [`PackBlocks::read_frame_head`].
    pub fn add_streamed(
        &mut self,
        input: &mut PackBlocks,
        block: &BlockHeader,
        head: &[u8],
        seq: u64,
        kind: FrameKind,
    ) -> Result<(), LogError> {
        self.flush()?;
        let put_seq = count(&mut self.footer, seq, kind);
        let at = self.out.len();
        let header =
            BlockHeader::for_frame(put_seq, head).map_err(|e| corrupt(&self.path, at, e))?;
        if put_seq != NO_PUT_SEQ {
            let len = u64::from(header.uncompressed_len);
            self.table.add(0, BlockHeader::LEN as u64, len);
            self.table.close(&mut self.entries, put_seq, at, true)?;
        }
        self.out.append(&header.encode())?;
        let chunk = self.config.block_target_max_bytes as usize;
        self.report(chunk);
        let out = &mut self.out;
        input.stream(block, head, chunk, |piece| Ok(out.append(piece)?))?;
        self.footer.block_count += 1;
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
            // A compressed block is read whole: no frame table.
            let raw = compressed.is_none();
            let at = self.out.len();
            self.table
                .close(&mut self.entries, first_put_seq, at, raw)?;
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
        let mut footer = self.footer;
        footer.last_seq = last_seq;
        let mut out = self.out;
        out.append(&footer.encode())?;
        out.sync_data()?;
        let bytes = out.len();
        drop(out);
        fs.crash_point(points[0])?;
        finish_dir(fs, self.table.dir, &self.entries, points[1])?;
        Ok(Built {
            info: info(&self.header, &footer, bytes),
            sums: sums(self.header.pack_id, self.sum.get(), self.table.sum.get()),
            peak: self.peak,
        })
    }
}

fn info(header: &FileHeader, footer: &SealFooter, bytes: u64) -> PackInfo {
    PackInfo {
        pack_id: header.pack_id,
        first_seq: header.first_seq,
        last_seq: footer.last_seq,
        min_put_seq: footer.min_put_seq,
        max_put_seq: footer.max_put_seq,
        record_count: footer.record_count,
        block_count: footer.block_count,
        bytes,
        max_committed_at_ms: footer.max_committed_at_ms,
    }
}

/// The blocks of an unblocked Pack, cut over the frames where they lie by the builder's rules
/// (L8), and its footer: what the seal adds to the log. Each block's frame table goes to the
/// staged `.dir` as the block closes, so the seal holds one block's.
struct FrameBlocks {
    min: u64,
    max: u64,
    footer: SealFooter,
    table: Table,
    entries: Vec<DirEntry>,
    /// The open block's offset, bytes and first Put.
    start: u64,
    len: u64,
    first_put: u64,
}

impl FrameBlocks {
    fn add(&mut self, offset: u64, len: u64, seq: u64, kind: FrameKind) -> Result<(), LogError> {
        let put_seq = count(&mut self.footer, seq, kind);
        if self.len > 0 && self.len + len > self.max {
            self.close()?;
        }
        if self.len == 0 {
            self.start = offset;
        }
        if self.first_put == NO_PUT_SEQ {
            self.first_put = put_seq;
        }
        if put_seq != NO_PUT_SEQ {
            let at = offset - self.start;
            self.table.add(put_seq - self.first_put, at, len);
        }
        self.len += len;
        // An oversized frame closes the block it starts, so it sits alone.
        if self.len >= self.min {
            self.close()?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), LogError> {
        if self.len == 0 {
            return Ok(());
        }
        if self.first_put != NO_PUT_SEQ {
            let (first_put, start) = (self.first_put, self.start);
            self.table
                .close(&mut self.entries, first_put, start, true)?;
        }
        self.footer.block_count += 1;
        (self.len, self.first_put) = (0, NO_PUT_SEQ);
        Ok(())
    }
}

/// The open block's frame table (F12), appended to the staged `.dir` as its block closes, so a
/// writer holds one block's slots.
struct Table {
    dir: Box<dyn FsFile>,
    /// What `dir` sums to as it is written.
    sum: Sum,
    slots: Vec<FrameSlot>,
    /// Until one of the block's Puts overflows a slot's fields, which leaves the block without
    /// a table (read whole).
    fits: bool,
}

impl Table {
    fn new((dir, sum): (Box<dyn FsFile>, Sum)) -> Self {
        Self {
            dir,
            sum,
            slots: Vec::new(),
            fits: true,
        }
    }

    /// A Put frame of the open block: its put_seq less the block's first, offset and length.
    fn add(&mut self, seq_delta: u64, offset: u64, len: u64) {
        let slot = (|| {
            Some(FrameSlot {
                seq_delta: u32::try_from(seq_delta).ok()?,
                offset: u32::try_from(offset).ok()?,
                len: u32::try_from(len).ok()?,
            })
        })();
        match slot {
            Some(s) => self.slots.push(s),
            None => self.fits = false,
        }
    }

    /// Lists the block at `offset` led by `first_put` in `entries`, with its table if `keep`
    /// and every slot fits, and starts the next block's.
    fn close(
        &mut self,
        entries: &mut Vec<DirEntry>,
        first_put: u64,
        offset: u64,
        keep: bool,
    ) -> Result<(), LogError> {
        let start = entries.last().map_or(0, |e| e.frames_end);
        let end = u32::try_from(self.slots.len())
            .ok()
            .and_then(|n| start.checked_add(n))
            .filter(|_| self.fits && keep);
        let table = end.map_or_else(Vec::new, |_| FrameSlot::encode_table(&self.slots));
        self.dir.append(&table)?;
        entries.push(DirEntry {
            first_put_seq: first_put,
            offset,
            frames_end: end.unwrap_or(start),
            frames_crc: crc32c::crc32c(&table),
        });
        self.slots.clear();
        self.fits = true;
        Ok(())
    }
}

/// Seals the rotated log at `log_path` (its committed `[header, committed_len)`) in place into
/// Pack `header.pack_id`, durably, rewriting none of its frames: append the footer and sync the
/// log, stage and sync the `.dir`, rename the `.dir`, sync `segments/`, rename the log into
/// `segments/` as the `.pack`, sync `segments/`. The Pack is durable once
/// `seal.segments_synced` passes. Until then the next open finds the log under its sealing name,
/// perhaps with the footer or part of it, which this seal cuts before it appends its own.
pub(crate) fn seal(
    fs: &dyn Fs,
    (log, log_path): (&mut dyn FsFile, &Path),
    header: &FileHeader,
    committed_len: u64,
    segments: &Path,
    config: &PackConfig,
    pool: &PoolHold,
) -> Result<Built, LogError> {
    if header.block_codec != FRAMES_LAYOUT {
        return Err(inconsistent(
            log_path,
            format!(
                "a log with block codec {} cannot be sealed in place",
                header.block_codec
            ),
        ));
    }
    let mut blocks = FrameBlocks {
        min: config.block_target_min_bytes,
        max: config.block_target_max_bytes,
        footer: empty_footer(header.first_seq),
        table: Table::new(create_dir(fs, segments, header)?),
        entries: Vec::new(),
        start: 0,
        len: 0,
        first_put: NO_PUT_SEQ,
    };
    let chunk = config.block_target_max_bytes as usize;
    // An oversized frame is checked in pieces, never held: the seal needs only its Seq and kind.
    let mut reader = FrameReader::streaming(
        &*log,
        FileHeader::LEN as u64,
        committed_len,
        chunk,
        BLOCK_TARGET_MAX_BYTES,
    );
    loop {
        let frame = match reader.next_frame() {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(ReadError::Fs(e)) => return Err(e.into()),
            Err(ReadError::Invalid { offset, error }) => {
                return Err(corrupt(log_path, offset, error))
            }
        };
        pool.set_seal(reader.buffered_bytes() as u64);
        let kind = match (&frame.record, frame.kind) {
            (Some(record), _) => FrameKind::of(&record.body),
            // A streamed frame is a mutation, never a BatchCommit.
            (None, RecordKind::Put) => FrameKind::Put,
            (None, _) => FrameKind::Other,
        };
        blocks.add(frame.offset, frame.len, frame.seq, kind)?;
    }
    let (peak, frames_crc) = (reader.peak_bytes(), reader.crc());
    pool.set_seal(0);
    blocks.close()?;
    let footer = blocks.footer;
    if log.len() > committed_len {
        log.set_len(committed_len)?;
    }
    log.append(&footer.encode())?;
    log.sync_data()?;
    // Its frames were summed as the blocks were cut over them: only its header is read for it.
    let mut head = [0u8; FileHeader::LEN];
    log.read_at(0, &mut head)?;
    let frames = committed_len as usize - head.len();
    let crc = crc32c::crc32c_combine(crc32c::crc32c(&head), frames_crc, frames);
    let crc = crc32c::crc32c_append(crc, &footer.encode());
    fs.crash_point("seal.pack_synced")?;
    finish_dir(fs, blocks.table.dir, &blocks.entries, "seal.dir_synced")?;
    install(fs, segments, header.pack_id, "dir")?;
    fs.crash_point("seal.dir_renamed")?;
    // The Pack's id is below the active log's, where open lists Packs and refuses one without
    // its .dir, and a power cut may keep any subset of unsynced renames (S5).
    fs.sync_dir(segments)?;
    fs.crash_point("seal.dirs_synced")?;
    // Readers holding the log's handle keep reading it under its new name.
    fs.rename(log_path, &pack_path(segments, header.pack_id))?;
    fs.crash_point("seal.pack_renamed")?;
    fs.sync_dir(segments)?;
    fs.crash_point("seal.segments_synced")?;
    Ok(Built {
        info: info(header, &footer, log.len()),
        sums: sums(header.pack_id, (log.len(), crc), blocks.table.sum.get()),
        peak,
    })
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

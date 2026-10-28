//! Sealing the active log into a Pack, reading Packs back, and listing them on open.
use super::active::{check_identity, inconsistent, read_header};
use super::frames::{FrameReader, ReadError};
use super::{LogError, ShardIdentity};
use crate::config::{BlockCodec, PackConfig};
use crate::fs::{Fs, FsFile};
use metrics::Gauge;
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

/// Lists the sealed Packs, after removing what an interrupted seal left: staged files, and any
/// file of the Pack being sealed from the active log (`id >= active_pack_id`). The active log
/// still holds those records, and a later seal rewrites the Pack.
pub(crate) fn open_packs(
    fs: &dyn Fs,
    segments: &Path,
    identity: &ShardIdentity,
    active_pack_id: u64,
) -> Result<Vec<PackInfo>, LogError> {
    let names = fs.list(segments)?;
    let mut removed = false;
    let mut packs = Vec::new();
    let mut dirs = Vec::new();
    for name in &names {
        let Some((id, ext, is_staged)) = parse_name(name) else {
            continue;
        };
        if is_staged || id >= active_pack_id {
            tracing::warn!(name, "removing the output of an interrupted seal");
            fs.remove(&segments.join(name))?;
            removed = true;
        } else if ext == "pack" {
            packs.push(id);
        } else {
            dirs.push(id);
        }
    }
    if removed {
        fs.sync_dir(segments)?;
    }
    packs.sort_unstable();
    packs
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
        .collect()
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

/// Visits every record of a Pack in order, verifying each block and the footer's counts.
pub(crate) fn read_pack(
    fs: &dyn Fs,
    path: &Path,
    mut visit: impl FnMut(&LogRecord),
) -> Result<(), LogError> {
    let file = fs.open(path)?;
    let header = read_header(&*file, path)?;
    let footer = read_footer(&*file, path)?;
    let codec = BlockCodec::from_id(header.block_codec)
        .ok_or_else(|| inconsistent(path, format!("unknown block codec {}", header.block_codec)))?;
    let end = file.len() - SealFooter::LEN as u64;
    let (mut pos, mut blocks, mut records) = (FileHeader::LEN as u64, 0u32, 0u64);
    while pos < end {
        let mut head = [0u8; BlockHeader::LEN];
        file.read_at(pos, &mut head)?;
        let block = BlockHeader::decode(&head).map_err(|e| corrupt(path, pos, e))?;
        let mut stored = vec![0u8; block.compressed_len as usize];
        file.read_at(pos + BlockHeader::LEN as u64, &mut stored)?;
        block.verify(&stored).map_err(|e| corrupt(path, pos, e))?;
        let raw = decompress(codec, &block, stored).ok_or_else(|| {
            corrupt(
                path,
                pos,
                FormatError::Malformed("block does not decompress"),
            )
        })?;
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
        pos += (BlockHeader::LEN + stored_len(&block)) as u64;
        blocks += 1;
    }
    if blocks != footer.block_count || records != footer.record_count {
        return Err(inconsistent(
            path,
            "block or record count disagrees with the footer",
        ));
    }
    Ok(())
}

fn stored_len(block: &BlockHeader) -> usize {
    block.compressed_len as usize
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

/// Builds blocks: one closes once it reaches `block_target_min_bytes`, and a frame that would
/// push it past `block_target_max_bytes` starts a new one, so an oversized record sits alone.
struct PackBuilder<'a> {
    config: &'a PackConfig,
    out: Box<dyn FsFile>,
    path: PathBuf,
    block: Vec<u8>,
    block_first_put: u64,
    entries: Vec<DirEntry>,
    footer: SealFooter,
    pool: &'a Gauge,
}

impl PackBuilder<'_> {
    fn add(&mut self, frame: &[u8], record: &LogRecord) -> Result<(), LogError> {
        if !self.block.is_empty()
            && (self.block.len() + frame.len()) as u64 > self.config.block_target_max_bytes
        {
            self.flush()?;
        }
        self.block.extend_from_slice(frame);
        let f = &mut self.footer;
        f.record_count += 1;
        f.last_seq = record.seq;
        if matches!(record.body, RecordBody::Put(_)) {
            if self.block_first_put == NO_PUT_SEQ {
                self.block_first_put = record.seq;
            }
            if f.min_put_seq == NO_PUT_SEQ {
                f.min_put_seq = record.seq;
            }
            f.max_put_seq = record.seq;
        }
        if self.block.len() as u64 >= self.config.block_target_min_bytes {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), LogError> {
        if self.block.is_empty() {
            return Ok(());
        }
        // shortcut: an oversized single-record block is stored raw so sealing holds one block
        // buffer, not two; compress it once ds2.13 streams oversized blocks.
        let compressed = if self.block.len() as u64 <= self.config.block_target_max_bytes {
            compress(self.config, &self.block)?
        } else {
            None
        };
        self.pool
            .set((self.block.capacity() + compressed.as_ref().map_or(0, Vec::capacity)) as f64);
        let stored = compressed.as_deref().unwrap_or(&self.block);
        let header = BlockHeader::new(self.block_first_put, 0, self.block.len() as u32, stored)
            .map_err(|e| corrupt(&self.path, self.out.len(), e))?;
        if self.block_first_put != NO_PUT_SEQ {
            self.entries.push(DirEntry {
                first_put_seq: self.block_first_put,
                offset: self.out.len(),
            });
        }
        self.out.append(&header.encode())?;
        self.out.append(stored)?;
        self.footer.block_count += 1;
        self.block.clear();
        self.block_first_put = NO_PUT_SEQ;
        Ok(())
    }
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
    pool: &Gauge,
) -> Result<PackInfo, LogError> {
    let pack = pack_path(segments, header.pack_id);
    let dir = dir_path(segments, header.pack_id);
    let pack_header = FileHeader {
        block_codec: config.block_codec.id(),
        ..*header
    };
    let mut out = fs.create(&staged(&pack))?;
    out.append(&pack_header.encode(FileKind::Pack))?;
    let mut builder = PackBuilder {
        config,
        out,
        path: pack.clone(),
        block: Vec::new(),
        block_first_put: NO_PUT_SEQ,
        entries: Vec::new(),
        footer: SealFooter {
            record_count: 0,
            last_seq: header.first_seq - 1,
            min_put_seq: NO_PUT_SEQ,
            max_put_seq: NO_PUT_SEQ,
            block_count: 0,
        },
        pool,
    };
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
        builder.add(reader.last_frame_bytes(), &frame.record)?;
    }
    builder.flush()?;
    pool.set(0.0);
    let footer = builder.footer;
    let mut out = builder.out;
    out.append(&footer.encode())?;
    out.sync_data()?;
    let bytes = out.len();
    drop(out);
    fs.crash_point("seal.pack_synced")?;

    let directory = BlockDirectory {
        header: FileHeader {
            block_codec: 0,
            ..*header
        },
        entries: builder.entries,
    };
    let mut out = fs.create(&staged(&dir))?;
    out.append(&directory.encode())?;
    out.sync_data()?;
    drop(out);
    fs.crash_point("seal.dir_synced")?;
    fs.rename(&staged(&dir), &dir)?;
    fs.crash_point("seal.dir_renamed")?;
    fs.rename(&staged(&pack), &pack)?;
    fs.crash_point("seal.pack_renamed")?;
    fs.sync_dir(segments)?;
    fs.crash_point("seal.segments_synced")?;
    Ok(PackInfo {
        pack_id: header.pack_id,
        first_seq: header.first_seq,
        last_seq: footer.last_seq,
        min_put_seq: footer.min_put_seq,
        max_put_seq: footer.max_put_seq,
        record_count: footer.record_count,
        block_count: footer.block_count,
        bytes,
    })
}

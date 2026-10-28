//! Sealing the active log into a Pack, reading Packs back, and listing them on open.
use super::active::{check_identity, inconsistent, read_header};
use super::frames::{FrameReader, ReadError};
use super::metrics::LogMetrics;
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
        pos += (BlockHeader::LEN + block.compressed_len as usize) as u64;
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
    /// Bytes the frame reader holds right now.
    reader_bytes: usize,
    /// Most bytes held at once by the seal's buffers.
    peak: usize,
}

impl PackBuilder<'_> {
    /// Reports every seal buffer held now: the reader's, the block's and `transient`.
    fn report(&mut self, transient: usize) {
        let held = self.reader_bytes + self.block.capacity() + transient;
        self.pool.set(held as f64);
        self.peak = self.peak.max(held);
    }

    fn add(&mut self, frame: &[u8], record: &LogRecord) -> Result<(), LogError> {
        let max = self.config.block_target_max_bytes;
        if !self.block.is_empty() && (self.block.len() + frame.len()) as u64 > max {
            self.flush()?;
        }
        let f = &mut self.footer;
        f.record_count += 1;
        f.last_seq = record.seq;
        let put_seq = match &record.body {
            RecordBody::Put(_) => record.seq,
            RecordBody::BatchCommit(c) => {
                f.max_committed_at_ms = f.max_committed_at_ms.max(c.committed_at_ms);
                NO_PUT_SEQ
            }
            _ => NO_PUT_SEQ,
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
    metrics: &LogMetrics,
) -> Result<PackInfo, LogError> {
    let pool = &metrics.seal_pool;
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
            max_committed_at_ms: 0,
            block_count: 0,
        },
        pool,
        reader_bytes: 0,
        peak: 0,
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
        builder.reader_bytes = reader.buffered_bytes();
        builder.add(reader.last_frame_bytes(), &frame.record)?;
    }
    builder.flush()?;
    pool.set(0.0);
    metrics.seal_peak.set(builder.peak as f64);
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
        max_committed_at_ms: footer.max_committed_at_ms,
    })
}

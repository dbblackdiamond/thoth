//! The active log: creation, committed-prefix recovery and scanning.
use super::frames::{FrameReader, ReadError};
use super::{LogError, ShardIdentity};
use crate::fs::{Fs, FsFile};
use std::path::Path;
use thoth_format::{scan_frames, FileHeader, FileKind, LogRecord, RecordBody, Tail};

pub(crate) const ACTIVE_LOG: &str = "active.log";
/// A new active log is staged here, synced, then renamed over the old one.
const NEXT_LOG: &str = "active.log.next";

/// Removes a staged next log left by a crash; returns whether an active log exists.
pub(crate) fn prepare_dir(fs: &dyn Fs, docs: &Path) -> Result<bool, LogError> {
    let names = fs.list(docs)?;
    if names.iter().any(|n| n == NEXT_LOG) {
        fs.remove(&docs.join(NEXT_LOG))?;
        fs.sync_dir(docs)?;
    }
    Ok(names.iter().any(|n| n == ACTIVE_LOG))
}

/// Installs an empty active log holding only `header`. It is staged and synced before the
/// rename, so an active log that exists always has a whole header.
pub(crate) fn create(
    fs: &dyn Fs,
    docs: &Path,
    header: &FileHeader,
) -> Result<Box<dyn FsFile>, LogError> {
    let next = docs.join(NEXT_LOG);
    let mut file = fs.create(&next)?;
    file.append(&header.encode(FileKind::Pack))?;
    file.sync_data()?;
    fs.crash_point("active.next_synced")?;
    fs.rename(&next, &docs.join(ACTIVE_LOG))?;
    fs.crash_point("active.renamed")?;
    fs.sync_dir(docs)?;
    fs.crash_point("active.dir_synced")?;
    Ok(file)
}

pub(crate) struct Recovered {
    pub file: Box<dyn FsFile>,
    pub header: FileHeader,
    pub committed_seq: u64,
    pub committed_len: u64,
    /// Sparse `(seq, offset)` frame index of the committed prefix, see [`ActiveIndex`].
    pub index: ActiveIndex,
}

/// Where point reads start scanning the active log: a frame's Seq and offset, at least `stride`
/// bytes apart (`pack.block_target_min_bytes`), so a read scans about one block.
pub(crate) struct ActiveIndex {
    pub entries: Vec<(u64, u64)>,
    stride: u64,
}

impl ActiveIndex {
    pub fn new(stride: u64) -> Self {
        Self {
            entries: Vec::new(),
            stride,
        }
    }

    pub fn note(&mut self, seq: u64, offset: u64) {
        if self
            .entries
            .last()
            .is_none_or(|&(_, last)| offset - last >= self.stride)
        {
            self.entries.push((seq, offset));
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Offset of the last indexed frame at or before `seq`.
    pub fn start_for(&self, seq: u64) -> Option<u64> {
        let i = self.entries.partition_point(|&(s, _)| s <= seq);
        i.checked_sub(1).map(|i| self.entries[i].1)
    }
}

/// Opens the active log at its committed prefix. An incomplete trailing Batch or a torn tail is
/// cut off and the cut synced; corruption followed by valid frames refuses to open (F5).
pub(crate) fn recover(
    fs: &dyn Fs,
    path: &Path,
    identity: &ShardIdentity,
    chunk: usize,
    index_stride: u64,
) -> Result<Recovered, LogError> {
    let mut file = fs.open_append(path)?;
    let len = file.len();
    let mut index = ActiveIndex::new(index_stride);
    let (header, end) = scan_log(&*file, path, len, chunk, |offset, r| {
        index.note(r.seq, offset)
    })?;
    // Frames past the committed prefix are cut below.
    index.entries.retain(|&(seq, _)| seq <= end.committed_seq);
    check_identity(&header, identity, path)?;
    if end.committed_len < len {
        tracing::warn!(
            path = %path.display(),
            committed_len = end.committed_len,
            len,
            "cutting the uncommitted tail of the active log"
        );
        file.set_len(end.committed_len)?;
        file.sync_data()?;
    }
    Ok(Recovered {
        file,
        header,
        committed_seq: end.committed_seq,
        committed_len: end.committed_len,
        index,
    })
}

/// Visits the records of `[header, end)`, which must hold only committed Batches.
pub(crate) fn scan(
    file: &dyn FsFile,
    path: &Path,
    end: u64,
    chunk: usize,
    mut visit: impl FnMut(&LogRecord),
) -> Result<(), LogError> {
    let (_, scanned) = scan_log(file, path, end, chunk, |_, r| visit(r))?;
    if scanned.committed_len != end {
        return Err(inconsistent(path, "committed range ends inside a Batch"));
    }
    Ok(())
}

pub(crate) fn check_identity(
    header: &FileHeader,
    identity: &ShardIdentity,
    path: &Path,
) -> Result<(), LogError> {
    if (
        header.tenant_id,
        header.collection_id,
        header.origin_shard_id,
    ) != (
        identity.tenant_id,
        identity.collection_id,
        identity.shard_id,
    ) {
        return Err(inconsistent(path, "file belongs to another Shard"));
    }
    Ok(())
}

pub(crate) fn inconsistent(path: &Path, reason: impl Into<String>) -> LogError {
    LogError::Inconsistent {
        path: path.to_owned(),
        reason: reason.into(),
    }
}

pub(crate) fn read_header(file: &dyn FsFile, path: &Path) -> Result<FileHeader, LogError> {
    let mut buf = [0u8; FileHeader::LEN];
    if file.len() < FileHeader::LEN as u64 {
        return Err(LogError::Corrupt {
            path: path.to_owned(),
            offset: 0,
            error: thoth_format::FormatError::Truncated {
                needed: FileHeader::LEN,
                available: file.len() as usize,
            },
        });
    }
    file.read_at(0, &mut buf)?;
    FileHeader::decode(&buf, FileKind::Pack).map_err(|error| LogError::Corrupt {
        path: path.to_owned(),
        offset: 0,
        error,
    })
}

struct ScanEnd {
    /// End of the last complete Batch.
    committed_len: u64,
    committed_seq: u64,
}

struct OpenBatch {
    op_id: Vec<u8>,
    expected: u32,
    count: u32,
    crc: u32,
}

/// Walks the frames of `[header, end)`, checking Seq order and Batch framing, and finds where
/// the committed prefix ends.
fn scan_log(
    file: &dyn FsFile,
    path: &Path,
    end: u64,
    chunk: usize,
    mut visit: impl FnMut(u64, &LogRecord),
) -> Result<(FileHeader, ScanEnd), LogError> {
    let header = read_header(file, path)?;
    let mut reader = FrameReader::new(file, FileHeader::LEN as u64, end, chunk);
    let mut next_seq = header.first_seq;
    let mut committed = ScanEnd {
        committed_len: FileHeader::LEN as u64,
        committed_seq: header.first_seq - 1,
    };
    let mut open: Option<OpenBatch> = None;
    loop {
        let frame = match reader.next_frame() {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(ReadError::Fs(e)) => return Err(e.into()),
            Err(ReadError::Invalid { offset, error }) => {
                classify_invalid(file, path, offset, end, error)?;
                break;
            }
        };
        let record = &frame.record;
        if record.seq != next_seq {
            return Err(inconsistent(
                path,
                format!(
                    "Seq {} at offset {} where {next_seq} was expected",
                    record.seq, frame.offset
                ),
            ));
        }
        next_seq += 1;
        match &record.body {
            RecordBody::BatchStart(start) => {
                if open.is_some() {
                    return Err(inconsistent(path, "BatchStart inside an open Batch"));
                }
                open = Some(OpenBatch {
                    op_id: start.op_id.clone(),
                    expected: start.expected_count,
                    count: 0,
                    crc: 0,
                });
            }
            RecordBody::BatchCommit(commit) => {
                let batch = open
                    .take()
                    .ok_or_else(|| inconsistent(path, "BatchCommit outside a Batch"))?;
                if commit.op_id != batch.op_id
                    || commit.actual_count != batch.count
                    || batch.count != batch.expected
                    || commit.batch_crc32c != batch.crc
                {
                    return Err(inconsistent(
                        path,
                        format!("BatchCommit at Seq {} does not match its Batch", record.seq),
                    ));
                }
                committed = ScanEnd {
                    committed_len: frame.offset + frame.len,
                    committed_seq: record.seq,
                };
            }
            _ => {
                let batch = open
                    .as_mut()
                    .ok_or_else(|| inconsistent(path, "mutation outside a Batch"))?;
                batch.count += 1;
                batch.crc = batch_crc_append(batch.crc, frame.body_crc);
            }
        }
        visit(frame.offset, record);
    }
    Ok((header, committed))
}

/// The batch checksum is the CRC32C of the mutation frames' body CRCs, little-endian, in order.
pub(crate) fn batch_crc_append(crc: u32, frame_body_crc: u32) -> u32 {
    crc32c::crc32c_append(crc, &frame_body_crc.to_le_bytes())
}

/// An invalid frame is a torn tail unless a valid frame follows it (F5).
///
/// shortcut: reads the rest of the log into memory; bounded by `log.seal_size_bytes` plus one
/// group, and only on the open path after a crash. Stream it if seal sizes grow.
fn classify_invalid(
    file: &dyn FsFile,
    path: &Path,
    offset: u64,
    end: u64,
    error: thoth_format::FormatError,
) -> Result<(), LogError> {
    let mut rest = vec![0u8; (end - offset) as usize];
    file.read_at(offset, &mut rest)?;
    match scan_frames(&rest, |_, _| {}).tail {
        Tail::Corrupt { .. } => Err(LogError::Corrupt {
            path: path.to_owned(),
            offset,
            error,
        }),
        Tail::Torn | Tail::Clean => Ok(()),
    }
}

//! The active log: creation, committed-prefix recovery and scanning.
use super::frames::{FrameReader, ReadError};
use super::{pack, LogError, ShardIdentity};
use crate::fs::{Fs, FsFile};
use std::path::{Path, PathBuf};
use thoth_format::{FileHeader, FileKind, LogRecord, PeekedFrame, RecordBody};

pub(crate) const ACTIVE_LOG: &str = "active.log";
/// A new active log is staged here, synced, then renamed over the old one.
const NEXT_LOG: &str = "active.log.next";
/// A rotated active log waits here while the background worker seals it into a Pack.
pub(crate) const SEALING_LOG: &str = "sealing.log";

/// What the docs directory holds once [`prepare_dir`] has repaired it.
pub(crate) struct Logs {
    pub active: bool,
    pub sealing: bool,
}

/// Repairs what a crash can leave of a rotation, before anything is read: a rotation whose
/// second rename was lost (a sealing log but no active log) is rolled back by renaming the
/// sealing log back, since no Batch can have reached a new active log before the rotation was
/// durable. Then a staged next log is removed.
pub(crate) fn prepare_dir(fs: &dyn Fs, docs: &Path) -> Result<Logs, LogError> {
    let mut names = fs.list(docs)?;
    let has = |names: &[String], n: &str| names.iter().any(|m| m == n);
    if !has(&names, ACTIVE_LOG) && has(&names, SEALING_LOG) {
        tracing::warn!("rolling back an interrupted rotation of the active log");
        fs.rename(&docs.join(SEALING_LOG), &docs.join(ACTIVE_LOG))?;
        fs.sync_dir(docs)?;
        names = fs.list(docs)?;
    }
    if has(&names, NEXT_LOG) {
        fs.remove(&docs.join(NEXT_LOG))?;
        fs.sync_dir(docs)?;
    }
    Ok(Logs {
        active: has(&names, ACTIVE_LOG),
        sealing: has(&names, SEALING_LOG),
    })
}

/// Rotates the active log: stages the next one, renames the active log to its sealing name and
/// makes that durable, then installs the next one. The directory sync between the renames keeps
/// a power cut that loses the first rename from letting the second overwrite the old log (S5).
pub(crate) fn rotate(
    fs: &dyn Fs,
    docs: &Path,
    header: &FileHeader,
) -> Result<Box<dyn FsFile>, LogError> {
    let file = stage(fs, docs, header)?;
    fs.rename(&docs.join(ACTIVE_LOG), &docs.join(SEALING_LOG))?;
    fs.crash_point("rotate.sealing_renamed")?;
    fs.sync_dir(docs)?;
    fs.crash_point("rotate.sealing_synced")?;
    install(fs, docs)?;
    finish(fs, docs)?;
    Ok(file)
}

/// Installs an empty active log holding only `header`: [`stage`], [`install`], [`finish`].
pub(crate) fn create(
    fs: &dyn Fs,
    docs: &Path,
    header: &FileHeader,
) -> Result<Box<dyn FsFile>, LogError> {
    let file = stage(fs, docs, header)?;
    install(fs, docs)?;
    finish(fs, docs)?;
    Ok(file)
}

/// Writes and syncs the next active log under its staging name, so an active log that exists
/// always has a whole header.
pub(crate) fn stage(
    fs: &dyn Fs,
    docs: &Path,
    header: &FileHeader,
) -> Result<Box<dyn FsFile>, LogError> {
    let mut file = fs.create(&docs.join(NEXT_LOG))?;
    file.append(&header.encode(FileKind::Pack))?;
    file.sync_data()?;
    fs.crash_point("active.next_synced")?;
    Ok(file)
}

/// Renames the staged log over the active one. Either the old or the new log is at the path
/// afterwards, even if this fails.
pub(crate) fn install(fs: &dyn Fs, docs: &Path) -> Result<(), LogError> {
    Ok(fs.rename(&docs.join(NEXT_LOG), &docs.join(ACTIVE_LOG))?)
}

/// Makes the rename durable.
pub(crate) fn finish(fs: &dyn Fs, docs: &Path) -> Result<(), LogError> {
    fs.crash_point("active.renamed")?;
    fs.sync_dir(docs)?;
    fs.crash_point("active.dir_synced")?;
    Ok(())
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

    /// Offset of the last indexed frame at or before `seq`.
    pub fn start_for(&self, seq: u64) -> Option<u64> {
        let i = self.entries.partition_point(|&(s, _)| s <= seq);
        i.checked_sub(1).map(|i| self.entries[i].1)
    }
}

/// The active log scanned but not yet modified.
pub(crate) struct Scanned {
    recovered: Recovered,
    len: u64,
    path: PathBuf,
}

impl Scanned {
    pub fn header(&self) -> &FileHeader {
        &self.recovered.header
    }

    pub fn recovered(&self) -> &Recovered {
        &self.recovered
    }

    /// The scanned log as it is, for a sealing log, which holds only whole committed Batches:
    /// it was synced before its rotation. After them may follow at most a footer's bytes, which
    /// an interrupted in-place seal appended and the next seal cuts. Anything more is damage, not
    /// a torn write; damage to the Batches themselves breaks the gapless check (M4).
    pub fn whole(self) -> Result<Recovered, LogError> {
        if self.len - self.recovered.committed_len > thoth_format::SealFooter::LEN as u64 {
            return Err(inconsistent(
                &self.path,
                "the sealing log has bytes past its last committed Batch",
            ));
        }
        Ok(self.recovered)
    }

    /// Cuts an incomplete trailing Batch or a torn tail, durably.
    pub fn cut(mut self) -> Result<Recovered, LogError> {
        let r = &mut self.recovered;
        if r.committed_len < self.len {
            tracing::warn!(
                path = %self.path.display(),
                committed_len = r.committed_len,
                len = self.len,
                "cutting the uncommitted tail of the active log"
            );
            r.file.set_len(r.committed_len)?;
            r.file.sync_data()?;
        }
        Ok(self.recovered)
    }
}

/// Finds the active log's committed prefix without modifying it. Corruption followed by valid
/// frames refuses to open (F5). If the prefix ends before `acknowledged` (a Seq known to have
/// been acknowledged), the missing tail was damaged, not torn: refuse.
pub(crate) fn scan_active(
    fs: &dyn Fs,
    path: &Path,
    identity: &ShardIdentity,
    chunk: usize,
    index_stride: u64,
    acknowledged: u64,
    recovery_peak: &::metrics::Gauge,
) -> Result<Scanned, LogError> {
    let file = fs.open_append(path)?;
    let len = file.len();
    // Open needs no record's content, so an oversized frame is checked in pieces, not held.
    let over = thoth_format::limits::BLOCK_TARGET_MAX_BYTES;
    let mut reader = FrameReader::streaming(&*file, FileHeader::LEN as u64, len, chunk, over);
    let mut index = ActiveIndex::new(index_stride);
    let scanned = scan_log(&*file, path, &mut reader, |offset, seq| {
        index.note(seq, offset)
    });
    // Reported before any refusal, so a refused open still shows what its scan held.
    recovery_peak.set(reader.peak_bytes() as f64);
    let (header, end) = scanned?;
    // Frames past the committed prefix are cut below.
    index.entries.retain(|&(seq, _)| seq <= end.committed_seq);
    check_identity(&header, identity, path)?;
    if acknowledged > end.committed_seq {
        return Err(inconsistent(
            path,
            format!(
                "Batches up to Seq {acknowledged} were acknowledged but the log's committed \
                 prefix ends at Seq {}",
                end.committed_seq
            ),
        ));
    }
    Ok(Scanned {
        recovered: Recovered {
            file,
            header,
            committed_seq: end.committed_seq,
            committed_len: end.committed_len,
            index,
        },
        len,
        path: path.to_owned(),
    })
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

/// Walks the frames `reader` yields after the header, checking Seq order and Batch framing, and
/// finds where the committed prefix ends.
fn scan_log(
    file: &dyn FsFile,
    path: &Path,
    reader: &mut FrameReader,
    mut visit: impl FnMut(u64, u64),
) -> Result<(FileHeader, ScanEnd), LogError> {
    let header = read_header(file, path)?;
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
            // A torn tail unless a valid frame follows (F5).
            Err(ReadError::Invalid { offset, error }) => {
                if reader.next_valid_frame()?.is_some() {
                    return Err(LogError::Corrupt {
                        path: path.to_owned(),
                        offset,
                        error,
                    });
                }
                break;
            }
        };
        if frame.seq != next_seq {
            return Err(inconsistent(
                path,
                format!(
                    "Seq {} at offset {} where {next_seq} was expected",
                    frame.seq, frame.offset
                ),
            ));
        }
        next_seq += 1;
        // A streamed frame (no record) is always a mutation.
        match frame.record.as_ref().map(|r| &r.body) {
            Some(RecordBody::BatchStart(start)) => {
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
            Some(RecordBody::BatchCommit(commit)) => {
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
                        format!("BatchCommit at Seq {} does not match its Batch", frame.seq),
                    ));
                }
                committed = ScanEnd {
                    committed_len: frame.offset + frame.len,
                    committed_seq: frame.seq,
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
        visit(frame.offset, frame.seq);
    }
    Ok((header, committed))
}

/// Visits the records of a log's committed `[start, end)` in order, from the frame at `start`,
/// until one past `through`. Every frame below `end` belongs to a committed Batch, checked when
/// the log was opened or written, so a range may start mid-Batch. Stops early once `visit`
/// returns false.
pub(crate) fn scan_from(
    file: &dyn FsFile,
    path: &Path,
    start: u64,
    end: u64,
    chunk: usize,
    through: u64,
    mut visit: impl FnMut(&LogRecord) -> bool,
) -> Result<(), LogError> {
    let mut reader = FrameReader::new(file, start, end, chunk);
    loop {
        match reader.next_frame() {
            Ok(Some(f)) if f.seq > through => return Ok(()),
            Ok(Some(f)) => {
                let record = f
                    .record
                    .expect("a reader that does not stream decodes every frame");
                if !visit(&record) {
                    return Ok(());
                }
            }
            Ok(None) => return Ok(()),
            Err(ReadError::Fs(e)) => return Err(e.into()),
            Err(ReadError::Invalid { offset, error }) => {
                return Err(LogError::Corrupt {
                    path: path.to_owned(),
                    offset,
                    error,
                })
            }
        }
    }
}

/// [`scan_from`] to `end`, handing `visit` each frame as written, both its CRCs checked but its
/// body unparsed: the frames read as an unblocked Pack's are ([`pack::frames_read_len`]).
pub(crate) fn scan_frames_from(
    file: &dyn FsFile,
    path: &Path,
    mut at: u64,
    end: u64,
    mut visit: impl FnMut(PeekedFrame<'_>) -> bool,
) -> Result<(), LogError> {
    while at < end {
        let raw = pack::read_frames(file, path, at, pack::frames_read_len(file, path, at, end)?)?;
        if pack::visit_frames(&raw, path, at, &mut visit)?.is_none() {
            return Ok(());
        }
        at += raw.len() as u64;
    }
    Ok(())
}

/// The batch checksum is the CRC32C of the mutation frames' body CRCs, little-endian, in order.
pub(crate) fn batch_crc_append(crc: u32, frame_body_crc: u32) -> u32 {
    crc32c::crc32c_append(crc, &frame_body_crc.to_le_bytes())
}

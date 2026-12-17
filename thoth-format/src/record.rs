//! Logical record types of the Canonical log and their wire framing.
//!
//! Frame: `len u32 | len_crc32c u32 | crc32c u32 | tag u8 | seq u64 | body`. `len` counts
//! `tag..body`; `len_crc32c` covers the 4 `len` bytes and `crc32c` covers `tag..body`. The length
//! has its own CRC so a corrupt length is `BadCrc`, never mistaken for a torn tail. The same
//! frames fill Pack blocks.
use crate::codec::{check_crc, Reader};
use crate::limits::{
    FRAME_HEADER_BYTES, MAX_BATCH_RECORDS, MAX_FRAME_BYTES, MAX_OP_ID_BYTES, MAX_PK_BYTES,
    MAX_RECORD_BYTES, MAX_VECTOR_DIMS, MAX_VECTOR_FIELDS_PER_RECORD, MAX_VECTOR_ROWS,
};
use crate::{DocKey, FormatError};
use half::f16;
use half::slice::HalfFloatSliceExt;

/// One framed mutation with its Seq. Every record type has a Seq; only a Put's becomes a DocKey.
#[derive(Debug, Clone, PartialEq)]
pub struct LogRecord {
    pub seq: u64,
    pub body: RecordBody,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RecordBody {
    BatchStart(BatchStart),
    Put(Put),
    DeleteById {
        pk: Vec<u8>,
    },
    DeleteByFilter(DeleteByFilter),
    DeleteDocKeys(DeleteDocKeys),
    DeleteJobDone(DeleteJobDone),
    BatchCommit(BatchCommit),
    /// The first mutation a Primary Replica writes under a new Primary term, alone in an engine
    /// Batch: where two Replicas' logs part, the markers say (clustering design 9.3).
    PrimaryTermMarker {
        primary_term: u64,
    },
}

/// Opens a Batch. Not a commit boundary on its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchStart {
    pub op_id: Vec<u8>,
    pub expected_count: u32,
    /// Hash of the client's batch content, so a retried Op id with different content is caught.
    pub payload_hash: [u8; 32],
}

/// A Revision: the canonical record `pk | inline vectors | payload_encoding | payload`.
///
/// Body after the Seq: `pk_len u16 | pk | count u8 | count × (field_id u16 | element u8 |
/// rows u32 | dims u32 | crc32c u32) | head_crc32c u32 | values | payload_encoding u8 |
/// payload_len u32 | payload`. The values are every single-row vector's (rows 1) in record
/// order, then every other's in record order; an entry's `crc32c` covers its values, and
/// `head_crc32c` covers `tag..` the last entry. The frame CRC still covers the whole body, so a
/// full read and recovery check that alone; a reader of one field reads the head and that
/// field's values, each checked by its own CRC ([`PutHead`], thoth-ng-nre.11).
#[derive(Debug, Clone, PartialEq)]
pub struct Put {
    pub pk: Vec<u8>,
    pub vectors: Vec<InlineVector>,
    pub payload_encoding: PayloadEncoding,
    pub payload: Vec<u8>,
}

/// An inline vector: `field_id u16 | element u8 | rows u32 | dims u32 | rows × dims values`,
/// row-major (ADR-0013). A single vector is one row; element 2 (f16) is the only one accepted.
/// Kept outside the payload so a reader takes it from the record without decoding CBOR.
/// Readers go through [`Self::rows`], [`Self::dims`] and [`Self::widen_row_into`], so another
/// element type changes only the decode. Values are given as f32 and held as f16, rounded on
/// construction, so a Put in memory equals the Put decoded from its frame; a reader widens one
/// row at a time to compute (thoth-ng-qqr9).
#[derive(Debug, Clone, PartialEq)]
pub struct InlineVector {
    pub field_id: u16,
    rows: u32,
    dims: u32,
    values: Vec<f16>,
    /// A finite value was given past f16's range (held as an infinity): encoding refuses it.
    out_of_range: bool,
}

/// The `element` byte of f16 values. 0 is never valid; 1 (f32) and 3 (int8) are reserved.
pub const ELEMENT_F16: u8 = 2;
const F16_BYTES: usize = 2;
/// A Put's vector entry: `field_id u16 | element u8 | rows u32 | dims u32 | crc32c u32`.
const ENTRY_BYTES: usize = 15;

impl InlineVector {
    /// A single vector of f32 values, rounded to f16: one row of `values.len()` dims.
    pub fn f32(field_id: u16, values: Vec<f32>) -> Self {
        // Over u32::MAX values is far past MAX_VECTOR_DIMS, so encoding refuses it.
        let dims = u32::try_from(values.len()).unwrap_or(u32::MAX);
        Self::rounded(field_id, 1, dims, &values)
    }

    /// `rows` rows of `dims` f32 values each, row-major, rounded to f16. Panics unless `values`
    /// holds exactly `rows × dims` values.
    pub fn f32_rows(field_id: u16, rows: u32, dims: u32, values: Vec<f32>) -> Self {
        assert_eq!(
            values.len() as u64,
            u64::from(rows) * u64::from(dims),
            "values must be rows × dims"
        );
        Self::rounded(field_id, rows, dims, &values)
    }

    fn rounded(field_id: u16, rows: u32, dims: u32, values: &[f32]) -> Self {
        let held: Vec<f16> = values.iter().map(|&x| f16::from_f32(x)).collect();
        let out_of_range =
            (values.iter().zip(&held)).any(|(x, h)| h.is_infinite() && x.is_finite());
        Self {
            field_id,
            rows,
            dims,
            values: held,
            out_of_range,
        }
    }

    pub fn rows(&self) -> usize {
        self.rows as usize
    }

    pub fn dims(&self) -> usize {
        self.dims as usize
    }

    /// Row `i`'s `dims()` values widened from f16 into `out` (cleared first), as
    /// [`VectorRef::widen_into`] widens. Panics if `i >= rows()`.
    pub fn widen_row_into(&self, i: usize, out: &mut Vec<f32>) {
        assert!(i < self.rows(), "row {i} of {}", self.rows);
        let row = &self.values[i * self.dims()..][..self.dims()];
        out.clear();
        out.resize(row.len(), 0.0);
        row.convert_to_f32_slice(out);
    }

    /// Whether every value is finite: none NaN, infinite or given past f16's range.
    pub fn is_finite(&self) -> bool {
        self.values.iter().all(|h| h.is_finite())
    }

    /// Bytes of its values: element width × rows × dims.
    fn value_bytes(&self) -> usize {
        F16_BYTES * self.rows() * self.dims()
    }
}

/// The `payload_encoding` byte. A new encoding is an additive variant, not a format break.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PayloadEncoding {
    /// CBOR map keyed by integer field id (ADR-0002).
    Cbor = 1,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteByFilter {
    pub job_id: u64,
    /// Revisions live at this Seq are the targets.
    pub snapshot_cut: u64,
    /// Frozen schema/analyzer interpretation, CBOR, opaque to the format crate.
    pub schema: Vec<u8>,
    /// Typed predicate AST, CBOR, opaque to the format crate.
    pub predicate: Vec<u8>,
}

/// One idempotent chunk of a Delete job's resolved Tombstones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteDocKeys {
    pub job_id: u64,
    pub chunk_id: u32,
    pub doc_keys: Vec<DocKey>,
    /// `pks[i]` is the Primary key of `doc_keys[i]`, so the PK directory can retire it once
    /// the job completes; empty when the Put was already gone (compacted: dead). As many as
    /// `doc_keys`, or the record does not encode.
    pub pks: Vec<Vec<u8>>,
    /// How many of `doc_keys` the job deletes: each the Revision live at the cut of a document
    /// no earlier job deleted, so a document counts once. A trailing `u32`, absent (`None`)
    /// from chunks written before it, which count every key.
    pub live_count: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteJobDone {
    pub job_id: u64,
    pub resolved_count: u64,
    pub outcome_digest: [u8; 32],
}

/// Closes a Batch. Its own Seq is the Batch's final Seq.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchCommit {
    pub op_id: Vec<u8>,
    pub actual_count: u32,
    pub batch_crc32c: u32,
    /// Writer's wall clock at commit, Unix milliseconds. It starts the Op id's retention window,
    /// so a rebuilt Operation directory keeps the original expiry. Not monotonic: clocks step.
    /// On a Shard with a Replication group, its replicated logical time instead: the same on
    /// every Replica, and never lower than the Batch before.
    pub committed_at_ms: u64,
    /// The Replication WAL entry that carried the Batch, on a Shard with a Replication group. A
    /// trailing pair of `u64`, absent (`None`) from every other Batch, which encodes as before.
    pub entry: Option<EntryId>,
}

/// An entry of a Shard's Replication WAL: the Primary term it was proposed under and its index.
/// Indexes grow along the committed history, so one names the entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryId {
    pub primary_term: u64,
    pub index: u64,
}

mod tag {
    pub const BATCH_START: u8 = 0x01;
    pub const PUT: u8 = 0x02;
    pub const DELETE_BY_ID: u8 = 0x03;
    pub const DELETE_BY_FILTER: u8 = 0x04;
    pub const DELETE_DOC_KEYS: u8 = 0x05;
    pub const DELETE_JOB_DONE: u8 = 0x06;
    pub const BATCH_COMMIT: u8 = 0x07;
    pub const PRIMARY_TERM_MARKER: u8 = 0x08;
}

impl RecordBody {
    fn tag(&self) -> u8 {
        match self {
            RecordBody::BatchStart(_) => tag::BATCH_START,
            RecordBody::Put(_) => tag::PUT,
            RecordBody::DeleteById { .. } => tag::DELETE_BY_ID,
            RecordBody::DeleteByFilter(_) => tag::DELETE_BY_FILTER,
            RecordBody::DeleteDocKeys(_) => tag::DELETE_DOC_KEYS,
            RecordBody::DeleteJobDone(_) => tag::DELETE_JOB_DONE,
            RecordBody::BatchCommit(_) => tag::BATCH_COMMIT,
            RecordBody::PrimaryTermMarker { .. } => tag::PRIMARY_TERM_MARKER,
        }
    }
}

/// The kind of a frame, read from its tag byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    BatchStart,
    Put,
    DeleteById,
    DeleteByFilter,
    DeleteDocKeys,
    DeleteJobDone,
    BatchCommit,
    PrimaryTermMarker,
}

impl RecordKind {
    fn from_tag(t: u8) -> Option<Self> {
        Some(match t {
            tag::BATCH_START => RecordKind::BatchStart,
            tag::PUT => RecordKind::Put,
            tag::DELETE_BY_ID => RecordKind::DeleteById,
            tag::DELETE_BY_FILTER => RecordKind::DeleteByFilter,
            tag::DELETE_DOC_KEYS => RecordKind::DeleteDocKeys,
            tag::DELETE_JOB_DONE => RecordKind::DeleteJobDone,
            tag::BATCH_COMMIT => RecordKind::BatchCommit,
            tag::PRIMARY_TERM_MARKER => RecordKind::PrimaryTermMarker,
            _ => return None,
        })
    }
}

/// A frame's bytes, kind, Seq and, for a Put or DeleteById, Primary key, read without decoding
/// the body or checking the CRCs: for frames inside a block whose own CRC already passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeekedFrame<'a> {
    /// The whole frame, header included.
    pub bytes: &'a [u8],
    pub kind: RecordKind,
    pub seq: u64,
    pub pk: Option<&'a [u8]>,
}

/// A frame's length, kind, Seq and, for a Put or DeleteById, Primary key, read from its first
/// bytes without checking the CRCs. [`FRAME_HEAD_BYTES`](crate::limits::FRAME_HEAD_BYTES) bytes
/// (or the whole frame, if shorter) always hold it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHead<'a> {
    /// The whole frame's bytes, header included.
    pub len: usize,
    pub kind: RecordKind,
    pub seq: u64,
    pub pk: Option<&'a [u8]>,
}

/// Peeks at the head of the frame starting `buf`, which may hold only a prefix of it. `None` if
/// the head does not fit `buf`, has an unknown tag, or a Put or DeleteById whose Primary key
/// runs past the frame.
pub fn peek_frame_head(buf: &[u8]) -> Option<FrameHead<'_>> {
    let body_len = u32::from_le_bytes(buf.get(..4)?.try_into().ok()?) as usize;
    let len = FRAME_HEADER_BYTES.checked_add(body_len)?;
    let rest = buf.get(FRAME_HEADER_BYTES..len.min(buf.len()))?;
    let kind = RecordKind::from_tag(*rest.first()?)?;
    let seq = u64::from_le_bytes(rest.get(1..9)?.try_into().ok()?);
    let pk = match kind {
        RecordKind::Put | RecordKind::DeleteById => {
            let pk_len = u16::from_le_bytes(rest.get(9..11)?.try_into().ok()?) as usize;
            Some(rest.get(11..11 + pk_len)?)
        }
        _ => None,
    };
    Some(FrameHead { len, kind, seq, pk })
}

/// Peeks at the frame at the start of `buf`. `None` if it does not fit `buf`, has an unknown
/// tag, or a Put or DeleteById whose Primary key runs past the frame.
pub fn peek_frame(buf: &[u8]) -> Option<PeekedFrame<'_>> {
    let head = peek_frame_head(buf)?;
    Some(PeekedFrame {
        bytes: buf.get(..head.len)?,
        kind: head.kind,
        seq: head.seq,
        pk: head.pk,
    })
}

impl PeekedFrame<'_> {
    /// A Put's [`Put::record_bytes`], from its frame's length and vector count alone, as a
    /// frame whose CRCs passed holds them; 0 for another record.
    pub fn record_bytes(&self) -> usize {
        let Some(pk) = self.pk.filter(|_| self.kind == RecordKind::Put) else {
            return 0;
        };
        // `tag u8 | seq u64 | pk_len u16 | pk | count u8 | entries | head_crc32c u32 | values |
        // payload_encoding u8 | payload_len u32 | payload`.
        let count_at = FRAME_HEADER_BYTES + 11 + pk.len();
        let count = self.bytes.get(count_at).map_or(0, |c| *c as usize);
        let around = count_at + 1 + count * ENTRY_BYTES + 4 + 1 + 4;
        self.bytes.len().saturating_sub(around)
    }
}

impl RecordBody {
    pub fn kind(&self) -> RecordKind {
        match self {
            RecordBody::BatchStart(_) => RecordKind::BatchStart,
            RecordBody::Put(_) => RecordKind::Put,
            RecordBody::DeleteById { .. } => RecordKind::DeleteById,
            RecordBody::DeleteByFilter(_) => RecordKind::DeleteByFilter,
            RecordBody::DeleteDocKeys(_) => RecordKind::DeleteDocKeys,
            RecordBody::DeleteJobDone(_) => RecordKind::DeleteJobDone,
            RecordBody::BatchCommit(_) => RecordKind::BatchCommit,
            RecordBody::PrimaryTermMarker { .. } => RecordKind::PrimaryTermMarker,
        }
    }
}

impl Put {
    /// Bytes counted against [`MAX_RECORD_BYTES`]: payload plus inline vector values.
    pub fn record_bytes(&self) -> usize {
        self.payload.len()
            + self
                .vectors
                .iter()
                .map(InlineVector::value_bytes)
                .sum::<usize>()
    }

    fn validate(&self) -> Result<(), FormatError> {
        check_pk(self.pk.len())?;
        if self.vectors.len() > MAX_VECTOR_FIELDS_PER_RECORD {
            return Err(FormatError::TooManyVectors {
                count: self.vectors.len(),
            });
        }
        for v in &self.vectors {
            check_vector_shape(v.rows(), v.dims())?;
        }
        if self.record_bytes() > MAX_RECORD_BYTES {
            return Err(FormatError::RecordTooLarge {
                len: self.record_bytes(),
            });
        }
        Ok(())
    }
}

fn check_vector_shape(rows: usize, dims: usize) -> Result<(), FormatError> {
    if rows == 0 || rows > MAX_VECTOR_ROWS {
        return Err(FormatError::VectorRowsOutOfRange { rows });
    }
    if dims > MAX_VECTOR_DIMS {
        return Err(FormatError::VectorTooLarge { dims });
    }
    Ok(())
}

fn check_pk(len: usize) -> Result<(), FormatError> {
    if len > MAX_PK_BYTES {
        Err(FormatError::PkTooLarge { len })
    } else {
        Ok(())
    }
}

fn check_op_id(len: usize) -> Result<(), FormatError> {
    if len > MAX_OP_ID_BYTES {
        Err(FormatError::OpIdTooLarge { len })
    } else {
        Ok(())
    }
}

fn check_batch_count(count: u32) -> Result<(), FormatError> {
    if count as usize > MAX_BATCH_RECORDS {
        Err(FormatError::BatchTooLarge {
            count: count as usize,
        })
    } else {
        Ok(())
    }
}

fn put_short_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u16).to_le_bytes());
    out.extend_from_slice(b);
}

fn put_long_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

fn read_short_bytes(r: &mut Reader<'_>) -> Result<Vec<u8>, FormatError> {
    let len = r.u16()? as usize;
    Ok(r.bytes(len)?.to_vec())
}

fn read_long_bytes(r: &mut Reader<'_>) -> Result<Vec<u8>, FormatError> {
    let len = r.u32()? as usize;
    Ok(r.bytes(len)?.to_vec())
}

impl LogRecord {
    /// Appends this record's frame to `out`. Limits are enforced so nothing undecodable is
    /// written; on error `out` is left as it was.
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), FormatError> {
        let start = out.len();
        let result = self.write_frame(out, start);
        if result.is_err() {
            out.truncate(start);
        }
        result
    }

    fn write_frame(&self, out: &mut Vec<u8>, start: usize) -> Result<(), FormatError> {
        out.extend_from_slice(&[0u8; FRAME_HEADER_BYTES]);
        out.push(self.body.tag());
        out.extend_from_slice(&self.seq.to_le_bytes());
        match &self.body {
            RecordBody::BatchStart(b) => {
                check_op_id(b.op_id.len())?;
                check_batch_count(b.expected_count)?;
                put_short_bytes(out, &b.op_id);
                out.extend_from_slice(&b.expected_count.to_le_bytes());
                out.extend_from_slice(&b.payload_hash);
            }
            RecordBody::Put(p) => {
                p.validate()?;
                put_short_bytes(out, &p.pk);
                out.push(p.vectors.len() as u8);
                let entries = out.len();
                for v in &p.vectors {
                    if v.out_of_range {
                        return Err(FormatError::VectorValueOutOfRange {
                            field_id: v.field_id,
                        });
                    }
                    out.extend_from_slice(&v.field_id.to_le_bytes());
                    out.push(ELEMENT_F16);
                    out.extend_from_slice(&v.rows.to_le_bytes());
                    out.extend_from_slice(&v.dims.to_le_bytes());
                    out.extend_from_slice(&[0; 4]);
                }
                let head_end = out.len();
                out.extend_from_slice(&[0; 4]);
                // Single-row vectors' values first, so a reader of one stops before the rows.
                for single in [true, false] {
                    for (i, v) in p.vectors.iter().enumerate() {
                        if (v.rows == 1) != single {
                            continue;
                        }
                        let at = out.len();
                        for h in &v.values {
                            out.extend_from_slice(&h.to_le_bytes());
                        }
                        let crc = crc32c::crc32c(&out[at..]).to_le_bytes();
                        let e = entries + (i + 1) * ENTRY_BYTES;
                        out[e - 4..e].copy_from_slice(&crc);
                    }
                }
                let tag_at = start + FRAME_HEADER_BYTES;
                seal_head(&mut out[tag_at..], head_end - tag_at);
                out.push(p.payload_encoding as u8);
                put_long_bytes(out, &p.payload);
            }
            RecordBody::DeleteById { pk } => {
                check_pk(pk.len())?;
                put_short_bytes(out, pk);
            }
            RecordBody::DeleteByFilter(d) => {
                out.extend_from_slice(&d.job_id.to_le_bytes());
                out.extend_from_slice(&d.snapshot_cut.to_le_bytes());
                put_long_bytes(out, &d.schema);
                put_long_bytes(out, &d.predicate);
            }
            RecordBody::DeleteDocKeys(d) => {
                out.extend_from_slice(&d.job_id.to_le_bytes());
                out.extend_from_slice(&d.chunk_id.to_le_bytes());
                if d.pks.len() != d.doc_keys.len() {
                    return Err(FormatError::Malformed(
                        "DeleteDocKeys needs one Primary key per DocKey",
                    ));
                }
                out.extend_from_slice(&(d.doc_keys.len() as u32).to_le_bytes());
                for (k, pk) in d.doc_keys.iter().zip(&d.pks) {
                    check_pk(pk.len())?;
                    out.extend_from_slice(&k.encode());
                    put_short_bytes(out, pk);
                }
                if let Some(n) = d.live_count {
                    out.extend_from_slice(&n.to_le_bytes());
                }
            }
            RecordBody::DeleteJobDone(d) => {
                out.extend_from_slice(&d.job_id.to_le_bytes());
                out.extend_from_slice(&d.resolved_count.to_le_bytes());
                out.extend_from_slice(&d.outcome_digest);
            }
            RecordBody::BatchCommit(b) => {
                check_op_id(b.op_id.len())?;
                check_batch_count(b.actual_count)?;
                put_short_bytes(out, &b.op_id);
                out.extend_from_slice(&b.actual_count.to_le_bytes());
                out.extend_from_slice(&b.batch_crc32c.to_le_bytes());
                out.extend_from_slice(&b.committed_at_ms.to_le_bytes());
                if let Some(e) = b.entry {
                    out.extend_from_slice(&e.primary_term.to_le_bytes());
                    out.extend_from_slice(&e.index.to_le_bytes());
                }
            }
            RecordBody::PrimaryTermMarker { primary_term } => {
                out.extend_from_slice(&primary_term.to_le_bytes());
            }
        }
        let len = out.len() - start - FRAME_HEADER_BYTES;
        if len > MAX_FRAME_BYTES {
            return Err(FormatError::RecordTooLarge { len });
        }
        let len_bytes = (len as u32).to_le_bytes();
        let body_crc = crc32c::crc32c(&out[start + FRAME_HEADER_BYTES..]);
        out[start..start + 4].copy_from_slice(&len_bytes);
        out[start + 4..start + 8].copy_from_slice(&crc32c::crc32c(&len_bytes).to_le_bytes());
        out[start + 8..start + 12].copy_from_slice(&body_crc.to_le_bytes());
        Ok(())
    }

    /// Decodes the frame at the start of `buf`, returning it and the bytes it occupied.
    ///
    /// Check order: length CRC (`BadCrc`), length bound (`RecordTooLarge`), presence of the whole
    /// frame (`Truncated`), body CRC (`BadCrc`), then content. Only a frame cut short is
    /// `Truncated`; after the CRCs pass, missing or extra body bytes are `Malformed`. Whether an
    /// invalid frame is a torn tail or corruption depends on what follows it: see
    /// [`crate::scan_frames`].
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), FormatError> {
        let (frame, len) = verified_frame(buf)?;
        let record = decode_body(frame).map_err(body_error)?;
        Ok((record, len))
    }

    /// [`Self::decode`] of `buf` holding exactly one frame, with the same checks; a Put's
    /// payload, the body's last field, takes `buf` over in place rather than being copied when
    /// it outweighs the vectors, so an oversized record (F11) is held once (thoth-ng-ds2.69).
    pub fn decode_owned(mut buf: Vec<u8>) -> Result<Self, FormatError> {
        let (frame, len) = verified_frame(&buf)?;
        if len != buf.len() {
            return Err(FormatError::Malformed("bytes after the one frame"));
        }
        if frame.first() != Some(&tag::PUT) {
            return decode_body(frame).map_err(body_error);
        }
        let (seq, p) = PutRef::read(frame).map_err(body_error)?;
        let payload_len = p.payload.len();
        let mut put = owned_put(p, Vec::new());
        // Its vectors are copied out as f16. A payload no larger is copied too and the frame
        // freed, so an all-vector record holds its frame's bytes at most, what a build reserves
        // for it (thoth-ng-qqr9); a larger payload takes the frame over, never held twice.
        if payload_len <= put.record_bytes() {
            put.payload = buf[buf.len() - payload_len..].to_vec();
        } else {
            buf.drain(..buf.len() - payload_len);
            put.payload = buf;
        }
        Ok(LogRecord {
            seq,
            body: RecordBody::Put(put),
        })
    }
}

/// The `tag..body` bytes of the frame at the start of `buf`, both CRCs checked, and the bytes
/// the frame occupies: [`LogRecord::decode`]'s checks before the content.
pub(crate) fn verified_frame(buf: &[u8]) -> Result<(&[u8], usize), FormatError> {
    let mut r = Reader::new(buf);
    let len_bytes = r.array::<4>()?;
    let len_crc = r.u32()?;
    let stored = r.u32()?;
    let computed = crc32c::crc32c(&len_bytes);
    if computed != len_crc {
        return Err(FormatError::BadCrc {
            stored: len_crc,
            computed,
        });
    }
    let len = u32::from_le_bytes(len_bytes) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(FormatError::RecordTooLarge { len });
    }
    let frame = r.bytes(len)?;
    let computed = crc32c::crc32c(frame);
    if computed != stored {
        return Err(FormatError::BadCrc { stored, computed });
    }
    Ok((frame, FRAME_HEADER_BYTES + len))
}

/// After the CRCs pass, a body cut short or too long is `Malformed`.
fn body_error(e: FormatError) -> FormatError {
    match e {
        FormatError::Truncated { .. } => {
            FormatError::Malformed("frame body shorter than its fields")
        }
        FormatError::TrailingBytes(_) => FormatError::Malformed("trailing bytes in frame body"),
        other => other,
    }
}

/// A Put read in place from its frame, checked as [`LogRecord::decode`] checks it (both CRCs,
/// then every field, with the same errors), its payload and vector values borrowed, neither
/// copied nor widened: an exact scan wants one field's vector of every Put (thoth-ng-e6m).
/// The frame CRC covers the values, so their own CRCs are not checked again.
#[derive(Debug, Clone, Copy)]
pub struct PutRef<'a> {
    pub pk: &'a [u8],
    /// The vector entries as encoded, each checked.
    entries: &'a [u8],
    /// Every vector's values: the single-row vectors' (`singles` bytes), then the others'.
    values: &'a [u8],
    singles: usize,
    pub payload_encoding: PayloadEncoding,
    pub payload: &'a [u8],
}

/// One inline vector of a [`PutRef`], its values as stored.
#[derive(Debug, Clone, Copy)]
pub struct VectorRef<'a> {
    pub field_id: u16,
    pub rows: u32,
    pub dims: u32,
    values: &'a [u8],
}

impl<'a> VectorRef<'a> {
    /// Its values copied as f16, none widened.
    pub fn to_inline(&self) -> InlineVector {
        InlineVector {
            field_id: self.field_id,
            rows: self.rows,
            dims: self.dims,
            values: (self.values.as_chunks::<F16_BYTES>().0)
                .iter()
                .map(|b| f16::from_le_bytes(*b))
                .collect(),
            out_of_range: false,
        }
    }

    /// Its `rows × dims` values, row-major, widened from f16 as [`InlineVector::widen_row_into`]
    /// widens a row, into `out` (cleared first).
    pub fn widen_into(&self, out: &mut Vec<f32>) {
        // Through an aligned buffer, so `half` widens 4 lanes at a time: one by one cost about
        // 0.3 ns a value, as much as the frame's CRC for 1024 dims (thoth-ng-e6m).
        let mut h = [f16::ZERO; 256];
        let bits = self.values.as_chunks::<F16_BYTES>().0;
        out.clear();
        out.resize(bits.len(), 0.0);
        for (bits, out) in bits.chunks(h.len()).zip(out.chunks_mut(h.len())) {
            let h = &mut h[..bits.len()];
            h.iter_mut()
                .zip(bits)
                .for_each(|(h, b)| *h = f16::from_le_bytes(*b));
            h.convert_to_f32_slice(out);
        }
    }
}

impl<'a> PutRef<'a> {
    /// The frame at the start of `buf` with its Seq if it is a Put; `None` if it is a valid
    /// frame of another record ([`LogRecord::decode`] gives that record or its error).
    pub fn decode(buf: &'a [u8]) -> Result<Option<(u64, Self)>, FormatError> {
        let (frame, _) = verified_frame(buf)?;
        if frame.first() != Some(&tag::PUT) {
            return Ok(None);
        }
        Self::read(frame).map(Some).map_err(body_error)
    }

    /// The Put whose frame's `tag..body` is `frame`, and its Seq.
    fn read(frame: &'a [u8]) -> Result<(u64, Self), FormatError> {
        let (head, mut r) = read_head(frame)?;
        let values = r.bytes(head.singles + head.others)?;
        let payload_encoding = match r.u8()? {
            1 => PayloadEncoding::Cbor,
            other => return Err(FormatError::UnknownPayloadEncoding(other)),
        };
        let len = r.u32()? as usize;
        let payload = r.bytes(len)?;
        let len = payload.len() + values.len();
        if len > MAX_RECORD_BYTES {
            return Err(FormatError::RecordTooLarge { len });
        }
        r.finish()?;
        let put = Self {
            pk: head.pk,
            entries: head.entries,
            values,
            singles: head.singles,
            payload_encoding,
            payload,
        };
        Ok((head.seq, put))
    }

    /// Its inline vectors, in record order.
    pub fn vectors(&self) -> impl Iterator<Item = VectorRef<'a>> {
        let values = self.values;
        entries(self.entries, self.singles).map(move |e| e.vector(&values[e.at..]))
    }
}

/// A Put frame's head read from a prefix of the frame, for a reader of one field
/// (thoth-ng-nre.11): its Seq, Primary key and vector entries, checked by the length CRC and
/// the head CRC. The frame CRC is not checked, since the prefix need not hold the whole frame:
/// [`Self::vectors_of`] checks each value section it hands out against its own CRC instead, so
/// every byte used is checked.
#[derive(Debug, Clone, Copy)]
pub struct PutHead<'a> {
    pub seq: u64,
    pub pk: &'a [u8],
    entries: &'a [u8],
    singles: usize,
    /// Where the values start, counted from the frame's first byte.
    values_at: usize,
    frame_len: usize,
}

impl<'a> PutHead<'a> {
    /// The head of the Put frame starting `buf`, which may hold only a prefix of the frame,
    /// though at least its head (`Truncated` otherwise).
    pub fn decode(buf: &'a [u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(buf);
        let len_bytes = r.array::<4>()?;
        check_crc(&len_bytes, r.u32()?)?;
        let len = u32::from_le_bytes(len_bytes) as usize;
        if len > MAX_FRAME_BYTES {
            return Err(FormatError::RecordTooLarge { len });
        }
        r.u32()?;
        let frame_len = FRAME_HEADER_BYTES + len;
        let frame = &buf[FRAME_HEADER_BYTES..frame_len.min(buf.len())];
        if frame.first() != Some(&tag::PUT) {
            return Err(FormatError::Malformed("not a Put frame"));
        }
        let (head, r) = read_head(frame)?;
        let values_at = FRAME_HEADER_BYTES + frame.len() - r.remaining();
        // The values, then at least the payload encoding and length, lie within the frame.
        if values_at + head.singles + head.others + 5 > frame_len {
            return Err(FormatError::Malformed("vector values run past the frame"));
        }
        Ok(Self {
            seq: head.seq,
            pk: head.pk,
            entries: head.entries,
            singles: head.singles,
            values_at,
            frame_len,
        })
    }

    /// The whole frame's bytes, header included.
    pub fn frame_len(&self) -> usize {
        self.frame_len
    }

    /// The bytes from the frame's start that hold `field_id`'s vectors: the head alone if the
    /// Put has none.
    pub fn end_of(&self, field_id: u16) -> usize {
        let at = self.values_at;
        (entries(self.entries, self.singles).filter(|e| e.field_id == field_id))
            .map(|e| at + e.at + e.len)
            .fold(at, usize::max)
    }

    /// `field_id`'s vectors in `buf`, the frame's first [`Self::end_of`] bytes or more, each
    /// checked against its own CRC (`BadCrc`).
    pub fn vectors_of(
        &self,
        buf: &'a [u8],
        field_id: u16,
    ) -> Result<Vec<VectorRef<'a>>, FormatError> {
        let at = self.values_at;
        (entries(self.entries, self.singles).filter(|e| e.field_id == field_id))
            .map(|e| {
                let end = at + e.at + e.len;
                let values = buf.get(at + e.at..end).ok_or(FormatError::Truncated {
                    needed: end,
                    available: buf.len(),
                })?;
                check_crc(values, e.crc)?;
                Ok(e.vector(values))
            })
            .collect()
    }
}

/// A Put's head: what precedes its values.
struct Head<'a> {
    seq: u64,
    pk: &'a [u8],
    entries: &'a [u8],
    /// Value bytes of the single-row vectors, and of the others.
    singles: usize,
    others: usize,
}

/// The head of the Put whose `tag..` is `frame` (all of it or a prefix), each entry and the
/// head CRC checked, and a reader past it.
fn read_head(frame: &[u8]) -> Result<(Head<'_>, Reader<'_>), FormatError> {
    let mut r = Reader::new(frame.get(1..).unwrap_or_default());
    let seq = r.u64()?;
    let len = r.u16()? as usize;
    let pk = r.bytes(len)?;
    check_pk(pk.len())?;
    let count = r.u8()? as usize;
    if count > MAX_VECTOR_FIELDS_PER_RECORD {
        return Err(FormatError::TooManyVectors { count });
    }
    let (start, mut singles, mut others) = (r.rest(), 0, 0);
    for _ in 0..count {
        r.u16()?;
        let element = r.u8()?;
        if element != ELEMENT_F16 {
            return Err(FormatError::UnknownVectorElement(element));
        }
        let (rows, dims) = (r.u32()?, r.u32()?);
        // Both bounded before sizing anything: at most 512 × 16,384 values.
        check_vector_shape(rows as usize, dims as usize)?;
        r.u32()?;
        let n = rows as usize * dims as usize * F16_BYTES;
        *(if rows == 1 { &mut singles } else { &mut others }) += n;
    }
    let entries = &start[..start.len() - r.remaining()];
    let covered = frame.len() - r.remaining();
    check_crc(&frame[..covered], r.u32()?)?;
    let head = Head {
        seq,
        pk,
        entries,
        singles,
        others,
    };
    Ok((head, r))
}

/// Writes the head CRC of the Put whose `tag..` is `frame` and whose head is its first
/// `head_len` bytes.
fn seal_head(frame: &mut [u8], head_len: usize) {
    let crc = crc32c::crc32c(&frame[..head_len]);
    frame[head_len..head_len + 4].copy_from_slice(&crc.to_le_bytes());
}

/// One vector entry, and where its values start among the Put's values.
#[derive(Clone, Copy)]
struct Entry {
    field_id: u16,
    rows: u32,
    dims: u32,
    crc: u32,
    at: usize,
    len: usize,
}

impl Entry {
    /// The vector whose values start `values`.
    fn vector<'a>(&self, values: &'a [u8]) -> VectorRef<'a> {
        VectorRef {
            field_id: self.field_id,
            rows: self.rows,
            dims: self.dims,
            values: &values[..self.len],
        }
    }
}

/// The checked `entries` in record order: the single-row vectors' values from 0, the others'
/// from `singles`.
fn entries(entries: &[u8], singles: usize) -> impl Iterator<Item = Entry> + '_ {
    let (mut single, mut other) = (0, singles);
    let le = |b: &[u8]| u32::from_le_bytes(b.try_into().unwrap());
    entries.as_chunks::<ENTRY_BYTES>().0.iter().map(move |e| {
        let (rows, dims) = (le(&e[3..7]), le(&e[7..11]));
        let len = rows as usize * dims as usize * F16_BYTES;
        let next = if rows == 1 { &mut single } else { &mut other };
        let at = *next;
        *next += len;
        Entry {
            field_id: u16::from_le_bytes([e[0], e[1]]),
            rows,
            dims,
            crc: le(&e[11..15]),
            at,
            len,
        }
    })
}

/// Rewrites the Seq of one encoded frame (as written by [`LogRecord::encode`]) and its body CRC,
/// returning the new CRC; a Put's head CRC too. Lets a caller encode a record before its Seq is
/// known.
pub fn restamp_frame_seq(frame: &mut [u8], seq: u64) -> u32 {
    let body = FRAME_HEADER_BYTES;
    frame[body + 1..body + 9].copy_from_slice(&seq.to_le_bytes());
    if frame[body] == tag::PUT {
        // `tag u8 | seq u64 | pk_len u16 | pk | count u8 | entries`.
        let pk_len = u16::from_le_bytes([frame[body + 9], frame[body + 10]]) as usize;
        let count = frame[body + 11 + pk_len] as usize;
        seal_head(&mut frame[body..], 12 + pk_len + count * ENTRY_BYTES);
    }
    let crc = crc32c::crc32c(&frame[body..]);
    frame[8..12].copy_from_slice(&crc.to_le_bytes());
    crc
}

/// The stored body CRC of one encoded frame.
pub fn frame_body_crc(frame: &[u8]) -> u32 {
    u32::from_le_bytes(frame[8..12].try_into().unwrap())
}

fn decode_body(frame: &[u8]) -> Result<LogRecord, FormatError> {
    let mut r = Reader::new(frame);
    let tag = r.u8()?;
    let seq = r.u64()?;
    let body = match tag {
        tag::BATCH_START => {
            let op_id = read_short_bytes(&mut r)?;
            check_op_id(op_id.len())?;
            let expected_count = r.u32()?;
            check_batch_count(expected_count)?;
            RecordBody::BatchStart(BatchStart {
                op_id,
                expected_count,
                payload_hash: r.array()?,
            })
        }
        tag::PUT => {
            // Read whole, to the end of the frame.
            let (seq, p) = PutRef::read(frame)?;
            let body = RecordBody::Put(owned_put(p, p.payload.to_vec()));
            return Ok(LogRecord { seq, body });
        }
        tag::DELETE_BY_ID => {
            let pk = read_short_bytes(&mut r)?;
            check_pk(pk.len())?;
            RecordBody::DeleteById { pk }
        }
        tag::DELETE_BY_FILTER => RecordBody::DeleteByFilter(DeleteByFilter {
            job_id: r.u64()?,
            snapshot_cut: r.u64()?,
            schema: read_long_bytes(&mut r)?,
            predicate: read_long_bytes(&mut r)?,
        }),
        tag::DELETE_DOC_KEYS => {
            let job_id = r.u64()?;
            let chunk_id = r.u32()?;
            let count = r.u32()? as usize;
            // Bound by bytes present (a DocKey and a pk length each) before allocating for an
            // untrusted count.
            let least = count.saturating_mul(DocKey::ENCODED_LEN + 2);
            if least > r.remaining() {
                return Err(FormatError::Truncated {
                    needed: least,
                    available: r.remaining(),
                });
            }
            let (mut doc_keys, mut pks) = (Vec::with_capacity(count), Vec::with_capacity(count));
            for _ in 0..count {
                doc_keys.push(DocKey::read(&mut r)?);
                let pk = read_short_bytes(&mut r)?;
                check_pk(pk.len())?;
                pks.push(pk);
            }
            RecordBody::DeleteDocKeys(DeleteDocKeys {
                job_id,
                chunk_id,
                doc_keys,
                pks,
                live_count: (r.remaining() > 0).then(|| r.u32()).transpose()?,
            })
        }
        tag::DELETE_JOB_DONE => RecordBody::DeleteJobDone(DeleteJobDone {
            job_id: r.u64()?,
            resolved_count: r.u64()?,
            outcome_digest: r.array()?,
        }),
        tag::BATCH_COMMIT => {
            let op_id = read_short_bytes(&mut r)?;
            check_op_id(op_id.len())?;
            RecordBody::BatchCommit(BatchCommit {
                op_id,
                actual_count: {
                    let count = r.u32()?;
                    check_batch_count(count)?;
                    count
                },
                batch_crc32c: r.u32()?,
                committed_at_ms: r.u64()?,
                entry: (r.remaining() > 0)
                    .then(|| {
                        Ok::<_, FormatError>(EntryId {
                            primary_term: r.u64()?,
                            index: r.u64()?,
                        })
                    })
                    .transpose()?,
            })
        }
        tag::PRIMARY_TERM_MARKER => RecordBody::PrimaryTermMarker {
            primary_term: r.u64()?,
        },
        other => return Err(FormatError::UnknownRecordTag(other)),
    };
    r.finish()?;
    Ok(LogRecord { seq, body })
}

/// `p` with its vectors copied as f16 and `payload` as its payload.
fn owned_put(p: PutRef<'_>, payload: Vec<u8>) -> Put {
    Put {
        pk: p.pk.to_vec(),
        vectors: p.vectors().map(|v| v.to_inline()).collect(),
        payload_encoding: p.payload_encoding,
        payload,
    }
}

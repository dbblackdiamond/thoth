//! IVF/SQ8 vector index files: a vector Index definition's Codebook, and one Segment's lists.
//!
//! Codebook: `FileHeader(PDSC) | body | crc32c u32`, the CRC over the body. The header's
//! `origin_shard_id` is 0 and `first_seq` 0: a Codebook belongs to the Collection. The body is
//! `field_id u16 | metric u8 | reserved u8 | dims u32 | version u64 | nlist u32 | reserved u32 |
//! centroids (nlist × dims f32) | sq_min (dims f32) | sq_step (dims f32)`, little-endian.
//! Metric 1 is squared L2, 2 inner product, 3 cosine ([`Metric`]). SQ8 maps `x` of dimension `d` to
//! `clamp(round((x - sq_min[d]) / sq_step[d]), 0, 255)` (0 where the step is 0) and a code `c`
//! back to `sq_min[d] + c × sq_step[d]`.
//!
//! IVF lists: `FileHeader(PDSI) | list* | directory | footer`, the header naming the Segment's
//! origin Shard and first Seq. List `i` is its entries `(ordinal u32 | code dims × u8)`, ordinals
//! strictly increasing. The directory is `(end u32 | crc32c u32)` per list: `end` counts the
//! entries through list `i`, the CRC covers list `i`'s bytes. The 44-byte footer is
//! `field_id u16 | reserved u16 | dims u32 | codebook_version u64 | codebook_crc32c u32 |
//! nlist u32 | rowset_id u64 | entry_count u32 | crc32c u32 | "PDVE"`, the CRC over the
//! directory and footer bytes `0..36`. `codebook_crc32c` is the body CRC of the Codebook the
//! lists were built with, so lists are never read with another Codebook of the same version.
//! A reader reads the footer and directory, then only the lists it probes.
use crate::codec::{check_crc, check_magic, Reader};
use crate::limits::{MAX_IVF_LISTS, MAX_ROWSET_DOC_KEYS, MAX_VECTOR_DIMS};
use crate::projection::behind_crc;
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};

/// The distance a Codebook was trained for and its lists are probed with. Every distance is
/// "smaller is nearer": squared L2, the negated inner product, or one minus the cosine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metric {
    /// Squared Euclidean distance.
    L2,
    /// `-(q · v)`: the largest inner product is nearest. Vectors are taken as they are.
    InnerProduct,
    /// `1 - cos(q, v)`. Vectors are compared by direction: indexes, Codebooks and queries hold
    /// them normalized, and a zero vector has no direction, so it is never indexed or queried.
    Cosine,
}

impl Metric {
    pub const fn id(self) -> u8 {
        match self {
            Metric::L2 => 1,
            Metric::InnerProduct => 2,
            Metric::Cosine => 3,
        }
    }

    pub const fn from_id(id: u8) -> Option<Self> {
        match id {
            1 => Some(Metric::L2),
            2 => Some(Metric::InnerProduct),
            3 => Some(Metric::Cosine),
            _ => None,
        }
    }

    /// `v` as this metric indexes and queries it: cosine normalizes it to unit length. `None`
    /// for a vector the metric cannot take: one with a non-finite value, or a cosine vector of
    /// zero (or overflowing) length.
    pub fn prepare(self, v: &[f32]) -> Option<std::borrow::Cow<'_, [f32]>> {
        // A fold, not `all`: without the early exit the check vectorizes.
        if !v.iter().fold(true, |ok, x| ok & x.is_finite()) {
            return None;
        }
        match self {
            Metric::L2 | Metric::InnerProduct => Some(std::borrow::Cow::Borrowed(v)),
            Metric::Cosine => {
                let norm = v
                    .iter()
                    .map(|x| f64::from(*x) * f64::from(*x))
                    .sum::<f64>()
                    .sqrt();
                if !(norm > 0.0 && norm.is_finite()) {
                    return None;
                }
                Some(std::borrow::Cow::Owned(
                    v.iter().map(|x| (f64::from(*x) / norm) as f32).collect(),
                ))
            }
        }
    }

    /// The distance from a prepared query `q` to a prepared vector `v`.
    pub fn distance(self, q: &[f32], v: &[f32]) -> f32 {
        match self {
            Metric::L2 => l2_squared(q, v),
            // `+ 0.0` turns -0.0 into 0.0, so equal products tie and DocKeys decide.
            Metric::InnerProduct => -dot(q, v) + 0.0,
            Metric::Cosine => 1.0 - dot(q, v),
        }
    }
}

/// Squared Euclidean distance.
pub fn l2_squared(a: &[f32], b: &[f32]) -> f32 {
    sum_lanes(a, b, |x, y| (x - y) * (x - y))
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    sum_lanes(a, b, |x, y| x * y)
}

const LANES: usize = 16;

/// The sum of `term` over `a` and `b` paired up, to the shorter one's length. The compiler never
/// reorders f32 adds, so one running sum cannot vectorize; `LANES` independent sums can.
fn sum_lanes(a: &[f32], b: &[f32], term: impl Fn(f32, f32) -> f32) -> f32 {
    let n = a.len().min(b.len());
    let (chunks_a, chunks_b) = (a[..n].chunks_exact(LANES), b[..n].chunks_exact(LANES));
    let tail: f32 = chunks_a
        .remainder()
        .iter()
        .zip(chunks_b.remainder())
        .map(|(x, y)| term(*x, *y))
        .sum();
    let mut acc = [0f32; LANES];
    for (ca, cb) in chunks_a.zip(chunks_b) {
        for (s, (x, y)) in acc.iter_mut().zip(ca.iter().zip(cb)) {
            *s += term(*x, *y);
        }
    }
    acc.iter().sum::<f32>() + tail
}

fn malformed<T>(m: &'static str) -> Result<T, FormatError> {
    Err(FormatError::Malformed(m))
}

/// Coarse centroids and SQ8 parameters of one vector Index definition, one version. Immutable
/// once built, so its cached CRC always names its content.
#[derive(Debug, Clone, PartialEq)]
pub struct Codebook {
    header: FileHeader,
    field_id: u16,
    version: u64,
    metric: Metric,
    dims: u32,
    centroids: Vec<f32>,
    sq_min: Vec<f32>,
    sq_step: Vec<f32>,
    /// CRC of the encoded body: names this Codebook's content.
    crc: u32,
}

const CODEBOOK_FIXED: usize = 2 + 1 + 1 + 4 + 8 + 4 + 4;

impl Codebook {
    /// `centroids` holds `nlist` rows of `dims`. Refuses what the decoder would refuse.
    pub fn new(
        header: FileHeader,
        field_id: u16,
        version: u64,
        dims: u32,
        centroids: Vec<f32>,
        sq_min: Vec<f32>,
        sq_step: Vec<f32>,
    ) -> Result<Self, FormatError> {
        let mut c = Self {
            header,
            field_id,
            version,
            metric: Metric::L2,
            dims,
            centroids,
            sq_min,
            sq_step,
            crc: 0,
        };
        c.check()?;
        c.crc = crc32c::crc32c(&c.body());
        Ok(c)
    }

    /// The same Codebook for `metric`, its CRC recomputed. Centroids and SQ8 parameters must
    /// have been trained on vectors the metric prepared.
    pub fn with_metric(mut self, metric: Metric) -> Self {
        self.metric = metric;
        self.crc = crc32c::crc32c(&self.body());
        self
    }

    /// The CRC32C of the encoded body, as the file stores it.
    pub fn crc(&self) -> u32 {
        self.crc
    }

    pub fn header(&self) -> &FileHeader {
        &self.header
    }

    pub fn field_id(&self) -> u16 {
        self.field_id
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn metric(&self) -> Metric {
        self.metric
    }

    fn check(&self) -> Result<(), FormatError> {
        check_derived_header(&self.header)?;
        if self.header.origin_shard_id != 0 || self.header.first_seq != 0 {
            return malformed("a Codebook belongs to the Collection, not a Shard");
        }
        if self.version == 0 {
            return malformed("Codebook versions start at 1");
        }
        let dims = self.dims as usize;
        if dims == 0 || dims > MAX_VECTOR_DIMS {
            return malformed("Codebook dims outside 1..=MAX_VECTOR_DIMS");
        }
        if self.centroids.is_empty()
            || !self.centroids.len().is_multiple_of(dims)
            || self.centroids.len() / dims > MAX_IVF_LISTS
        {
            return malformed("Codebook list count outside 1..=MAX_IVF_LISTS");
        }
        if self.sq_min.len() != dims || self.sq_step.len() != dims {
            return malformed("SQ8 parameters of other dims");
        }
        if !self
            .centroids
            .iter()
            .chain(&self.sq_min)
            .all(|f| f.is_finite())
        {
            return malformed("Codebook values not finite");
        }
        let range_ok = self
            .sq_min
            .iter()
            .zip(&self.sq_step)
            .all(|(m, s)| *s >= 0.0 && sq8_value(*m, *s, 255).is_finite());
        if !range_ok {
            return malformed("SQ8 step negative or its range not finite");
        }
        Ok(())
    }

    pub fn dims(&self) -> u32 {
        self.dims
    }

    pub fn nlist(&self) -> u32 {
        (self.centroids.len() / self.dims as usize) as u32
    }

    pub fn heap_bytes(&self) -> usize {
        4 * (self.centroids.capacity() + self.sq_min.capacity() + self.sq_step.capacity())
    }

    pub fn centroid(&self, list: u32) -> &[f32] {
        let d = self.dims as usize;
        &self.centroids[list as usize * d..(list as usize + 1) * d]
    }

    /// Distance from a prepared vector to list `l`'s centroid: L2 for L2 and for cosine, whose
    /// vectors are unit, so the nearest centroid is the most similar; the negated inner
    /// product for inner product.
    fn centroid_distance(&self, q: &[f32], l: u32) -> f32 {
        match self.metric {
            Metric::L2 | Metric::Cosine => l2_squared(q, self.centroid(l)),
            Metric::InnerProduct => -dot(q, self.centroid(l)) + 0.0,
        }
    }

    /// The list of the centroid nearest `v` by the metric, the lowest id on a tie.
    pub fn assign(&self, v: &[f32]) -> u32 {
        let mut best = (0, f32::INFINITY);
        for l in 0..self.nlist() {
            let d = self.centroid_distance(v, l);
            if d.total_cmp(&best.1).is_lt() {
                best = (l, d);
            }
        }
        best.0
    }

    /// The `n` lists whose centroids are nearest a prepared query `q` by the metric, nearest
    /// first, ties by list id.
    pub fn nearest_lists(&self, q: &[f32], n: usize) -> Vec<u32> {
        let mut by: Vec<(f32, u32)> = (0..self.nlist())
            .map(|l| (self.centroid_distance(q, l), l))
            .collect();
        by.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        by.into_iter().take(n.max(1)).map(|(_, l)| l).collect()
    }

    /// Appends `v`'s `dims` SQ8 codes to `out`. `v` must have `dims` values.
    pub fn quantize(&self, v: &[f32], out: &mut Vec<u8>) {
        debug_assert_eq!(v.len(), self.dims as usize);
        out.extend(
            v.iter()
                .zip(&self.sq_min)
                .zip(&self.sq_step)
                .map(|((x, m), s)| {
                    if *s > 0.0 {
                        // `as` saturates, and NaN goes to 0.
                        ((x - m) / s).round().clamp(0.0, 255.0) as u8
                    } else {
                        0
                    }
                }),
        );
    }

    pub fn dequantize(&self, code: &[u8]) -> Vec<f32> {
        code.iter()
            .zip(&self.sq_min)
            .zip(&self.sq_step)
            .map(|((c, m), s)| sq8_value(*m, *s, *c))
            .collect()
    }

    /// The metric's distance from a prepared query `q` to the vector `code` stands for.
    pub fn code_distance(&self, q: &[f32], code: &[u8]) -> f32 {
        match self.metric {
            Metric::L2 => self.code_sum(q, code, |x, y| (x - y) * (x - y)),
            Metric::InnerProduct => -self.code_sum(q, code, |x, y| x * y) + 0.0,
            Metric::Cosine => 1.0 - self.code_sum(q, code, |x, y| x * y),
        }
    }

    /// The sum of `term` over `q` and the values `code` stands for, in lanes like
    /// [`sum_lanes`].
    fn code_sum(&self, q: &[f32], code: &[u8], term: impl Fn(f32, f32) -> f32) -> f32 {
        let n = q.len().min(code.len()).min(self.sq_min.len());
        let (q, code) = (&q[..n], &code[..n]);
        let (min, step) = (&self.sq_min[..n], &self.sq_step[..n]);
        let value = |i: usize| sq8_value(min[i], step[i], code[i]);
        let tail: f32 = (n / LANES * LANES..n).map(|i| term(q[i], value(i))).sum();
        let mut acc = [0f32; LANES];
        let chunks = q
            .chunks_exact(LANES)
            .zip(code.chunks_exact(LANES))
            .zip(min.chunks_exact(LANES).zip(step.chunks_exact(LANES)));
        for ((q, c), (m, s)) in chunks {
            for (l, a) in acc.iter_mut().enumerate() {
                *a += term(q[l], sq8_value(m[l], s[l], c[l]));
            }
        }
        acc.iter().sum::<f32>() + tail
    }

    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        self.check()?;
        let mut out = self.header.encode(FileKind::Codebook).to_vec();
        out.extend_from_slice(&self.body());
        out.extend_from_slice(&self.crc.to_le_bytes());
        Ok(out)
    }

    fn body(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            CODEBOOK_FIXED + 4 * (self.centroids.len() + 2 * self.dims as usize),
        );
        out.extend_from_slice(&self.field_id.to_le_bytes());
        out.push(self.metric.id());
        out.push(0);
        out.extend_from_slice(&self.dims.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
        out.extend_from_slice(&self.nlist().to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        for f in self
            .centroids
            .iter()
            .chain(&self.sq_min)
            .chain(&self.sq_step)
        {
            out.extend_from_slice(&f.to_le_bytes());
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let header = FileHeader::decode(buf, FileKind::Codebook)?;
        let needed = FileHeader::LEN + CODEBOOK_FIXED + 4;
        if buf.len() < needed {
            return Err(FormatError::Truncated {
                needed,
                available: buf.len(),
            });
        }
        let body = &buf[FileHeader::LEN..buf.len() - 4];
        let crc = u32::from_le_bytes(buf[buf.len() - 4..].try_into().unwrap());
        check_crc(body, crc)?;
        Self::decode_body(header, body, crc).map_err(behind_crc)
    }

    fn decode_body(header: FileHeader, body: &[u8], crc: u32) -> Result<Self, FormatError> {
        let mut r = Reader::new(body);
        let field_id = r.u16()?;
        let Some(metric) = Metric::from_id(r.u8()?) else {
            return malformed("unknown vector metric");
        };
        if r.u8()? != 0 {
            return malformed("reserved Codebook bits set");
        }
        let dims = r.u32()?;
        let version = r.u64()?;
        let nlist = r.u32()?;
        if r.u32()? != 0 {
            return malformed("reserved Codebook bits set");
        }
        if dims as usize > MAX_VECTOR_DIMS || nlist as usize > MAX_IVF_LISTS {
            return malformed("Codebook dims or list count over the limit");
        }
        // Bounded by the limits above, so no overflow; allocation waits for the bytes.
        let floats = |r: &mut Reader<'_>, n: usize| -> Result<Vec<f32>, FormatError> {
            Ok(r.bytes(4 * n)?
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
                .collect())
        };
        let centroids = floats(&mut r, nlist as usize * dims as usize)?;
        let sq_min = floats(&mut r, dims as usize)?;
        let sq_step = floats(&mut r, dims as usize)?;
        r.finish()?;
        let c = Self {
            header,
            field_id,
            version,
            metric,
            dims,
            centroids,
            sq_min,
            sq_step,
            crc,
        };
        c.check()?;
        Ok(c)
    }
}

/// The value SQ8 code `c` stands for, computed in f64 so a range near f32's limits stays exact
/// up to the final rounding.
fn sq8_value(min: f32, step: f32, c: u8) -> f32 {
    (f64::from(min) + f64::from(c) * f64::from(step)) as f32
}

/// The fixed tail of an IVF lists file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IvfFooter {
    pub field_id: u16,
    pub dims: u32,
    pub codebook_version: u64,
    pub codebook_crc: u32,
    pub nlist: u32,
    pub rowset_id: u64,
    pub entry_count: u32,
}

const FOOTER_MAGIC: [u8; 4] = *b"PDVE";
/// Footer bytes under its CRC.
const HEAD: usize = 36;

impl IvfFooter {
    pub const LEN: usize = 44;

    /// Bytes of one entry: ordinal and code.
    pub fn entry_len(&self) -> usize {
        4 + self.dims as usize
    }

    /// Bytes of the directory in front of the footer.
    pub fn directory_len(&self) -> usize {
        8 * self.nlist as usize
    }

    fn check(&self) -> Result<(), FormatError> {
        if self.dims == 0 || self.dims as usize > MAX_VECTOR_DIMS {
            return malformed("IVF dims outside 1..=MAX_VECTOR_DIMS");
        }
        if self.nlist == 0 || self.nlist as usize > MAX_IVF_LISTS {
            return malformed("IVF list count outside 1..=MAX_IVF_LISTS");
        }
        if u64::from(self.entry_count) > MAX_ROWSET_DOC_KEYS {
            return malformed("more IVF entries than a Rowset holds");
        }
        if self.codebook_version == 0 {
            return malformed("Codebook versions start at 1");
        }
        Ok(())
    }

    /// The footer bytes up to the CRC.
    fn head(&self) -> [u8; HEAD] {
        let mut out = Vec::with_capacity(HEAD);
        out.extend_from_slice(&self.field_id.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.dims.to_le_bytes());
        out.extend_from_slice(&self.codebook_version.to_le_bytes());
        out.extend_from_slice(&self.codebook_crc.to_le_bytes());
        out.extend_from_slice(&self.nlist.to_le_bytes());
        out.extend_from_slice(&self.rowset_id.to_le_bytes());
        out.extend_from_slice(&self.entry_count.to_le_bytes());
        out.try_into().unwrap()
    }

    /// Decodes the last [`Self::LEN`] bytes of a file: magic and limits. The CRC needs the
    /// directory too, so [`IvfDirectory::decode`] checks it.
    pub fn decode(tail: &[u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(tail);
        let field_id = r.u16()?;
        let reserved = r.u16()?;
        let dims = r.u32()?;
        let codebook_version = r.u64()?;
        let codebook_crc = r.u32()?;
        let nlist = r.u32()?;
        let rowset_id = r.u64()?;
        let entry_count = r.u32()?;
        let _crc = r.u32()?;
        check_magic(r.array()?, FOOTER_MAGIC)?;
        r.finish()?;
        if reserved != 0 {
            return malformed("reserved IVF footer bits set");
        }
        let f = Self {
            field_id,
            dims,
            codebook_version,
            codebook_crc,
            nlist,
            rowset_id,
            entry_count,
        };
        f.check()?;
        Ok(f)
    }
}

/// An IVF lists file's header, footer and directory: where each list lives and its CRC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IvfDirectory {
    pub header: FileHeader,
    pub footer: IvfFooter,
    ends: Vec<u32>,
    crcs: Vec<u32>,
}

/// One list's entries, checked: CRC, length and strictly increasing ordinals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IvfList<'a> {
    bytes: &'a [u8],
    entry_len: usize,
}

impl<'a> IvfList<'a> {
    pub fn len(&self) -> usize {
        self.bytes.len() / self.entry_len
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// `(ordinal, code)` in ordinal order.
    pub fn entries(&self) -> impl Iterator<Item = (u32, &'a [u8])> + 'a {
        self.bytes
            .chunks_exact(self.entry_len)
            .map(|e| (u32::from_le_bytes(e[..4].try_into().unwrap()), &e[4..]))
    }
}

impl IvfDirectory {
    /// `header` is the file's first [`FileHeader::LEN`] bytes, `tail` its last
    /// `footer.directory_len() + IvfFooter::LEN` (the footer says how many), `file_len` its
    /// length, which must be exactly what the directory describes.
    pub fn decode(header: &[u8], tail: &[u8], file_len: u64) -> Result<Self, FormatError> {
        let header = FileHeader::decode(header, FileKind::IvfLists)?;
        check_derived_header(&header)?;
        let footer_at = tail
            .len()
            .checked_sub(IvfFooter::LEN)
            .ok_or(FormatError::Truncated {
                needed: IvfFooter::LEN,
                available: tail.len(),
            })?;
        let footer = IvfFooter::decode(&tail[footer_at..])?;
        let needed = footer.directory_len() + IvfFooter::LEN;
        if tail.len() != needed {
            return Err(FormatError::Truncated {
                needed,
                available: tail.len(),
            });
        }
        let stored = u32::from_le_bytes(
            tail[footer_at + HEAD..footer_at + HEAD + 4]
                .try_into()
                .unwrap(),
        );
        check_crc(&tail[..footer_at + HEAD], stored)?;
        let mut r = Reader::new(&tail[..footer_at]);
        let (mut ends, mut crcs) = (Vec::new(), Vec::new());
        let mut prev = 0;
        for _ in 0..footer.nlist {
            let end = r.u32()?;
            if end < prev {
                return malformed("IVF list ends go back");
            }
            prev = end;
            ends.push(end);
            crcs.push(r.u32()?);
        }
        if prev != footer.entry_count {
            return malformed("IVF list ends disagree with the entry count");
        }
        let expected = u64::from(footer.entry_count)
            .checked_mul(footer.entry_len() as u64)
            .and_then(|n| n.checked_add((FileHeader::LEN + needed) as u64));
        if expected != Some(file_len) {
            return malformed("IVF file length disagrees with its directory");
        }
        Ok(Self {
            header,
            footer,
            ends,
            crcs,
        })
    }

    /// Byte offset and length of list `list` in the file.
    pub fn list_span(&self, list: u32) -> (u64, usize) {
        let i = list as usize;
        let start = if i == 0 { 0 } else { self.ends[i - 1] };
        let len = (self.ends[i] - start) as usize * self.footer.entry_len();
        let offset = FileHeader::LEN as u64 + u64::from(start) * self.footer.entry_len() as u64;
        (offset, len)
    }

    /// List `list`'s CRC, for a reader that checks the list piece by piece.
    pub fn list_crc(&self, list: u32) -> u32 {
        self.crcs[list as usize]
    }

    /// Checks list `list`'s bytes, read from [`Self::list_span`].
    pub fn decode_list<'a>(&self, list: u32, bytes: &'a [u8]) -> Result<IvfList<'a>, FormatError> {
        if list >= self.footer.nlist {
            return malformed("no such IVF list");
        }
        let (_, len) = self.list_span(list);
        if bytes.len() != len {
            return Err(FormatError::Truncated {
                needed: len,
                available: bytes.len(),
            });
        }
        check_crc(bytes, self.crcs[list as usize])?;
        let l = IvfList {
            bytes,
            entry_len: self.footer.entry_len(),
        };
        check_increasing(l.entries().map(|(o, _)| o))?;
        Ok(l)
    }

    /// Decodes a whole file, every list included.
    pub fn decode_file(buf: &[u8]) -> Result<Self, FormatError> {
        let head = buf.get(..FileHeader::LEN).ok_or(FormatError::Truncated {
            needed: FileHeader::LEN,
            available: buf.len(),
        })?;
        let footer_at = buf
            .len()
            .checked_sub(IvfFooter::LEN)
            .ok_or(FormatError::Truncated {
                needed: IvfFooter::LEN,
                available: buf.len(),
            })?;
        let footer = IvfFooter::decode(&buf[footer_at..])?;
        let tail_at = footer_at
            .checked_sub(footer.directory_len())
            .filter(|&t| t >= FileHeader::LEN)
            .ok_or(FormatError::Truncated {
                needed: FileHeader::LEN + footer.directory_len() + IvfFooter::LEN,
                available: buf.len(),
            })?;
        let d = Self::decode(head, &buf[tail_at..], buf.len() as u64)?;
        for list in 0..d.footer.nlist {
            let (offset, len) = d.list_span(list);
            d.decode_list(list, &buf[offset as usize..offset as usize + len])?;
        }
        Ok(d)
    }
}

fn check_increasing(ordinals: impl Iterator<Item = u32>) -> Result<(), FormatError> {
    let mut prev: Option<u32> = None;
    for o in ordinals {
        if prev.is_some_and(|p| p >= o) {
            return malformed("IVF list ordinals not strictly increasing");
        }
        prev = Some(o);
    }
    Ok(())
}

/// Streams an IVF lists file: the header, then each list's entries in list order (a list may
/// arrive in several pieces), then the directory and footer.
#[derive(Debug)]
pub struct IvfListsWriter {
    header: FileHeader,
    footer: IvfFooter,
    ends: Vec<u32>,
    crcs: Vec<u32>,
    /// The list being written, its CRC so far and its last ordinal.
    list: u32,
    crc: u32,
    last: Option<u32>,
}

impl IvfListsWriter {
    pub fn new(
        header: FileHeader,
        field_id: u16,
        dims: u32,
        codebook_version: u64,
        codebook_crc: u32,
        rowset_id: u64,
        nlist: u32,
    ) -> Result<Self, FormatError> {
        check_derived_header(&header)?;
        let footer = IvfFooter {
            field_id,
            dims,
            codebook_version,
            codebook_crc,
            nlist,
            rowset_id,
            entry_count: 0,
        };
        footer.check()?;
        Ok(Self {
            header,
            footer,
            ends: Vec::with_capacity(nlist as usize),
            crcs: Vec::with_capacity(nlist as usize),
            list: 0,
            crc: 0,
            last: None,
        })
    }

    pub fn header_bytes(&self) -> [u8; FileHeader::LEN] {
        self.header.encode(FileKind::IvfLists)
    }

    fn close_lists_before(&mut self, list: u32) {
        while self.list < list {
            self.ends.push(self.footer.entry_count);
            self.crcs.push(self.crc);
            self.list += 1;
            self.crc = 0;
            self.last = None;
        }
    }

    /// Appends whole entries of `list` to `out`. Lists go in order; a refusal leaves `out` and
    /// the writer as they were.
    pub fn push(
        &mut self,
        list: u32,
        entries: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), FormatError> {
        if list < self.list || list >= self.footer.nlist {
            return malformed("IVF lists out of order or beyond the list count");
        }
        let entry_len = self.footer.entry_len();
        if !entries.len().is_multiple_of(entry_len) {
            return malformed("partial IVF entry");
        }
        let n = entries.len() / entry_len;
        let count = u64::from(self.footer.entry_count) + n as u64;
        if count > MAX_ROWSET_DOC_KEYS {
            return malformed("more IVF entries than a Rowset holds");
        }
        let last = if list == self.list { self.last } else { None };
        check_increasing(
            last.into_iter().chain(
                entries
                    .chunks_exact(entry_len)
                    .map(|e| u32::from_le_bytes(e[..4].try_into().unwrap())),
            ),
        )?;
        self.close_lists_before(list);
        self.crc = crc32c::crc32c_append(self.crc, entries);
        if n > 0 {
            let e = &entries[entries.len() - entry_len..];
            self.last = Some(u32::from_le_bytes(e[..4].try_into().unwrap()));
        }
        self.footer.entry_count = count as u32;
        out.extend_from_slice(entries);
        Ok(())
    }

    /// The directory and footer, closing every list not yet closed.
    pub fn finish(mut self) -> Vec<u8> {
        self.close_lists_before(self.footer.nlist);
        let mut out = Vec::with_capacity(self.footer.directory_len() + IvfFooter::LEN);
        for (end, crc) in self.ends.iter().zip(&self.crcs) {
            out.extend_from_slice(&end.to_le_bytes());
            out.extend_from_slice(&crc.to_le_bytes());
        }
        out.extend_from_slice(&self.footer.head());
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&FOOTER_MAGIC);
        out
    }
}

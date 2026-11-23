//! IVF vector index files: a vector Index definition's Codebook, and one Segment's lists.
//!
//! Codebook: `FileHeader(PDSC) | body | crc32c u32`, the CRC over the body. The header's
//! `origin_shard_id` is 0 and `first_seq` 0: a Codebook belongs to the Collection. The body is
//! `field_id u16 | metric u8 | flags u8 | dims u32 | version u64 | nlist u32 |
//! subquantizers u32 | centroids (nlist × dims f32) | codes | baselines?`, little-endian, where `codes` is
//! the PQ centroids (`dims × 16` f32, [`Pq`]) when `subquantizers` (`m`) is 1 or more, and
//! the SQ8 parameters `sq_min (dims f32) | sq_step (dims f32)` when it is 0: the layout before
//! PQ (thoth-ng-r46, ADR 0012), still read and still used while such a Codebook is installed.
//! Metric 1 is squared L2, 2 inner product, 3 cosine ([`Metric`]). SQ8 maps `x` of dimension `d` to
//! `clamp(round((x - sq_min[d]) / sq_step[d]), 0, 255)` (0 where the step is 0) and a code `c`
//! back to `sq_min[d] + c × sq_step[d]`. A PQ code is `m` nibbles ([`crate::pq`]). Flag bit 0
//! says `baselines` follow: `coarse f32 | code f32`, the mean squared L2 error of held-out
//! training vectors to their list's centroid and to their decoded code, which builds compare
//! new vectors' errors against (drift, ADR 0015). Flag bit 1 (thoth-ng-o1qu.4, ADR 0012) says
//! the PQ codes are 4-bit, 16 centroids per subspace: set exactly when `m` is 1 or more, so a
//! Codebook of the 8-bit PQ before it (256 centroids) is refused, never misread. Other flag
//! bits are reserved; a Codebook written before baselines existed has flags 0 and reads as it
//! did.
//!
//! IVF lists: `FileHeader(PDSI) | list* | directory | footer`, the header naming the Segment's
//! origin Shard and first Seq. With SQ8 codes (`subquantizers` 0), list `i` is its entries,
//! each a key then a code of `dims` bytes. With PQ, it is its `n` keys, then its codes in
//! `⌈n / 32⌉` blocks of `16 × subquantizers` bytes ([`crate::pq::pack_block`], the last block
//! padded with zero codes), so a probe scores 32 codes per table lookup pass ("fast scan",
//! thoth-ng-o1qu.4). The key is the footer's
//! [`EntryShape`]: `ordinal u32` for single (one entry per document), `ordinal u32 | row u16`
//! for multi (one per row of a document's vectors), keys strictly increasing in a list.
//! The directory is `(end u32 | crc32c u32)` per list: `end` counts the
//! entries through list `i`, the CRC covers list `i`'s bytes. The 44-byte footer is
//! `field_id u16 | subquantizers u16 | dims u16 | entry_shape u8 | flags u8 |
//! codebook_version u64 | codebook_crc32c u32 | nlist u32 | rowset_id u64 | entry_count u32 |
//! crc32c u32 | "PDVE"`, the CRC over the directory and footer bytes `0..36`. `dims u16 |
//! entry_shape u8 | reserved u8` was `dims u32`: dims fit 16 bits, so a single-entry file
//! (shape 0) reads as it did. `codebook_crc32c` is the body CRC of the Codebook the
//! lists were built with, so lists are never read with another Codebook of the same version.
//! A reader reads the footer and directory, then only the lists it probes.
//!
//! Flag bit 0 (thoth-ng-ds2.68) says the file records its presence: the ordinals with at least
//! one entry, a portable Roaring bitmap in canonical form, between the last list and the
//! directory, and the directory ends with `presence_len u32 | presence_crc32c u32` (so under
//! the footer CRC). A filtered search drops matches without a vector from those it never saw
//! with it. Every writer sets it; a file written before has flags 0 and reads as it did, with
//! no presence. Flag bit 1 (thoth-ng-o1qu.4) says PQ codes are blocked: set exactly when
//! `subquantizers` is 1 or more, so lists of 8-bit PQ codes entry by entry, written before
//! it, are refused. Other flag bits are reserved.
use crate::coarse::Coarse;
use crate::codec::{check_crc, check_magic, Reader};
use crate::limits::{MAX_IVF_LISTS, MAX_ROWSET_DOC_KEYS, MAX_VECTOR_DIMS, MAX_VECTOR_ROWS};
use crate::pq::{block_len, code_len, Lut, Pq, Term, PQ_BLOCK, PQ_CENTROIDS};
use crate::projection::{behind_crc, read_bitmap};
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};
use roaring::RoaringBitmap;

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

/// Inner product.
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    sum_lanes(a, b, |x, y| x * y)
}

const LANES: usize = 16;

/// The sum of `term` over `a` and `b` paired up, to the shorter one's length. The compiler never
/// reorders f32 adds, so one running sum cannot vectorize; `LANES` independent sums can.
fn sum_lanes(a: &[f32], b: &[f32], term: impl Fn(f32, f32) -> f32) -> f32 {
    let n = a.len().min(b.len());
    let ((chunks_a, rest_a), (chunks_b, rest_b)) =
        (a[..n].as_chunks::<LANES>(), b[..n].as_chunks::<LANES>());
    let tail: f32 = rest_a.iter().zip(rest_b).map(|(x, y)| term(*x, *y)).sum();
    let mut acc = [0f32; LANES];
    for (ca, cb) in chunks_a.iter().zip(chunks_b) {
        for (s, (x, y)) in acc.iter_mut().zip(ca.iter().zip(cb)) {
            *s += term(*x, *y);
        }
    }
    acc.iter().sum::<f32>() + tail
}

fn malformed<T>(m: &'static str) -> Result<T, FormatError> {
    Err(FormatError::Malformed(m))
}

/// Coarse centroids and the codes' parameters of one vector Index definition, one version.
/// Immutable once built, so its cached CRC always names its content.
#[derive(Debug, Clone, PartialEq)]
pub struct Codebook {
    header: FileHeader,
    field_id: u16,
    version: u64,
    metric: Metric,
    dims: u32,
    /// Boxed: keeps a cached Codebook's entry within the cache's per-entry charge.
    coarse: Box<Coarse>,
    codes: Codes,
    /// Held-out training vectors' mean squared errors `[coarse, code]` ([`Self::baselines`]).
    baselines: Option<[f32; 2]>,
    /// CRC of the encoded body: names this Codebook's content.
    crc: u32,
}

/// How a Codebook's lists code vectors.
#[derive(Debug, Clone, PartialEq)]
enum Codes {
    /// One byte per dimension: the layout before PQ, read and used until a retrain.
    Sq8 {
        min: Vec<f32>,
        step: Vec<f32>,
    },
    Pq(Pq),
}

/// A query prepared for one Codebook's codes ([`Codebook::prepare`]): the query itself for
/// SQ8, its ADC table in bytes for PQ.
#[derive(Debug, Clone)]
pub struct PreparedQuery(Prepared);

#[derive(Debug, Clone)]
enum Prepared {
    Sq8(Vec<f32>),
    Pq(Lut),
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
        let codes = Codes::Sq8 {
            min: sq_min,
            step: sq_step,
        };
        Self::of(header, field_id, version, dims, centroids, codes)
    }

    /// A Codebook whose lists hold the PQ codes of `pq`, of the same `dims`.
    pub fn new_pq(
        header: FileHeader,
        field_id: u16,
        version: u64,
        dims: u32,
        centroids: Vec<f32>,
        pq: Pq,
    ) -> Result<Self, FormatError> {
        Self::of(header, field_id, version, dims, centroids, Codes::Pq(pq))
    }

    fn of(
        header: FileHeader,
        field_id: u16,
        version: u64,
        dims: u32,
        centroids: Vec<f32>,
        codes: Codes,
    ) -> Result<Self, FormatError> {
        let mut c = Self {
            header,
            field_id,
            version,
            metric: Metric::L2,
            dims,
            coarse: Box::new(Coarse::new(centroids, dims.max(1) as usize)),
            codes,
            baselines: None,
            crc: 0,
        };
        c.check()?;
        c.crc = crc32c::crc32c(&c.body());
        Ok(c)
    }

    /// The same Codebook for `metric`, its CRC recomputed. Centroids and code parameters must
    /// have been trained on vectors the metric prepared.
    pub fn with_metric(mut self, metric: Metric) -> Self {
        self.metric = metric;
        self.crc = crc32c::crc32c(&self.body());
        self
    }

    /// The same Codebook with the drift baselines `coarse` and `code` (finite, at least 0),
    /// its CRC recomputed.
    pub fn with_baselines(mut self, coarse: f32, code: f32) -> Result<Self, FormatError> {
        self.baselines = Some([coarse, code]);
        self.check()?;
        self.crc = crc32c::crc32c(&self.body());
        Ok(self)
    }

    /// The mean squared L2 errors of the vectors held out of training to their assigned
    /// list's centroid and to their decoded code, `(coarse, code)`; `None` if not recorded.
    pub fn baselines(&self) -> Option<(f32, f32)> {
        self.baselines.map(|[c, q]| (c, q))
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
        let centroids = self.coarse.centroids();
        if centroids.is_empty()
            || !centroids.len().is_multiple_of(dims)
            || centroids.len() / dims > MAX_IVF_LISTS
        {
            return malformed("Codebook list count outside 1..=MAX_IVF_LISTS");
        }
        if !centroids.iter().all(|f| f.is_finite()) {
            return malformed("Codebook values not finite");
        }
        if (self.baselines.iter().flatten()).any(|b| !b.is_finite() || *b < 0.0) {
            return malformed("Codebook baselines negative or not finite");
        }
        match &self.codes {
            Codes::Sq8 { min, step } => {
                if min.len() != dims || step.len() != dims {
                    return malformed("SQ8 parameters of other dims");
                }
                if !min.iter().all(|f| f.is_finite()) {
                    return malformed("Codebook values not finite");
                }
                let range_ok = (min.iter().zip(step))
                    .all(|(m, s)| *s >= 0.0 && sq8_value(*m, *s, 255).is_finite());
                if !range_ok {
                    return malformed("SQ8 step negative or its range not finite");
                }
            }
            Codes::Pq(pq) => {
                if pq.dims() != dims {
                    return malformed("PQ centroids of other dims");
                }
                if !pq.centroids().iter().all(|f| f.is_finite()) {
                    return malformed("Codebook values not finite");
                }
            }
        }
        Ok(())
    }

    pub fn dims(&self) -> u32 {
        self.dims
    }

    pub fn nlist(&self) -> u32 {
        self.coarse.nlist() as u32
    }

    pub fn heap_bytes(&self) -> usize {
        size_of::<Coarse>()
            + self.coarse.heap_bytes()
            + match &self.codes {
                Codes::Sq8 { min, step } => 4 * (min.capacity() + step.capacity()),
                Codes::Pq(pq) => pq.heap_bytes(),
            }
    }

    /// PQ subspaces, so bytes per code; 0 for SQ8, whose codes are `dims` bytes.
    pub fn subquantizers(&self) -> u32 {
        match &self.codes {
            Codes::Sq8 { .. } => 0,
            Codes::Pq(pq) => pq.m() as u32,
        }
    }

    /// Bytes of one code.
    pub fn code_len(&self) -> usize {
        match &self.codes {
            Codes::Sq8 { .. } => self.dims as usize,
            Codes::Pq(pq) => pq.code_len(),
        }
    }

    /// The PQ codes' centroids, `None` for SQ8.
    pub fn pq(&self) -> Option<&Pq> {
        match &self.codes {
            Codes::Sq8 { .. } => None,
            Codes::Pq(pq) => Some(pq),
        }
    }

    pub fn centroid(&self, list: u32) -> &[f32] {
        self.coarse.centroid(list)
    }

    /// Lists are ranked by L2 to their centroids for L2 and for cosine, whose vectors are
    /// unit, so the nearest centroid is the most similar; by the negated inner product for
    /// inner product.
    fn l2_lists(&self) -> bool {
        self.metric != Metric::InnerProduct
    }

    /// The list of the centroid nearest a prepared `v` by the metric, the lowest id on a tie;
    /// from [`crate::GROUPED_LISTS`] lists, among those of the nearest groups
    /// ([`Coarse::assign`]).
    pub fn assign(&self, v: &[f32]) -> u32 {
        self.coarse.assign(v, self.l2_lists())
    }

    /// [`Self::assign`] of each of the prepared vectors `vs` (rows of `dims`), appended to
    /// `out`: the same lists, cheaper per vector ([`Coarse::assign_batch`]).
    pub fn assign_batch(&self, vs: &[f32], out: &mut Vec<u32>) {
        self.coarse.assign_batch(vs, self.l2_lists(), out)
    }

    /// The `n` lists whose centroids are nearest a prepared query `q` by the metric, nearest
    /// first, ties by list id. Every centroid is compared.
    pub fn nearest_lists(&self, q: &[f32], n: usize) -> Vec<u32> {
        self.coarse.nearest(q, n, self.l2_lists())
    }

    /// Appends `v`'s code ([`Self::code_len`] bytes) to `out`. `v` must have `dims` values.
    pub fn quantize(&self, v: &[f32], out: &mut Vec<u8>) {
        debug_assert_eq!(v.len(), self.dims as usize);
        let (min, step) = match &self.codes {
            Codes::Pq(pq) => return pq.encode(v, out),
            Codes::Sq8 { min, step } => (min, step),
        };
        out.extend(v.iter().zip(min).zip(step).map(|((x, m), s)| {
            if *s > 0.0 {
                // `as` saturates, and NaN goes to 0.
                ((x - m) / s).round().clamp(0.0, 255.0) as u8
            } else {
                0
            }
        }));
    }

    /// The vector `code` stands for.
    pub fn dequantize(&self, code: &[u8]) -> Vec<f32> {
        match &self.codes {
            Codes::Pq(pq) => pq.decode(code),
            Codes::Sq8 { min, step } => (code.iter().zip(min).zip(step))
                .map(|((c, m), s)| sq8_value(*m, *s, *c))
                .collect(),
        }
    }

    /// A prepared query `q` (the definition's dims) made ready to score this Codebook's codes:
    /// for PQ, its ADC table in bytes ([`Lut`]), built once per query (inner products for
    /// inner product and cosine, squared L2 distances for L2).
    pub fn prepare(&self, q: &[f32]) -> PreparedQuery {
        PreparedQuery(match &self.codes {
            Codes::Sq8 { .. } => Prepared::Sq8(q.to_vec()),
            Codes::Pq(pq) => Prepared::Pq(Lut::new(&pq.table(
                q,
                match self.metric {
                    Metric::L2 => Term::L2,
                    Metric::InnerProduct | Metric::Cosine => Term::Dot,
                },
            ))),
        })
    }

    /// The metric's distance from the query `p` was prepared from (by this Codebook) to the
    /// vector `code` stands for; for PQ within [`Lut`]'s rounding.
    pub fn prepared_distance(&self, p: &PreparedQuery, code: &[u8]) -> f32 {
        match (&p.0, self.metric) {
            (Prepared::Pq(t), Metric::L2) => t.sum(code),
            (Prepared::Pq(t), Metric::InnerProduct) => -t.sum(code) + 0.0,
            (Prepared::Pq(t), Metric::Cosine) => 1.0 - t.sum(code),
            (Prepared::Sq8(q), Metric::L2) => self.code_sum(q, code, |x, y| (x - y) * (x - y)),
            (Prepared::Sq8(q), Metric::InnerProduct) => -self.code_sum(q, code, |x, y| x * y) + 0.0,
            (Prepared::Sq8(q), Metric::Cosine) => 1.0 - self.code_sum(q, code, |x, y| x * y),
        }
    }

    /// Appends [`Self::prepared_distance`] of each of `list`'s codes (lists built with this
    /// Codebook) to `out`, in entry order: PQ blocks 32 codes at a time ([`Lut::scan`]).
    pub fn list_distances(&self, p: &PreparedQuery, list: &IvfList<'_>, out: &mut Vec<f32>) {
        let (Prepared::Pq(t), Some(blocks)) = (&p.0, list.blocks()) else {
            return out.extend(list.sq8_codes().map(|c| self.prepared_distance(p, c)));
        };
        let at = out.len();
        t.scan(blocks, list.len(), out);
        match self.metric {
            Metric::L2 => {}
            Metric::InnerProduct => out[at..].iter_mut().for_each(|d| *d = -*d + 0.0),
            Metric::Cosine => out[at..].iter_mut().for_each(|d| *d = 1.0 - *d),
        }
    }

    /// The metric's distance from a prepared query `q` to the vector `code` stands for. Builds
    /// the query's table each call: a scan prepares once ([`Self::prepare`]).
    pub fn code_distance(&self, q: &[f32], code: &[u8]) -> f32 {
        self.prepared_distance(&self.prepare(q), code)
    }

    /// The sum of `term` over `q` and the values SQ8 `code` stands for, in lanes like
    /// [`sum_lanes`]; 0 for a PQ Codebook.
    fn code_sum(&self, q: &[f32], code: &[u8], term: impl Fn(f32, f32) -> f32) -> f32 {
        let Codes::Sq8 { min, step } = &self.codes else {
            return 0.0;
        };
        let n = q.len().min(code.len()).min(min.len());
        let (q, code) = (&q[..n], &code[..n]);
        let (min, step) = (&min[..n], &step[..n]);
        let value = |i: usize| sq8_value(min[i], step[i], code[i]);
        let tail: f32 = (n / LANES * LANES..n).map(|i| term(q[i], value(i))).sum();
        let mut acc = [0f32; LANES];
        let chunks = (q.as_chunks::<LANES>().0.iter())
            .zip(code.as_chunks::<LANES>().0)
            .zip(
                min.as_chunks::<LANES>()
                    .0
                    .iter()
                    .zip(step.as_chunks::<LANES>().0),
            );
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
        let codes: Vec<&[f32]> = match &self.codes {
            Codes::Sq8 { min, step } => vec![min, step],
            Codes::Pq(pq) => vec![pq.centroids()],
        };
        let floats = self.coarse.centroids().len() + codes.iter().map(|c| c.len()).sum::<usize>();
        let mut out = Vec::with_capacity(CODEBOOK_FIXED + 4 * floats);
        out.extend_from_slice(&self.field_id.to_le_bytes());
        out.push(self.metric.id());
        out.push(u8::from(self.baselines.is_some()) | u8::from(self.pq().is_some()) << 1);
        out.extend_from_slice(&self.dims.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
        out.extend_from_slice(&self.nlist().to_le_bytes());
        out.extend_from_slice(&self.subquantizers().to_le_bytes());
        for f in self
            .coarse
            .centroids()
            .iter()
            .chain(codes.into_iter().flatten())
        {
            out.extend_from_slice(&f.to_le_bytes());
        }
        for f in self.baselines.iter().flatten() {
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
        let flags = r.u8()?;
        if flags & !3 != 0 {
            return malformed("reserved Codebook bits set");
        }
        let dims = r.u32()?;
        let version = r.u64()?;
        let nlist = r.u32()?;
        let m = r.u32()?;
        if (m > 0) != (flags & 2 == 2) {
            return malformed(
                "a Codebook of 8-bit PQ codes, from before thoth-ng-o1qu.4: delete the data \
                 directory and reindex",
            );
        }
        if dims as usize > MAX_VECTOR_DIMS || nlist as usize > MAX_IVF_LISTS || m > dims {
            return malformed("Codebook dims, list count or subquantizers over the limit");
        }
        // Bounded by the limits above, so no overflow; allocation waits for the bytes.
        let floats = |r: &mut Reader<'_>, n: usize| -> Result<Vec<f32>, FormatError> {
            Ok(r.bytes(4 * n)?
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| f32::from_le_bytes(*c))
                .collect())
        };
        let centroids = floats(&mut r, nlist as usize * dims as usize)?;
        let codes = if m == 0 {
            let min = floats(&mut r, dims as usize)?;
            let step = floats(&mut r, dims as usize)?;
            Codes::Sq8 { min, step }
        } else {
            let c = floats(&mut r, PQ_CENTROIDS * dims as usize)?;
            Codes::Pq(Pq::new(dims as usize, m as usize, c).expect("1 <= m <= dims, 256 × dims"))
        };
        let baselines = if flags & 1 == 1 {
            let b = floats(&mut r, 2)?;
            Some([b[0], b[1]])
        } else {
            None
        };
        r.finish()?;
        let c = Self {
            header,
            field_id,
            version,
            metric,
            dims,
            coarse: Box::new(Coarse::new(centroids, dims.max(1) as usize)),
            codes,
            baselines,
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
    /// PQ subspaces of the codes; 0 for SQ8 codes of `dims` bytes.
    pub subquantizers: u16,
    pub dims: u32,
    pub entry_shape: EntryShape,
    pub codebook_version: u64,
    pub codebook_crc: u32,
    pub nlist: u32,
    pub rowset_id: u64,
    pub entry_count: u32,
    /// Flag bit 0: the file records the ordinals with an entry ([`IvfDirectory::presence_span`]).
    /// Every writer sets it; false only in a file written before it existed.
    pub presence: bool,
}

/// What a lists file's entries key: a document, or one row of a document's vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryShape {
    /// `ordinal u32`: one entry per document, as a Vector definition indexes.
    Single,
    /// `ordinal u32 | row u16`: one entry per row, rows below `MAX_VECTOR_ROWS`, for a
    /// token-level index (thoth-ng-nre.9). A search takes a document's best row.
    Multi,
}

impl EntryShape {
    pub const fn id(self) -> u8 {
        match self {
            EntryShape::Single => 0,
            EntryShape::Multi => 1,
        }
    }

    pub const fn from_id(id: u8) -> Option<Self> {
        match id {
            0 => Some(EntryShape::Single),
            1 => Some(EntryShape::Multi),
            _ => None,
        }
    }

    /// Bytes of an entry's key, in front of its code.
    pub const fn key_len(self) -> usize {
        match self {
            EntryShape::Single => 4,
            EntryShape::Multi => 6,
        }
    }

    /// Appends an entry's key. `row` must be 0 for a single entry.
    pub fn push_key(self, out: &mut Vec<u8>, ordinal: u32, row: u16) {
        out.extend_from_slice(&ordinal.to_le_bytes());
        match self {
            EntryShape::Single => debug_assert_eq!(row, 0),
            EntryShape::Multi => out.extend_from_slice(&row.to_le_bytes()),
        }
    }

    /// `(ordinal, row)` of an entry's bytes, row 0 for a single entry.
    fn key(self, e: &[u8]) -> (u32, u16) {
        let ordinal = u32::from_le_bytes(e[..4].try_into().unwrap());
        match self {
            EntryShape::Single => (ordinal, 0),
            EntryShape::Multi => (ordinal, u16::from_le_bytes(e[4..6].try_into().unwrap())),
        }
    }

    /// Entries a file may hold: a Rowset's DocKeys, or as many rows as `entry_count` counts.
    fn max_entries(self) -> u64 {
        match self {
            EntryShape::Single => MAX_ROWSET_DOC_KEYS,
            EntryShape::Multi => u64::from(u32::MAX),
        }
    }
}

// The footer stores dims in 16 bits.
const _: () = assert!(MAX_VECTOR_DIMS <= u16::MAX as usize);

const FOOTER_MAGIC: [u8; 4] = *b"PDVE";
/// Footer bytes under its CRC.
const HEAD: usize = 36;

impl IvfFooter {
    pub const LEN: usize = 44;

    /// Bytes of one entry as [`IvfListsWriter::push`] takes it: key and code.
    pub fn entry_len(&self) -> usize {
        self.entry_shape.key_len()
            + match self.subquantizers {
                0 => self.dims as usize,
                m => code_len(m as usize),
            }
    }

    /// Bytes of a list of `n` entries in the file: its entries (SQ8), or its keys and blocks
    /// of codes (PQ).
    pub fn list_len(&self, n: u64) -> u64 {
        match self.subquantizers {
            0 => n * self.entry_len() as u64,
            m => {
                let blocks = n.div_ceil(PQ_BLOCK as u64) * block_len(m as usize) as u64;
                n * self.entry_shape.key_len() as u64 + blocks
            }
        }
    }

    /// Bytes of the directory in front of the footer, the presence's length and CRC included.
    pub fn directory_len(&self) -> usize {
        8 * self.nlist as usize + if self.presence { 8 } else { 0 }
    }

    fn check(&self) -> Result<(), FormatError> {
        if self.dims == 0 || self.dims as usize > MAX_VECTOR_DIMS {
            return malformed("IVF dims outside 1..=MAX_VECTOR_DIMS");
        }
        if u32::from(self.subquantizers) > self.dims {
            return malformed("more IVF subquantizers than dims");
        }
        if self.nlist == 0 || self.nlist as usize > MAX_IVF_LISTS {
            return malformed("IVF list count outside 1..=MAX_IVF_LISTS");
        }
        if u64::from(self.entry_count) > self.entry_shape.max_entries() {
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
        out.extend_from_slice(&self.subquantizers.to_le_bytes());
        out.extend_from_slice(&(self.dims as u16).to_le_bytes());
        out.push(self.entry_shape.id());
        out.push(u8::from(self.presence) | u8::from(self.subquantizers > 0) << 1);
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
        let subquantizers = r.u16()?;
        let dims = u32::from(r.u16()?);
        let Some(entry_shape) = EntryShape::from_id(r.u8()?) else {
            return malformed("unknown IVF entry shape");
        };
        let flags = r.u8()?;
        if flags & !3 != 0 {
            return malformed("reserved IVF footer bits set");
        }
        if (subquantizers > 0) != (flags & 2 == 2) {
            return malformed(
                "IVF lists of 8-bit PQ codes, from before thoth-ng-o1qu.4: delete the data \
                 directory and reindex",
            );
        }
        let codebook_version = r.u64()?;
        let codebook_crc = r.u32()?;
        let nlist = r.u32()?;
        let rowset_id = r.u64()?;
        let entry_count = r.u32()?;
        let _crc = r.u32()?;
        check_magic(r.array()?, FOOTER_MAGIC)?;
        r.finish()?;
        let f = Self {
            field_id,
            subquantizers,
            dims,
            entry_shape,
            codebook_version,
            codebook_crc,
            nlist,
            rowset_id,
            entry_count,
            presence: flags & 1 == 1,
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
    /// Each list's first byte after the header, then the lists' end: list `i` is
    /// `starts[i]..starts[i + 1]`.
    starts: Vec<u64>,
    /// The presence's `(length, CRC)`, if the file records it.
    presence: Option<(u32, u32)>,
    /// The presence itself, decoded by [`Self::decode_file`] only.
    present: Option<RoaringBitmap>,
}

/// One list's entries, checked: CRC, length and strictly increasing keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IvfList<'a> {
    bytes: &'a [u8],
    n: usize,
    shape: EntryShape,
    /// PQ subspaces; 0 for SQ8 entries.
    m: usize,
    entry_len: usize,
}

impl<'a> IvfList<'a> {
    fn of(footer: &IvfFooter, bytes: &'a [u8], n: usize) -> Self {
        Self {
            bytes,
            n,
            shape: footer.entry_shape,
            m: footer.subquantizers as usize,
            entry_len: footer.entry_len(),
        }
    }

    pub fn len(&self) -> usize {
        self.n
    }

    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// `(ordinal, row)` of each entry, in that order; row 0 in a single-entry list.
    pub fn keys(&self) -> impl Iterator<Item = (u32, u16)> + 'a {
        let shape = self.shape;
        let step = if self.m == 0 {
            self.entry_len
        } else {
            shape.key_len()
        };
        self.bytes[..self.n * step]
            .chunks_exact(step)
            .map(move |e| shape.key(e))
    }

    /// A PQ list's blocks of codes ([`crate::pq::pack_block`]); `None` for SQ8.
    pub fn blocks(&self) -> Option<&'a [u8]> {
        (self.m > 0).then(|| &self.bytes[self.n * self.shape.key_len()..])
    }

    /// An SQ8 list's codes, in entry order; none for PQ.
    fn sq8_codes(&self) -> impl Iterator<Item = &'a [u8]> + 'a {
        let at = self.shape.key_len();
        let sq8: &'a [u8] = if self.m == 0 { self.bytes } else { &[] };
        sq8.chunks_exact(self.entry_len).map(move |e| &e[at..])
    }

    /// `(ordinal, row, code)` in `(ordinal, row)` order, each code as
    /// [`IvfListsWriter::push`] takes it; row 0 in a single-entry list.
    pub fn entries(&self) -> impl Iterator<Item = (u32, u16, Vec<u8>)> + 'a {
        let list = *self;
        let len = list.entry_len - list.shape.key_len();
        self.keys().enumerate().map(move |(i, (o, r))| {
            let mut code = Vec::with_capacity(len);
            match list.blocks() {
                Some(b) => {
                    let block = &b[i / PQ_BLOCK * block_len(list.m)..];
                    crate::pq::unpack_code(list.m, block, i % PQ_BLOCK, &mut code);
                }
                None => code.extend_from_slice(
                    &list.bytes[i * list.entry_len + list.shape.key_len()..][..len],
                ),
            }
            (o, r, code)
        })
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
        let presence = match footer.presence {
            true => Some((r.u32()?, r.u32()?)),
            false => None,
        };
        if prev != footer.entry_count {
            return malformed("IVF list ends disagree with the entry count");
        }
        // At most 2^32 entries of at most 16 KiB of code each: no overflow.
        let mut starts = Vec::with_capacity(ends.len() + 1);
        starts.push(0);
        for (i, &end) in ends.iter().enumerate() {
            let n = end - if i == 0 { 0 } else { ends[i - 1] };
            starts.push(starts[i] + footer.list_len(u64::from(n)));
        }
        let expected = starts[ends.len()]
            + (FileHeader::LEN + needed) as u64
            + u64::from(presence.map_or(0, |p| p.0));
        if expected != file_len {
            return malformed("IVF file length disagrees with its directory");
        }
        Ok(Self {
            header,
            footer,
            ends,
            crcs,
            starts,
            presence,
            present: None,
        })
    }

    /// Byte offset and length of the presence in the file, if the file records it: right after
    /// the last list.
    pub fn presence_span(&self) -> Option<(u64, usize)> {
        let (len, _) = self.presence?;
        let lists = self.starts[self.ends.len()];
        Some((FileHeader::LEN as u64 + lists, len as usize))
    }

    /// Checks the presence's bytes, read from [`Self::presence_span`]: the ordinals with an
    /// entry. Its CRC vouches for it against the lists; [`Self::decode_file`] compares them.
    pub fn decode_presence(&self, bytes: &[u8]) -> Result<RoaringBitmap, FormatError> {
        let Some((len, crc)) = self.presence else {
            return malformed("IVF lists without a presence");
        };
        if bytes.len() != len as usize {
            return Err(FormatError::Truncated {
                needed: len as usize,
                available: bytes.len(),
            });
        }
        check_crc(bytes, crc)?;
        let mut r = Reader::new(bytes);
        read_bitmap(&mut r, bytes.len()).map_err(behind_crc)
    }

    /// The ordinals with an entry, when [`Self::decode_file`] read a file that records them;
    /// `None` after [`Self::decode`], or for a file written before presences.
    pub fn presence(&self) -> Option<&RoaringBitmap> {
        self.present.as_ref()
    }

    /// Byte offset and length of list `list` in the file.
    pub fn list_span(&self, list: u32) -> (u64, usize) {
        let i = list as usize;
        let len = (self.starts[i + 1] - self.starts[i]) as usize;
        (FileHeader::LEN as u64 + self.starts[i], len)
    }

    /// List `list`'s CRC, for a reader that checks the list piece by piece.
    pub fn list_crc(&self, list: u32) -> u32 {
        self.crcs[list as usize]
    }

    /// Heap the directory owns: each list's end, CRC and start.
    pub fn heap_bytes(&self) -> usize {
        4 * (self.ends.capacity() + self.crcs.capacity()) + 8 * self.starts.capacity()
    }

    /// Entries of list `list`.
    fn count(&self, list: u32) -> usize {
        let i = list as usize;
        (self.ends[i] - if i == 0 { 0 } else { self.ends[i - 1] }) as usize
    }

    /// List `list`'s entries from `file`, a whole file [`Self::decode_file`] verified: no CRC
    /// or key check again, for lists kept resident after that verification.
    pub fn verified_list<'a>(&self, list: u32, file: &'a [u8]) -> IvfList<'a> {
        let (offset, len) = self.list_span(list);
        let bytes = &file[offset as usize..offset as usize + len];
        IvfList::of(&self.footer, bytes, self.count(list))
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
        let l = IvfList::of(&self.footer, bytes, self.count(list));
        check_increasing(l.keys())?;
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
        let mut d = Self::decode(head, &buf[tail_at..], buf.len() as u64)?;
        let mut union = RoaringBitmap::new();
        for list in 0..d.footer.nlist {
            let (offset, len) = d.list_span(list);
            let l = d.decode_list(list, &buf[offset as usize..offset as usize + len])?;
            if d.presence.is_some() {
                union.extend(l.keys().map(|(o, _)| o));
            }
        }
        if let Some((offset, len)) = d.presence_span() {
            let present = d.decode_presence(&buf[offset as usize..offset as usize + len])?;
            if present != union {
                return malformed("IVF presence disagrees with the lists");
            }
            d.present = Some(present);
        }
        Ok(d)
    }
}

/// Keys `(ordinal, row)` strictly increasing, rows below `MAX_VECTOR_ROWS`.
fn check_increasing(keys: impl Iterator<Item = (u32, u16)>) -> Result<(), FormatError> {
    let mut prev: Option<(u32, u16)> = None;
    for k in keys {
        if prev.is_some_and(|p| p >= k) {
            return malformed("IVF list keys not strictly increasing");
        }
        if usize::from(k.1) >= MAX_VECTOR_ROWS {
            return malformed("IVF entry row beyond MAX_VECTOR_ROWS");
        }
        prev = Some(k);
    }
    Ok(())
}

/// Streams an IVF lists file: the header, then each list's entries in list order (a list may
/// arrive in several pieces), then the directory and footer. PQ lists are held whole until
/// the next list starts, since their keys go before their blocks of codes.
#[derive(Debug)]
pub struct IvfListsWriter {
    header: FileHeader,
    footer: IvfFooter,
    ends: Vec<u32>,
    crcs: Vec<u32>,
    /// The list being written, its CRC so far and its last key.
    list: u32,
    crc: u32,
    last: Option<(u32, u16)>,
    /// The PQ list being written: its entries as pushed.
    held: Vec<u8>,
    /// The ordinals pushed so far: the file's presence.
    present: RoaringBitmap,
}

impl IvfListsWriter {
    /// `subquantizers` is the Codebook's ([`Codebook::subquantizers`]): 0 for SQ8 codes.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        header: FileHeader,
        field_id: u16,
        dims: u32,
        subquantizers: u16,
        entry_shape: EntryShape,
        codebook_version: u64,
        codebook_crc: u32,
        rowset_id: u64,
        nlist: u32,
    ) -> Result<Self, FormatError> {
        check_derived_header(&header)?;
        let footer = IvfFooter {
            field_id,
            subquantizers,
            dims,
            entry_shape,
            codebook_version,
            codebook_crc,
            nlist,
            rowset_id,
            entry_count: 0,
            presence: true,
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
            held: Vec::new(),
            present: RoaringBitmap::new(),
        })
    }

    pub fn header_bytes(&self) -> [u8; FileHeader::LEN] {
        self.header.encode(FileKind::IvfLists)
    }

    /// Appends the held PQ list to `out`, keys then blocks, and takes its CRC.
    fn write_held(&mut self, out: &mut Vec<u8>) {
        let (m, key) = (
            self.footer.subquantizers as usize,
            self.footer.entry_shape.key_len(),
        );
        let entry_len = self.footer.entry_len();
        let at = out.len();
        out.extend(self.held.chunks_exact(entry_len).flat_map(|e| &e[..key]));
        let mut codes = Vec::with_capacity(PQ_BLOCK * code_len(m));
        for block in self.held.chunks(PQ_BLOCK * entry_len) {
            codes.clear();
            codes.extend(block.chunks_exact(entry_len).flat_map(|e| &e[key..]));
            crate::pq::pack_block(m, &codes, out);
        }
        self.crc = crc32c::crc32c(&out[at..]);
        self.held.clear();
    }

    fn close_lists_before(&mut self, list: u32, out: &mut Vec<u8>) {
        if self.list < list && !self.held.is_empty() {
            self.write_held(out);
        }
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
        let shape = self.footer.entry_shape;
        if count > shape.max_entries() {
            return malformed("more IVF entries than a Rowset holds");
        }
        let last = if list == self.list { self.last } else { None };
        check_increasing(
            last.into_iter()
                .chain(entries.chunks_exact(entry_len).map(|e| shape.key(e))),
        )?;
        self.close_lists_before(list, out);
        if n > 0 {
            self.last = Some(shape.key(&entries[entries.len() - entry_len..]));
        }
        self.footer.entry_count = count as u32;
        (self.present).extend(entries.chunks_exact(entry_len).map(|e| shape.key(e).0));
        if self.footer.subquantizers > 0 {
            self.held.extend_from_slice(entries);
        } else {
            self.crc = crc32c::crc32c_append(self.crc, entries);
            out.extend_from_slice(entries);
        }
        Ok(())
    }

    /// The held PQ list, the presence, directory and footer, closing every list not yet
    /// closed.
    pub fn finish(mut self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            self.present.serialized_size() + self.footer.directory_len() + IvfFooter::LEN,
        );
        self.close_lists_before(self.footer.nlist, &mut out);
        let start = out.len();
        self.present
            .serialize_into(&mut out)
            .expect("writing to a Vec cannot fail");
        let (len, crc) = ((out.len() - start) as u32, crc32c::crc32c(&out[start..]));
        let at = out.len();
        for (end, crc) in self.ends.iter().zip(&self.crcs) {
            out.extend_from_slice(&end.to_le_bytes());
            out.extend_from_slice(&crc.to_le_bytes());
        }
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&self.footer.head());
        let crc = crc32c::crc32c(&out[at..]);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&FOOTER_MAGIC);
        out
    }
}

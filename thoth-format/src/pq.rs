//! Product quantization (PQ): a vector of `dims` values is cut into `m` subspaces, contiguous
//! runs of dimensions whose widths differ by at most one (subspace `j` is dimensions
//! `j × dims / m .. (j + 1) × dims / m`), and each run is coded as the nearest of its 16
//! centroids by squared L2, the lowest on a tie. A code is `m` nibbles, two to a byte
//! (subspace `j` in byte `j / 2`, the low nibble for even `j`): `⌈m / 2⌉` bytes.
//!
//! A query scores codes by asymmetric distance (ADC): [`Pq::table`] computes, once per query,
//! the query's term against each of the 16 centroids of each subspace, [`Lut`] rounds that
//! table to bytes, and [`Lut::sum`] adds the `m` entries a code picks. With [`Term::L2`] the
//! sum is the squared L2 distance from the query to the decoded vector; with [`Term::Dot`] it
//! is their inner product; either within [`Lut`]'s rounding. Lists hold codes in blocks of
//! [`PQ_BLOCK`] ([`pack_block`]), which [`Lut::scan`] scores 16 codes per table lookup
//! instruction ("fast scan", thoth-ng-o1qu.4: a row of 16 bytes is one SIMD register, and a
//! byte shuffle looks 16 nibbles up in it at once). Nothing here knows about lists, so any
//! index can hold PQ codes.
//!
//! Centroids are held dimension by dimension: the 16 centroids' values at dimension `d` are
//! `centroids[16 d .. 16 (d + 1)]`, so a table (and encoding, which is a table and an
//! argmin) runs over 16 contiguous floats per dimension and vectorizes.
use std::ops::Range;

/// Centroids per subspace: one nibble per subspace codes them.
pub const PQ_CENTROIDS: usize = 16;

/// Codes per block of a list ([`pack_block`]).
pub const PQ_BLOCK: usize = 32;

/// What a table sums: squared L2 distances, or inner products.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Term {
    L2,
    Dot,
}

/// One table row: a subspace's term for each of its 16 centroids.
pub type TableRow = [f32; PQ_CENTROIDS];

/// The 16 centroids of each of `m` subspaces of `dims`-dimensional vectors.
#[derive(Debug, Clone, PartialEq)]
pub struct Pq {
    dims: usize,
    m: usize,
    /// `dims × 16`: per dimension, every centroid's value there.
    centroids: Vec<f32>,
}

impl Pq {
    /// `None` unless `1 <= m <= dims` and `centroids` holds `dims × 16` floats.
    pub fn new(dims: usize, m: usize, centroids: Vec<f32>) -> Option<Self> {
        (m >= 1 && m <= dims && centroids.len() == PQ_CENTROIDS * dims).then_some(Self {
            dims,
            m,
            centroids,
        })
    }

    pub fn dims(&self) -> usize {
        self.dims
    }

    /// Subspaces, so nibbles per code.
    pub fn m(&self) -> usize {
        self.m
    }

    /// Bytes of one code.
    pub fn code_len(&self) -> usize {
        code_len(self.m)
    }

    pub fn centroids(&self) -> &[f32] {
        &self.centroids
    }

    pub fn heap_bytes(&self) -> usize {
        4 * self.centroids.capacity()
    }

    /// The dimensions of subspace `j` of `m` over `dims`.
    pub fn subspace(dims: usize, m: usize, j: usize) -> Range<usize> {
        j * dims / m..(j + 1) * dims / m
    }

    /// Every centroid's value at dimension `d`.
    fn at(&self, d: usize) -> &TableRow {
        self.centroids[PQ_CENTROIDS * d..][..PQ_CENTROIDS]
            .try_into()
            .expect("16 floats")
    }

    /// Subspace `j`'s row of `q`'s table: the sum of the term over its dimensions, the row
    /// held in registers across them.
    fn row(&self, j: usize, q: &[f32], term: Term) -> TableRow {
        let mut t = [0f32; PQ_CENTROIDS];
        for d in Self::subspace(self.dims, self.m, j) {
            let x = q[d];
            match term {
                Term::L2 => {
                    (t.iter_mut().zip(self.at(d))).for_each(|(a, c)| *a += (x - c) * (x - c))
                }
                Term::Dot => (t.iter_mut().zip(self.at(d))).for_each(|(a, c)| *a += x * c),
            }
        }
        t
    }

    /// The query's ADC table: per subspace, `term` between the query's run and each centroid.
    /// `q` must have `dims` values.
    pub fn table(&self, q: &[f32], term: Term) -> Vec<TableRow> {
        (0..self.m).map(|j| self.row(j, q, term)).collect()
    }

    /// Appends `v`'s code ([`Self::code_len`] bytes) to `out`. `v` must have `dims` values.
    pub fn encode(&self, v: &[f32], out: &mut Vec<u8>) {
        for j in 0..self.m {
            let t = self.row(j, v, Term::L2);
            // The lowest centroid at the least distance; NaN never wins (`f32::min` skips
            // it), and a row of NaN codes 0.
            let least = t.iter().copied().fold(f32::INFINITY, f32::min);
            let c = t.iter().position(|&d| d == least).unwrap_or(0) as u8;
            match j % 2 {
                0 => out.push(c),
                _ => *out.last_mut().expect("the even nibble") |= c << 4,
            }
        }
    }

    /// The vector `code` stands for.
    pub fn decode(&self, code: &[u8]) -> Vec<f32> {
        let mut out = Vec::with_capacity(self.dims);
        for j in 0..self.m {
            let c = nibble(code, j) as usize;
            out.extend(Self::subspace(self.dims, self.m, j).map(|d| self.at(d)[c]));
        }
        out
    }
}

/// Bytes of a code of `m` nibbles.
pub const fn code_len(m: usize) -> usize {
    m.div_ceil(2)
}

/// Bytes of a block of [`PQ_BLOCK`] codes of `m` nibbles.
pub const fn block_len(m: usize) -> usize {
    16 * m
}

/// Subspace `j`'s centroid in `code`.
fn nibble(code: &[u8], j: usize) -> u8 {
    code[j / 2] >> (4 * (j % 2)) & 15
}

/// Appends a block ([`block_len`] bytes) of the codes in `codes` (at most [`PQ_BLOCK`] of
/// [`code_len`] bytes each, missing ones coded 0): subspace `j`'s 16 bytes, in subspace order,
/// hold code `i`'s nibble in the low half of byte `i` and code `i + 16`'s in the high half, so
/// one 16-byte load and two lookups score subspace `j` for the whole block.
pub fn pack_block(m: usize, codes: &[u8], out: &mut Vec<u8>) {
    let len = code_len(m);
    debug_assert!(codes.len() <= PQ_BLOCK * len && codes.len().is_multiple_of(len.max(1)));
    let code = |i: usize, j: usize| {
        codes
            .get(i * len..(i + 1) * len)
            .map_or(0, |c| nibble(c, j))
    };
    for j in 0..m {
        out.extend((0..16).map(|i| code(i, j) | code(i + 16, j) << 4));
    }
}

/// Appends code `i` (below [`PQ_BLOCK`]) of `block` ([`pack_block`]) to `out`.
pub fn unpack_code(m: usize, block: &[u8], i: usize, out: &mut Vec<u8>) {
    let at = out.len();
    out.resize(at + code_len(m), 0);
    for j in 0..m {
        let c = block[16 * j + i % 16] >> (4 * (i / 16)) & 15;
        out[at + j / 2] |= c << (4 * (j % 2));
    }
}

/// A query's ADC table rounded to bytes (thoth-ng-o1qu.4): 16 bytes per subspace, so a row is
/// one SIMD register and a block's sums are byte lookups added in u16 lanes.
#[derive(Debug, Clone)]
pub struct Lut {
    rows: Vec<[u8; PQ_CENTROIDS]>,
    /// What one unit of a byte sum is worth.
    step: f32,
    /// The rows' minima summed: what a byte sum of 0 is worth.
    base: f32,
}

impl Lut {
    /// Row `j`'s entry `e` becomes `round((e - min_j) / step)`, with one `step` for every row,
    /// the widest row's span over `levels` (255, or fewer past 257 subspaces so `m` of them
    /// sum within a u16): per-row minima spend each row's levels on its own range, a shared
    /// step keeps the byte sum linear in the f32 sum (per-row steps would weigh rows
    /// differently and reorder codes), and nothing saturates. A sum is off by at most
    /// `m × step / 2`. A table with a non-finite entry loses its order (every entry 0).
    pub fn new(table: &[TableRow]) -> Self {
        let min = |r: &TableRow| r.iter().copied().fold(f32::INFINITY, f32::min);
        let max = |r: &TableRow| r.iter().copied().fold(f32::NEG_INFINITY, f32::max);
        let span = table.iter().map(|r| max(r) - min(r)).fold(0.0, f32::max);
        let levels = (u16::MAX as usize / table.len().max(1)).min(255);
        let step = span / levels as f32;
        let scale = if step > 0.0 && step.is_finite() {
            step.recip()
        } else {
            0.0
        };
        let rows = (table.iter())
            .map(|r| {
                let m = min(r);
                // `as` saturates, and NaN goes to 0.
                r.map(|e| ((e - m) * scale).round() as u8)
            })
            .collect();
        Self {
            rows,
            step,
            base: table.iter().map(min).sum(),
        }
    }

    fn value(&self, units: u32) -> f32 {
        self.base + self.step * units as f32
    }

    /// The table's sum of the entries `code` ([`Pq::encode`]) picks, one per subspace, within
    /// `m × step / 2`. The byte sum is exact.
    pub fn sum(&self, code: &[u8]) -> f32 {
        let units: u32 = (self.rows.iter().enumerate())
            .map(|(j, r)| u32::from(r[nibble(code, j) as usize]))
            .sum();
        self.value(units)
    }

    /// Appends [`Self::sum`] of each of the `n` codes `blocks` holds ([`pack_block`], the last
    /// block padded) to `out`: the same values, 32 codes at a time.
    pub fn scan(&self, blocks: &[u8], n: usize, out: &mut Vec<f32>) {
        let m = self.rows.len();
        if m == 0 {
            return out.extend(std::iter::repeat_n(self.value(0), n));
        }
        let sums = block_sums();
        let mut s = [0u16; PQ_BLOCK];
        for (b, block) in blocks.chunks_exact(block_len(m)).enumerate() {
            sums(&self.rows, block, &mut s);
            let left = n.saturating_sub(b * PQ_BLOCK).min(PQ_BLOCK);
            out.extend(s[..left].iter().map(|&u| self.value(u32::from(u))));
        }
    }
}

/// The byte sums of a block's 32 codes; `m × 255` fits a u16 up to 257 rows and [`Lut::new`]
/// lowers its levels past that, so no lane overflows.
type BlockSums = fn(&[[u8; PQ_CENTROIDS]], &[u8], &mut [u16; PQ_BLOCK]);

/// The fastest [`BlockSums`] this CPU runs: NEON on aarch64 (always there), AVX2 on x86-64
/// when present (since 2013), else scalar.
fn block_sums() -> BlockSums {
    #[cfg(target_arch = "aarch64")]
    return |rows, block, s| {
        // SAFETY: NEON is part of the aarch64 baseline.
        unsafe { sums_neon(rows, block, s) }
    };
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        return |rows, block, s| {
            // SAFETY: chosen only once AVX2 is detected.
            unsafe { sums_avx2(rows, block, s) }
        };
    }
    #[allow(unreachable_code)]
    sums_scalar
}

fn sums_scalar(rows: &[[u8; PQ_CENTROIDS]], block: &[u8], s: &mut [u16; PQ_BLOCK]) {
    *s = [0; PQ_BLOCK];
    for (t, c) in rows.iter().zip(block.as_chunks::<16>().0) {
        for i in 0..16 {
            s[i] += u16::from(t[usize::from(c[i] & 15)]);
            s[i + 16] += u16::from(t[usize::from(c[i] >> 4)]);
        }
    }
}

/// `block` is `rows.len()` runs of 16 bytes ([`block_len`]).
#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn sums_neon(rows: &[[u8; PQ_CENTROIDS]], block: &[u8], s: &mut [u16; PQ_BLOCK]) {
    use std::arch::aarch64::*;
    let low = vdupq_n_u8(15);
    let mut a = [vdupq_n_u16(0); 4];
    for (t, c) in rows.iter().zip(block.as_chunks::<16>().0) {
        // SAFETY: both are 16 bytes.
        let (t, c) = unsafe { (vld1q_u8(t.as_ptr()), vld1q_u8(c.as_ptr())) };
        let lo = vqtbl1q_u8(t, vandq_u8(c, low));
        let hi = vqtbl1q_u8(t, vshrq_n_u8::<4>(c));
        a[0] = vaddw_u8(a[0], vget_low_u8(lo));
        a[1] = vaddw_high_u8(a[1], lo);
        a[2] = vaddw_u8(a[2], vget_low_u8(hi));
        a[3] = vaddw_high_u8(a[3], hi);
    }
    for (k, a) in a.into_iter().enumerate() {
        // SAFETY: lanes 8k..8k + 8 of 32.
        unsafe { vst1q_u16(s[8 * k..].as_mut_ptr(), a) };
    }
}

/// `block` is `rows.len()` runs of 16 bytes ([`block_len`]). Two subspaces to a register:
/// row `j` and its codes in the low lane, `j + 1`'s in the high one, as `vpshufb` looks up
/// within lanes. Bytes widen to u16 in place, the even ones by a mask and the odd ones by a
/// shift: unpacks would compete with the shuffles for their one port. The even and odd codes'
/// sums are interleaved back once, at the end.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sums_avx2(rows: &[[u8; PQ_CENTROIDS]], block: &[u8], s: &mut [u16; PQ_BLOCK]) {
    use std::arch::x86_64::*;
    let (low, even) = (_mm256_set1_epi8(15), _mm256_set1_epi16(0xff));
    let mut a = [_mm256_setzero_si256(); 4];
    for j in 0..rows.len() / 2 {
        // SAFETY: rows `2j, 2j + 1` are 32 contiguous bytes, and so are their codes.
        let (t, c) = unsafe {
            (
                _mm256_loadu_si256(rows.as_ptr().add(2 * j).cast()),
                _mm256_loadu_si256(block.as_ptr().add(32 * j).cast()),
            )
        };
        let lo = _mm256_shuffle_epi8(t, _mm256_and_si256(c, low));
        let hi = _mm256_shuffle_epi8(t, _mm256_and_si256(_mm256_srli_epi16::<4>(c), low));
        a[0] = _mm256_add_epi16(a[0], _mm256_and_si256(lo, even));
        a[1] = _mm256_add_epi16(a[1], _mm256_srli_epi16::<8>(lo));
        a[2] = _mm256_add_epi16(a[2], _mm256_and_si256(hi, even));
        a[3] = _mm256_add_epi16(a[3], _mm256_srli_epi16::<8>(hi));
    }
    let mut b = [_mm_setzero_si128(); 4];
    for k in 0..4 {
        b[k] = _mm_add_epi16(
            _mm256_castsi256_si128(a[k]),
            _mm256_extracti128_si256::<1>(a[k]),
        );
    }
    if rows.len() % 2 == 1 {
        let j = rows.len() - 1;
        // SAFETY: the last row and its codes, 16 bytes each.
        let (t, c) = unsafe {
            (
                _mm_loadu_si128(rows[j].as_ptr().cast()),
                _mm_loadu_si128(block[16 * j..].as_ptr().cast()),
            )
        };
        let (low, even) = (_mm_set1_epi8(15), _mm_set1_epi16(0xff));
        let lo = _mm_shuffle_epi8(t, _mm_and_si128(c, low));
        let hi = _mm_shuffle_epi8(t, _mm_and_si128(_mm_srli_epi16::<4>(c), low));
        b[0] = _mm_add_epi16(b[0], _mm_and_si128(lo, even));
        b[1] = _mm_add_epi16(b[1], _mm_srli_epi16::<8>(lo));
        b[2] = _mm_add_epi16(b[2], _mm_and_si128(hi, even));
        b[3] = _mm_add_epi16(b[3], _mm_srli_epi16::<8>(hi));
    }
    let out = [
        _mm_unpacklo_epi16(b[0], b[1]),
        _mm_unpackhi_epi16(b[0], b[1]),
        _mm_unpacklo_epi16(b[2], b[3]),
        _mm_unpackhi_epi16(b[2], b[3]),
    ];
    for (k, o) in out.into_iter().enumerate() {
        // SAFETY: lanes 8k..8k + 8 of 32; unaligned store.
        unsafe { _mm_storeu_si128(s[8 * k..].as_mut_ptr().cast(), o) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rng(seed: &mut u64) -> f32 {
        *seed = (seed.wrapping_mul(6364136223846793005)).wrapping_add(1442695040888963407);
        (*seed >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0
    }

    /// `n` random codes of `m` nibbles; an odd `m`'s unused high nibble 0, as `encode` leaves it.
    fn codes(m: usize, n: usize, seed: &mut u64) -> Vec<u8> {
        let mut out: Vec<u8> = (0..n * code_len(m))
            .map(|_| ((rng(seed) + 1.0) * 128.0) as u8)
            .collect();
        if m % 2 == 1 {
            out.chunks_mut(code_len(m))
                .for_each(|c| *c.last_mut().unwrap() &= 15);
        }
        out
    }

    /// The byte table ranks codes as the f32 table does, within its rounding bound: every sum
    /// is within `m × step / 2` of the f32 sum, so two codes whose f32 sums differ by more than
    /// twice that keep their order. 128 subspaces over 1024 dims, both terms.
    #[test]
    fn byte_sums_rank_codes_as_the_f32_table_within_the_rounding_bound() {
        let (dims, m, mut seed) = (1024, 128, 7u64);
        let centroids = (0..dims * PQ_CENTROIDS).map(|_| rng(&mut seed)).collect();
        let pq = Pq::new(dims, m, centroids).unwrap();
        let q: Vec<f32> = (0..dims).map(|_| rng(&mut seed)).collect();
        let codes = codes(m, 2_000, &mut seed);
        for term in [Term::L2, Term::Dot] {
            let table = pq.table(&q, term);
            let lut = Lut::new(&table);
            assert!(lut.step > 0.0);
            let bound = f64::from(m as f32 * lut.step / 2.0);
            let exact = |c: &[u8]| -> f64 {
                (table.iter().enumerate())
                    .map(|(j, t)| f64::from(t[nibble(c, j) as usize]))
                    .sum()
            };
            let got: Vec<(f64, f32)> = (codes.chunks(code_len(m)))
                .map(|c| (exact(c), lut.sum(c)))
                .collect();
            for &(e, g) in &got {
                // f32 rounding of the base and the product adds a few ulps.
                let slack = 1e-5 * (1.0 + e.abs());
                assert!(
                    (f64::from(g) - e).abs() <= bound + slack,
                    "{term:?}: {g} vs {e}"
                );
            }
            for a in &got {
                for b in got.iter().filter(|b| a.0 + 2.0 * bound + 1e-3 < b.0) {
                    assert!(a.1 < b.1, "{term:?}: {a:?} {b:?}");
                }
            }
        }
    }

    #[test]
    fn byte_sums_are_exact_when_every_row_spans_255_steps() {
        for m in 0..10 {
            let table: Vec<TableRow> = (0..m)
                .map(|j| std::array::from_fn(|c| (j * 1000 + c * 17) as f32))
                .collect();
            let mut code: Vec<u8> = (0..code_len(m)).map(|j| (j * 37 % 256) as u8).collect();
            if m % 2 == 1 {
                *code.last_mut().unwrap() &= 15;
            }
            let want: f32 = (0..m)
                .map(|j| (j * 1000 + nibble(&code, j) as usize * 17) as f32)
                .sum();
            assert_eq!(Lut::new(&table).sum(&code), want, "m {m}");
        }
    }

    /// A list's blocks score what code-by-code sums score, on this CPU's kernel and the
    /// scalar one, for every count of codes up to a few blocks, odd `m` and the u16 limit's
    /// fewer levels included; and every code unpacks from its block as it went in.
    #[test]
    fn blocks_scan_as_codes_sum_and_unpack_to_their_codes() {
        let mut seed = 3u64;
        for m in [1, 2, 3, 8, 64, 128, 300] {
            let table: Vec<TableRow> = (0..m)
                .map(|_| std::array::from_fn(|_| rng(&mut seed)))
                .collect();
            let lut = Lut::new(&table);
            for n in [0, 1, 15, 16, 17, 31, 32, 33, 64, 100] {
                let codes = codes(m, n, &mut seed);
                let mut blocks = Vec::new();
                for b in codes.chunks(PQ_BLOCK * code_len(m)) {
                    pack_block(m, b, &mut blocks);
                }
                assert_eq!(blocks.len(), n.div_ceil(PQ_BLOCK) * block_len(m));
                let want: Vec<f32> = codes.chunks(code_len(m)).map(|c| lut.sum(c)).collect();
                let mut got = Vec::new();
                lut.scan(&blocks, n, &mut got);
                assert_eq!(got, want, "m {m} n {n}");
                let (mut fast, mut slow) = ([0; PQ_BLOCK], [0; PQ_BLOCK]);
                for block in blocks.chunks(block_len(m)) {
                    block_sums()(&lut.rows, block, &mut fast);
                    sums_scalar(&lut.rows, block, &mut slow);
                    assert_eq!(fast, slow, "m {m} n {n}");
                }
                let mut back = Vec::new();
                for i in 0..n {
                    unpack_code(
                        m,
                        &blocks[i / PQ_BLOCK * block_len(m)..],
                        i % PQ_BLOCK,
                        &mut back,
                    );
                }
                assert_eq!(back, codes, "m {m} n {n}");
            }
        }
    }

    #[test]
    fn a_flat_or_non_finite_table_sums_without_panicking() {
        assert_eq!(Lut::new(&[[2.0; 16]; 3]).sum(&[0x90, 0x0f]), 6.0);
        let mut t = [[0.0; 16]; 2];
        t[1][4] = f32::INFINITY;
        let _ = Lut::new(&t).sum(&[0x41]);
        t[0][0] = f32::NAN;
        let _ = Lut::new(&t).sum(&[0x40]);
    }
}

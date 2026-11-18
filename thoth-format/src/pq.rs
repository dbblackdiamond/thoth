//! Product quantization (PQ): a vector of `dims` values is cut into `m` subspaces, contiguous
//! runs of dimensions whose widths differ by at most one (subspace `j` is dimensions
//! `j × dims / m .. (j + 1) × dims / m`), and each run is coded as the nearest of its 256
//! centroids by squared L2, the lowest on a tie. A code is `m` bytes.
//!
//! A query scores codes by asymmetric distance (ADC): [`Pq::table`] computes, once per query,
//! the query's term against each of the 256 centroids of each subspace, [`Lut`] rounds that
//! table to bytes, and [`Lut::sum`] adds the `m` entries a code picks. With [`Term::L2`] the
//! sum is the squared L2 distance from the query to the decoded vector; with [`Term::Dot`] it
//! is their inner product; either within [`Lut`]'s rounding. Nothing here knows about lists,
//! so any index can hold PQ codes.
//!
//! Centroids are held dimension by dimension: the 256 centroids' values at dimension `d` are
//! `centroids[256 d .. 256 (d + 1)]`, so a table (and encoding, which is a table and an
//! argmin) runs over 256 contiguous floats per dimension and vectorizes.
use std::ops::Range;

/// Centroids per subspace: one byte per subspace codes them.
pub const PQ_CENTROIDS: usize = 256;

/// What a table sums: squared L2 distances, or inner products.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Term {
    L2,
    Dot,
}

/// One table row: a subspace's term for each of its 256 centroids.
pub type TableRow = [f32; PQ_CENTROIDS];

/// The 256 centroids of each of `m` subspaces of `dims`-dimensional vectors.
#[derive(Debug, Clone, PartialEq)]
pub struct Pq {
    dims: usize,
    m: usize,
    /// `dims × 256`: per dimension, every centroid's value there.
    centroids: Vec<f32>,
}

impl Pq {
    /// `None` unless `1 <= m <= dims` and `centroids` holds `dims × 256` floats.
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

    /// Subspaces, so bytes per code.
    pub fn m(&self) -> usize {
        self.m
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
            .expect("256 floats")
    }

    /// Subspace `j`'s row of `q`'s table.
    fn row(&self, j: usize, q: &[f32], term: Term) -> TableRow {
        match term {
            Term::L2 => self.row_of(j, q, |x, c| (x - c) * (x - c)),
            Term::Dot => self.row_of(j, q, |x, c| x * c),
        }
    }

    /// The sum of `f(q[d], centroid[d])` over subspace `j`'s dimensions, for every centroid.
    /// Blocks of 32 centroids stay in registers across the dimensions: summing straight into
    /// the row stored it back every dimension and ran at about half the speed.
    #[inline(always)]
    fn row_of(&self, j: usize, q: &[f32], f: impl Fn(f32, f32) -> f32) -> TableRow {
        const BLOCK: usize = 32;
        let r = Self::subspace(self.dims, self.m, j);
        let mut t = [0f32; PQ_CENTROIDS];
        for (k, out) in t.as_chunks_mut::<BLOCK>().0.iter_mut().enumerate() {
            let mut acc = [0f32; BLOCK];
            for d in r.clone() {
                let x = q[d];
                let c: &[f32; BLOCK] = self.at(d)[k * BLOCK..][..BLOCK].try_into().unwrap();
                acc.iter_mut().zip(c).for_each(|(a, c)| *a += f(x, *c));
            }
            out.copy_from_slice(&acc);
        }
        t
    }

    /// The query's ADC table: per subspace, `term` between the query's run and each centroid.
    /// `q` must have `dims` values.
    pub fn table(&self, q: &[f32], term: Term) -> Vec<TableRow> {
        (0..self.m).map(|j| self.row(j, q, term)).collect()
    }

    /// Appends `v`'s `m`-byte code to `out`. `v` must have `dims` values.
    pub fn encode(&self, v: &[f32], out: &mut Vec<u8>) {
        for j in 0..self.m {
            let t = self.row(j, v, Term::L2);
            // The lowest centroid at the least distance; NaN never wins (`f32::min` skips
            // it), and a row of NaN codes 0. Two passes, as the min alone vectorizes.
            let least = t.iter().copied().fold(f32::INFINITY, f32::min);
            out.push(t.iter().position(|&d| d == least).unwrap_or(0) as u8);
        }
    }

    /// The vector `code` stands for.
    pub fn decode(&self, code: &[u8]) -> Vec<f32> {
        let mut out = Vec::with_capacity(self.dims);
        for (j, &c) in code.iter().enumerate().take(self.m) {
            out.extend(Self::subspace(self.dims, self.m, j).map(|d| self.at(d)[c as usize]));
        }
        out
    }
}

/// A query's ADC table rounded to bytes (thoth-ng-o1qu.4): a quarter of the f32 table, so
/// PQ64's 16 KiB stays in a 32 KiB L1 while codes stream past (the f32 table's 64 KiB did
/// not: ~60 ns a code on the 40M droplet profile), and the sum adds integers. The lookups stay
/// scalar loads, since neither NEON nor baseline x86-64 gathers.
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
    /// the widest row's span over 255: per-row minima spend each row's bytes on its own range,
    /// a shared step keeps the byte sum linear in the f32 sum (per-row steps would weigh rows
    /// differently and reorder codes), and nothing saturates. A sum is off by at most
    /// `m × step / 2`. A table with a non-finite entry loses its order (every entry 0).
    pub fn new(table: &[TableRow]) -> Self {
        let min = |r: &TableRow| r.iter().copied().fold(f32::INFINITY, f32::min);
        let max = |r: &TableRow| r.iter().copied().fold(f32::NEG_INFINITY, f32::max);
        let span = table.iter().map(|r| max(r) - min(r)).fold(0.0, f32::max);
        let step = span / 255.0;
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

    /// The table's sum of the entries `code` picks, one per subspace, within `m × step / 2`.
    /// The byte sum is exact: at most 255 per row, so a u32 holds 16M rows.
    pub fn sum(&self, code: &[u8]) -> f32 {
        let units: u32 = (self.rows.iter().zip(code))
            .map(|(r, &c)| u32::from(r[c as usize]))
            .sum();
        self.base + self.step * units as f32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rng(seed: &mut u64) -> f32 {
        *seed = (seed.wrapping_mul(6364136223846793005)).wrapping_add(1442695040888963407);
        (*seed >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0
    }

    /// The byte table ranks codes as the f32 table does, within its rounding bound: every sum
    /// is within `m × step / 2` of the f32 sum, so two codes whose f32 sums differ by more than
    /// twice that keep their order. PQ64 over 1024 dims, both terms.
    #[test]
    fn byte_sums_rank_codes_as_the_f32_table_within_the_rounding_bound() {
        let (dims, m, mut seed) = (1024, 64, 7u64);
        let centroids = (0..dims * PQ_CENTROIDS).map(|_| rng(&mut seed)).collect();
        let pq = Pq::new(dims, m, centroids).unwrap();
        let q: Vec<f32> = (0..dims).map(|_| rng(&mut seed)).collect();
        let codes: Vec<Vec<u8>> = (0..2_000)
            .map(|_| {
                (0..m)
                    .map(|_| (rng(&mut seed) * 128.0 + 128.0) as u8)
                    .collect()
            })
            .collect();
        for term in [Term::L2, Term::Dot] {
            let table = pq.table(&q, term);
            let lut = Lut::new(&table);
            assert!(lut.step > 0.0);
            let bound = f64::from(m as f32 * lut.step / 2.0);
            let exact = |c: &[u8]| -> f64 {
                (table.iter().zip(c))
                    .map(|(t, &c)| f64::from(t[c as usize]))
                    .sum()
            };
            let got: Vec<(f64, f32)> = codes.iter().map(|c| (exact(c), lut.sum(c))).collect();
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
                .map(|j| std::array::from_fn(|c| (j * 1000 + c) as f32))
                .collect();
            let code: Vec<u8> = (0..m).map(|j| (j * 37 % 256) as u8).collect();
            let want: f32 = (0..m).map(|j| (j * 1000 + j * 37 % 256) as f32).sum();
            assert_eq!(Lut::new(&table).sum(&code), want, "m {m}");
        }
    }

    #[test]
    fn a_flat_or_non_finite_table_sums_without_panicking() {
        assert_eq!(Lut::new(&[[2.0; 256]; 3]).sum(&[0, 9, 255]), 6.0);
        let mut t = [[0.0; 256]; 2];
        t[1][4] = f32::INFINITY;
        let _ = Lut::new(&t).sum(&[1, 4]);
        t[0][0] = f32::NAN;
        let _ = Lut::new(&t).sum(&[0, 4]);
    }
}

//! Product quantization (PQ): a vector of `dims` values is cut into `m` subspaces, contiguous
//! runs of dimensions whose widths differ by at most one (subspace `j` is dimensions
//! `j × dims / m .. (j + 1) × dims / m`), and each run is coded as the nearest of its 256
//! centroids by squared L2, the lowest on a tie. A code is `m` bytes.
//!
//! A query scores codes by asymmetric distance (ADC): [`Pq::table`] computes, once per query,
//! the query's term against each of the 256 centroids of each subspace, and [`adc`] sums the
//! `m` entries a code picks. With [`Term::L2`] the sum is the squared L2 distance from the
//! query to the decoded vector; with [`Term::Dot`] it is their inner product. Nothing here
//! knows about lists, so any index can hold PQ codes.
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

/// The sum of the table entries `code` picks, one per subspace. Four running sums break the
/// add chain; the lookups are scalar loads, since neither NEON nor baseline x86-64 gathers.
pub fn adc(table: &[TableRow], code: &[u8]) -> f32 {
    let mut acc = [0f32; 4];
    let ((tc, t_rest), (cc, c_rest)) = (table.as_chunks::<4>(), code.as_chunks::<4>());
    let tail: f32 = (t_rest.iter().zip(c_rest))
        .map(|(t, &c)| t[c as usize])
        .sum();
    for (t, c) in tc.iter().zip(cc) {
        for l in 0..4 {
            acc[l] += t[l][c[l] as usize];
        }
    }
    (acc[0] + acc[1]) + (acc[2] + acc[3]) + tail
}

/// [`adc`] of each of `codes` (each `table.len()` bytes), `post` applied, appended to `out`:
/// the same sums bit for bit, but the dispatch is paid once per call rather than per code,
/// common `m` get a loop of known length, and four codes run interleaved so their sixteen
/// add chains overlap (a code alone has four, so one add per chain latency at best).
pub fn adc_codes<'c>(
    table: &[TableRow],
    codes: impl Iterator<Item = &'c [u8]>,
    out: &mut Vec<f32>,
    post: impl Fn(f32) -> f32,
) {
    match table.len() {
        16 => adc_groups(&table[..16], codes, out, post),
        32 => adc_groups(&table[..32], codes, out, post),
        64 => adc_groups(&table[..64], codes, out, post),
        _ => adc_groups(table, codes, out, post),
    }
}

#[inline(always)]
fn adc_groups<'c>(
    table: &[TableRow],
    mut codes: impl Iterator<Item = &'c [u8]>,
    out: &mut Vec<f32>,
    post: impl Fn(f32) -> f32,
) {
    loop {
        let mut group: [&[u8]; 4] = [&[]; 4];
        for (k, slot) in group.iter_mut().enumerate() {
            match codes.next() {
                Some(c) => *slot = c,
                None => {
                    out.extend(group[..k].iter().map(|c| post(adc_lanes([*c], table)[0])));
                    return;
                }
            }
        }
        out.extend(adc_lanes(group, table).map(&post));
    }
}

/// [`adc`] of `N` codes of `table.len()` bytes at once, each summed in `adc`'s order (lane
/// `l` takes rows `l`, `l + 4`, ...). Codes are read four bytes at a time and split in
/// registers: a byte load per lookup made loads the x86 bound.
#[inline(always)]
fn adc_lanes<const N: usize>(codes: [&[u8]; N], table: &[TableRow]) -> [f32; N] {
    let (t4, t_tail) = table.as_chunks::<4>();
    let n = t4.len();
    let c4 = codes.map(|c| &c.as_chunks::<4>().0[..n]);
    let mut acc = [[0f32; 4]; N];
    for (i, t) in t4.iter().enumerate() {
        let t = opaque_ref(t);
        for (a, c) in acc.iter_mut().zip(&c4) {
            let w = u32::from_le_bytes(c[i]);
            for (l, a) in a.iter_mut().enumerate() {
                *a += t[l][(w >> (8 * l)) as u8 as usize];
                opaque(a);
            }
        }
    }
    let mut out = [0f32; N];
    for ((o, a), c) in out.iter_mut().zip(acc).zip(codes) {
        let tail: f32 = (t_tail.iter().zip(&c[4 * n..]))
            .map(|(t, &c)| t[c as usize])
            .sum();
        *o = (a[0] + a[1]) + (a[2] + a[3]) + tail;
    }
    out
}

/// Hides `x` from the optimizer at no cost (an empty asm block on its register), so LLVM's SLP
/// vectorizer cannot pack the scalar add chains above into vectors built lane by lane from
/// scalar loads, which took more instructions per lookup than the scalar adds.
#[inline(always)]
fn opaque(x: &mut f32) {
    // SAFETY: an empty asm block reads and writes nothing but the register it is given.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        std::arch::asm!(
            "/* {0} */",
            inout(xmm_reg) * x,
            options(pure, nomem, nostack, preserves_flags)
        );
    }
    #[cfg(target_arch = "aarch64")]
    unsafe {
        std::arch::asm!(
            "/* {0:s} */",
            inout(vreg) * x,
            options(pure, nomem, nostack, preserves_flags)
        );
    }
}

/// `r`, which the optimizer must hold in one register: so the rows of a block are addressed
/// from it plus a constant, rather than from a base and a separate induction offset, which
/// cost x86 an add per lookup (no base + base + index × 4 + offset address exists).
#[inline(always)]
#[allow(clippy::pointers_in_nomem_asm_block)] // the block passes the pointer through, unread
fn opaque_ref<T>(r: &T) -> &T {
    let mut p = std::ptr::from_ref(r);
    // SAFETY: an empty asm block returns the pointer it was given.
    unsafe {
        std::arch::asm!("/* {0} */", inout(reg) p, options(pure, nomem, nostack, preserves_flags));
        &*p
    }
}

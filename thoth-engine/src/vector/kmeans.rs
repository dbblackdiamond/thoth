//! Training a Codebook from a sample: k-means for the coarse centroids, then k-means per
//! subspace for the PQ centroids. Seeded, so the same sample and version train the same
//! Codebook, whatever the threads.
use std::collections::HashMap;
use thoth_format::{l2_squared, Coarse, Pq, GROUPED_LISTS, PQ_CENTROIDS};

/// SplitMix64.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform enough below `n` for sampling (`n` is far below 2^64).
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Sampled rows, each kept as 8-bit codes over its own range: value `min + code × step`, in
/// f64. A quarter of f32's bytes, so thousands of lists train within one worker share
/// (thoth-ng-7oh); a value is off by at most half a step, 1/510 of its row's range.
pub struct Rows {
    pub dims: usize,
    pub(super) codes: Vec<u8>,
    /// `(min, step)` per row.
    pub(super) ranges: Vec<(f32, f32)>,
}

impl Rows {
    pub fn new(dims: usize) -> Self {
        Self {
            dims,
            codes: Vec::new(),
            ranges: Vec::new(),
        }
    }

    /// Bytes `rows` rows of `dims` take.
    pub fn bytes(rows: usize, dims: usize) -> u64 {
        (rows * (dims + 8)) as u64
    }

    pub fn len(&self) -> usize {
        self.ranges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// Appends a row of finite values.
    pub fn push(&mut self, row: &[f32]) {
        self.codes.resize(self.codes.len() + self.dims, 0);
        self.ranges.push((0.0, 0.0));
        self.set(self.len() - 1, row);
    }

    /// Appends `other`'s rows, of the same dims, as they are.
    pub fn append(&mut self, other: Rows) {
        assert_eq!(self.dims, other.dims, "rows of other dims");
        self.codes.extend(other.codes);
        self.ranges.extend(other.ranges);
    }

    /// Replaces row `i` with a row of finite values.
    pub fn set(&mut self, i: usize, row: &[f32]) {
        let min = row.iter().copied().fold(f32::INFINITY, f32::min);
        let max = row.iter().copied().fold(f32::NEG_INFINITY, f32::max);
        // In f64, so a range spanning most of f32 still has a finite step.
        let step = ((f64::from(max) - f64::from(min)) / 255.0) as f32;
        for (c, x) in self.codes[i * self.dims..][..self.dims].iter_mut().zip(row) {
            *c = if step > 0.0 {
                ((f64::from(*x) - f64::from(min)) / f64::from(step)).round() as u8
            } else {
                0
            };
        }
        self.ranges[i] = (min, step);
    }

    /// Row `i`'s value at dimension `d`.
    pub fn value(&self, i: usize, d: usize) -> f32 {
        let (min, step) = self.ranges[i];
        let c = self.codes[i * self.dims + d];
        // Clamped: a step rounded up must not take the top code past f32's range.
        (f64::from(min) + f64::from(c) * f64::from(step))
            .clamp(f64::from(f32::MIN), f64::from(f32::MAX)) as f32
    }

    /// Writes row `i` into `out`.
    pub fn row(&self, i: usize, out: &mut [f32]) {
        for (d, o) in out.iter_mut().enumerate() {
            *o = self.value(i, d);
        }
    }
}

/// A seeded uniform random order of `0..n`, drawn lazily (sparse Fisher-Yates): it holds one
/// entry per draw at most, never `n`.
pub struct Shuffle {
    n: u64,
    drawn: u64,
    /// Positions at or past `drawn` whose value was swapped away from themselves.
    moved: HashMap<u64, u64>,
}

impl Shuffle {
    pub fn new(n: u64) -> Self {
        Self {
            n,
            drawn: 0,
            moved: HashMap::new(),
        }
    }

    /// The next value of the order, `None` once all `n` are drawn.
    pub fn draw(&mut self, rng: &mut Rng) -> Option<u64> {
        let i = self.drawn;
        if i == self.n {
            return None;
        }
        let j = i + rng.below(self.n - i);
        let here = self.moved.remove(&i).unwrap_or(i);
        let pick = if j == i {
            here
        } else {
            self.moved.insert(j, here).unwrap_or(j)
        };
        self.drawn += 1;
        Some(pick)
    }

    pub fn remaining(&self) -> u64 {
        self.n - self.drawn
    }
}

/// Sampled vectors read from the Segments at a time, as f16 before they join the sample.
pub const READ_ROWS: usize = 1024;

/// Bytes training holds: the sample and a read of [`READ_ROWS`] f16 rows; k-means' centroids
/// and their groups, per row its list, distance and place in the order by list, per list its
/// start, each thread's tile of rows and the update's row; then, beside the coarse
/// centroids, the PQ centroids and one subspace's rows of `sub_dims`.
pub fn training_bytes(
    rows: usize,
    dims: usize,
    nlist: usize,
    sub_dims: usize,
    threads: usize,
) -> u64 {
    Rows::bytes(rows, dims)
        + (2 * READ_ROWS.min(rows) * dims) as u64
        + Rows::bytes(rows, sub_dims)
        + (Coarse::bytes(nlist, dims)
            + 4 * PQ_CENTROIDS * dims
            + rows * 16
            + nlist * 8
            + threads * TILE_ROWS * dims * 4
            + dims * 12) as u64
}

/// Lloyd's k-means over `sample` from `nlist` distinct sample rows, its assignment step on
/// `threads` threads through [`Coarse::assign`] (grouped from `GROUPED_LISTS` lists, so
/// approximate there). A list left empty takes the row farthest from its centroid. Stops after
/// `iterations` rounds or once no row changes list. Needs at least `nlist` rows.
pub fn kmeans(
    sample: &Rows,
    nlist: usize,
    iterations: u32,
    rng: &mut Rng,
    threads: usize,
) -> Vec<f32> {
    kmeans_until(sample, nlist, iterations, rng, threads, &|| false).expect("never stopped")
}

/// Rows each assigning thread places between two calls of a training's `stop`.
const STOP_ROWS: usize = 1024;
/// Rows an assigning thread decodes, then places together ([`Coarse::assign_batch`]'s tile;
/// thoth-ng-opu). [`STOP_ROWS`] is a multiple of it.
const TILE_ROWS: usize = 64;

/// [`kmeans`], calling `stop` before each round and every [`STOP_ROWS`] rows each thread
/// assigns: `None` once it returns true (thoth-ng-4lg). Until then the same centroids.
pub fn kmeans_until(
    sample: &Rows,
    nlist: usize,
    iterations: u32,
    rng: &mut Rng,
    threads: usize,
    stop: &(dyn Fn() -> bool + Sync),
) -> Option<Vec<f32>> {
    let (n, dims) = (sample.len(), sample.dims);
    assert!(n >= nlist && nlist > 0, "{n} rows for {nlist} lists");
    let mut order: Vec<u32> = (0..n as u32).collect();
    for i in 0..nlist {
        let j = i + rng.below((n - i) as u64) as usize;
        order.swap(i, j);
    }
    let mut centroids = vec![0f32; nlist * dims];
    for (c, &i) in centroids.chunks_exact_mut(dims).zip(&order) {
        sample.row(i as usize, c);
    }
    let mut assign = vec![u32::MAX; n];
    let mut dist = vec![0f32; n];
    let mut starts = vec![0u32; nlist + 1];
    let (mut sum, mut row) = (vec![0f64; dims], vec![0f32; dims]);
    for _ in 0..iterations {
        if stop() {
            return None;
        }
        let coarse = Coarse::new(centroids, dims);
        coarse.group_on(threads);
        let moved = assign_rows(sample, &coarse, &mut assign, &mut dist, threads, stop);
        centroids = coarse.into_centroids();
        if !moved? {
            break;
        }
        // Rows by list, ascending within one: a counting sort into `order`.
        starts.fill(0);
        for &l in &assign {
            starts[l as usize + 1] += 1;
        }
        for l in 0..nlist {
            starts[l + 1] += starts[l];
        }
        for (i, &l) in assign.iter().enumerate() {
            order[starts[l as usize] as usize] = i as u32;
            starts[l as usize] += 1;
        }
        // `starts[l]` now ends list `l`.
        let mut start = 0;
        for l in 0..nlist {
            let rows = &order[start..starts[l] as usize];
            start = starts[l] as usize;
            let c = &mut centroids[l * dims..(l + 1) * dims];
            if rows.is_empty() {
                let far = (0..n).max_by(|a, b| dist[*a].total_cmp(&dist[*b])).unwrap();
                sample.row(far, c);
                // Not taken again this round. Its assignment stays stale, so the next round
                // sees it move and recomputes every centroid.
                dist[far] = 0.0;
                continue;
            }
            sum.fill(0.0);
            for &i in rows {
                sample.row(i as usize, &mut row);
                for (s, x) in sum.iter_mut().zip(&row) {
                    *s += f64::from(*x);
                }
            }
            for (c, s) in c.iter_mut().zip(&sum) {
                *c = (s / rows.len() as f64) as f32;
            }
        }
    }
    Some(centroids)
}

/// PQ centroids for `m` subspaces, laid out as [`Pq::new`] takes them (per dimension, the
/// 256 centroids' values): per subspace, [`kmeans`] over the sample's runs of its dimensions,
/// raw (never residuals to a list centroid: codes must not depend on a list, ADR 0012). A
/// sample of fewer than 256 rows trains one centroid per row and repeats the first in the
/// slots left over, which encoding never picks (the lowest centroid wins a tie).
pub fn pq(sample: &Rows, m: usize, iterations: u32, rng: &mut Rng, threads: usize) -> Vec<f32> {
    pq_until(sample, m, iterations, rng, threads, &|| false).expect("never stopped")
}

/// [`pq`], each subspace's k-means [`kmeans_until`] `stop`: `None` once it stopped one.
pub fn pq_until(
    sample: &Rows,
    m: usize,
    iterations: u32,
    rng: &mut Rng,
    threads: usize,
    stop: &(dyn Fn() -> bool + Sync),
) -> Option<Vec<f32>> {
    let (n, dims) = (sample.len(), sample.dims);
    let k = n.min(PQ_CENTROIDS);
    let mut out = vec![0f32; PQ_CENTROIDS * dims];
    for j in 0..m {
        let r = Pq::subspace(dims, m, j);
        let w = r.len();
        let mut rows = Rows::new(w);
        let mut run = vec![0f32; w];
        for i in 0..n {
            for (x, d) in run.iter_mut().zip(r.clone()) {
                *x = sample.value(i, d);
            }
            rows.push(&run);
        }
        let c = kmeans_until(&rows, k, iterations, rng, threads, stop)?;
        for (t, d) in r.enumerate() {
            for (slot, o) in out[PQ_CENTROIDS * d..][..PQ_CENTROIDS]
                .iter_mut()
                .enumerate()
            {
                *o = c[if slot < k { slot } else { 0 } * w + t];
            }
        }
    }
    Some(out)
}

/// Assigns every row to its list and distance on `threads` threads, each over a contiguous
/// run of rows; true if any row changed list, `None` if `stop` did.
fn assign_rows(
    sample: &Rows,
    coarse: &Coarse,
    assign: &mut [u32],
    dist: &mut [f32],
    threads: usize,
    stop: &(dyn Fn() -> bool + Sync),
) -> Option<bool> {
    // Each thread a run of at least `STOP_ROWS`: a 4-bit PQ subspace's k-means runs all its
    // rounds (16 centroids; 256 matched a small sample's rows and stopped after one), and a
    // thread per core per round made a 200-row training take 1.5 s on a loaded 12-thread host.
    let chunk = assign.len().div_ceil(threads.max(1)).max(STOP_ROWS);
    let nlist = coarse.nlist();
    // PQ's subspaces (16 dims at 1024): every centroid at once, dimension by dimension, so the
    // sums vectorize across centroids instead of each ending in a 16-lane reduction. PQ
    // training took 4x the coarse k-means, ~80% of a first Codebook's 50-110 s (thoth-ng-j7v).
    let by_dim = (sample.dims <= BY_DIM_MAX && nlist < GROUPED_LISTS).then(|| {
        let mut t = vec![0f32; nlist * sample.dims];
        for l in 0..nlist {
            for (d, x) in coarse.centroid(l as u32).iter().enumerate() {
                t[d * nlist + l] = *x;
            }
        }
        t
    });
    let by_dim = by_dim.as_deref();
    std::thread::scope(|s| {
        let runs: Vec<_> = assign
            .chunks_mut(chunk)
            .zip(dist.chunks_mut(chunk))
            .enumerate()
            .map(|(t, (assign, dist))| {
                s.spawn(move || {
                    let dims = sample.dims;
                    let mut tile = vec![0f32; TILE_ROWS * dims];
                    let (mut sums, mut lists) = (vec![0f32; nlist], Vec::new());
                    let mut moved = false;
                    let tiles = assign.chunks_mut(TILE_ROWS).zip(dist.chunks_mut(TILE_ROWS));
                    for (b, (assign, dist)) in tiles.enumerate() {
                        if b > 0 && (b * TILE_ROWS).is_multiple_of(STOP_ROWS) && stop() {
                            return None;
                        }
                        let rows = &mut tile[..assign.len() * dims];
                        for (j, row) in rows.chunks_exact_mut(dims).enumerate() {
                            sample.row(t * chunk + b * TILE_ROWS + j, row);
                        }
                        if by_dim.is_none() {
                            lists.clear();
                            coarse.assign_batch(rows, true, &mut lists);
                        }
                        let each = assign.iter_mut().zip(dist).zip(rows.chunks_exact(dims));
                        for (j, ((a, d), row)) in each.enumerate() {
                            let (l, at) = match by_dim {
                                Some(by_dim) => nearest_by_dim(by_dim, row, &mut sums),
                                None => (lists[j], l2_squared(row, coarse.centroid(lists[j]))),
                            };
                            moved |= *a != l;
                            *a = l;
                            *d = at;
                        }
                    }
                    Some(moved)
                })
            })
            .collect();
        runs.into_iter()
            .map(|r| r.join().expect("a k-means thread panicked"))
            .try_fold(false, |a, b| Some(a | b?))
    })
}

/// Rows of at most this many dims take [`nearest_by_dim`]: up to 16, its sums are
/// [`l2_squared`]'s, in the same order (one lane per dimension, then added up in order).
const BY_DIM_MAX: usize = 16;

/// The centroid nearest `row` by squared L2, the lowest on a tie, and its distance, with
/// `by_dim` holding every centroid's value at dimension 0, then at 1, ... (`sums` is
/// scratch, one per centroid). Never NaN-picked: a centroid at NaN or infinity loses to any
/// finite one, as with [`Coarse::assign`].
fn nearest_by_dim(by_dim: &[f32], row: &[f32], sums: &mut [f32]) -> (u32, f32) {
    // Blocks of 32 centroids stay in registers across the dimensions, as in `Pq::encode`.
    const BLOCK: usize = 32;
    let nlist = sums.len();
    let (blocks, rest) = sums.as_chunks_mut::<BLOCK>();
    for (b, out) in blocks.iter_mut().enumerate() {
        let mut acc = [0f32; BLOCK];
        for (d, x) in row.iter().enumerate() {
            let c: &[f32; BLOCK] = by_dim[d * nlist + b * BLOCK..][..BLOCK]
                .try_into()
                .expect("a block");
            acc.iter_mut()
                .zip(c)
                .for_each(|(a, c)| *a += (x - c) * (x - c));
        }
        *out = acc;
    }
    let done = nlist - rest.len();
    rest.fill(0.0);
    for (x, c) in row.iter().zip(by_dim.chunks_exact(nlist)) {
        rest.iter_mut()
            .zip(&c[done..])
            .for_each(|(s, c)| *s += (x - c) * (x - c));
    }
    let mut best = (0, f32::INFINITY);
    for (l, &s) in sums.iter().enumerate() {
        if s < best.1 {
            best = (l as u32, s);
        }
    }
    (best.0, if best.1.is_finite() { best.1 } else { sums[0] })
}

/// Per-dimension minimum and SQ8 step over `n` sampled rows of finite values, `value(row,
/// dim)`: 256 levels span each dimension's range between the `clip` and `1 - clip`
/// quantiles, so a few outliers do not widen every step (they quantize to the range's ends).
/// The width is computed in f64, so a range spanning most of f32 still yields a finite step.
/// Training no longer makes SQ8 Codebooks (ADR 0012); the recall bench compares against them.
pub fn sq8_range(
    n: usize,
    dims: usize,
    clip: f64,
    value: impl Fn(usize, usize) -> f32,
) -> (Vec<f32>, Vec<f32>) {
    let cut = ((n.saturating_sub(1)) as f64 * clip) as usize;
    let mut column = Vec::with_capacity(n);
    let (mut lo, mut step) = (Vec::with_capacity(dims), Vec::with_capacity(dims));
    for d in 0..dims {
        column.clear();
        column.extend((0..n).map(|i| value(i, d)));
        let l = *column.select_nth_unstable_by(cut, f32::total_cmp).1;
        let h = *column.select_nth_unstable_by(n - 1 - cut, f32::total_cmp).1;
        lo.push(l);
        step.push(((f64::from(h) - f64::from(l)) / 255.0) as f32);
    }
    (lo, step)
}

#[cfg(test)]
pub(super) fn rows(flat: &[f32], dims: usize) -> Rows {
    let mut r = Rows::new(dims);
    flat.chunks_exact(dims).for_each(|row| r.push(row));
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kmeans_finds_well_separated_clusters_and_refills_empty_lists() {
        let mut rng = Rng::new(1);
        let centers = [[0.0f32, 0.0], [100.0, 0.0], [0.0, 100.0]];
        let mut sample = Vec::new();
        for i in 0..300 {
            let c = centers[i % 3];
            sample.extend([c[0] + (rng.below(100) as f32) / 100.0, c[1]]);
        }
        let mut c = kmeans(&rows(&sample, 2), 3, 20, &mut rng, 2);
        let mut found: Vec<(i32, i32)> = c
            .as_chunks::<2>()
            .0
            .iter()
            .map(|p| ((p[0] / 10.0).round() as i32, (p[1] / 10.0).round() as i32))
            .collect();
        found.sort();
        assert_eq!(found, vec![(0, 0), (0, 10), (10, 0)], "{c:?}");
        // Four lists over three distinct points: a list never stays empty.
        let dup: Vec<f32> = [[1.0f32, 1.0], [2.0, 2.0], [3.0, 3.0], [3.0, 3.0]].concat();
        c = kmeans(&rows(&dup, 2), 4, 5, &mut rng, 3);
        assert_eq!(c.len(), 8);
        assert!(c.iter().all(|x| x.is_finite()));
    }

    #[test]
    fn a_shuffle_draws_each_value_once_in_a_uniform_order() {
        let mut rng = Rng::new(7);
        let mut s = Shuffle::new(10_000);
        let first: Vec<u64> = (0..100).map(|_| s.draw(&mut rng).unwrap()).collect();
        let late = first.iter().filter(|&&v| v >= 5000).count();
        assert!(
            (30..=70).contains(&late),
            "{late} of 100 from the second half"
        );
        assert_eq!(s.remaining(), 9_900);
        let mut all: Vec<u64> = first;
        all.extend(std::iter::from_fn(|| s.draw(&mut rng)));
        all.sort_unstable();
        assert_eq!(all, (0..10_000).collect::<Vec<_>>());
        assert!(s.moved.is_empty());
    }
}

#[cfg(test)]
mod more_tests {
    use super::*;

    #[test]
    fn lists_left_empty_by_the_seeds_take_the_farthest_rows() {
        // Every seed is very likely a copy of A, so two lists start empty.
        let mut sample = vec![0.0f32; 2 * 100];
        sample.extend([100.0, 0.0, 0.0, 100.0]);
        let mut rng = Rng::new(5);
        let c = kmeans(&rows(&sample, 2), 3, 10, &mut rng, 1);
        let mut found: Vec<(i32, i32)> = c
            .as_chunks::<2>()
            .0
            .iter()
            .map(|p| (p[0].round() as i32, p[1].round() as i32))
            .collect();
        found.sort();
        assert_eq!(
            found,
            vec![(0, 0), (0, 100), (100, 0)],
            "distinct centroids"
        );
    }

    #[test]
    fn sampled_rows_keep_each_value_within_half_a_step_of_their_range() {
        let mut rng = Rng::new(3);
        let row: Vec<f32> = (0..1000).map(|_| rng.below(1 << 20) as f32 - 3e5).collect();
        let r = rows(&row, 1000);
        let (lo, hi) = (-3e5f32, 1048576.0 - 3e5);
        for (d, x) in row.iter().enumerate() {
            assert!((r.value(0, d) - x).abs() <= (hi - lo) / 510.0 * 1.01, "{d}");
        }
        // A constant row is exact; a row spanning f32 stays finite at both ends.
        let r = rows(&[2.5, 2.5, -f32::MAX, f32::MAX], 2);
        assert_eq!((r.value(0, 0), r.value(0, 1)), (2.5, 2.5));
        assert_eq!((r.value(1, 0), r.value(1, 1)), (-f32::MAX, f32::MAX));
    }

    #[test]
    fn four_thousand_lists_of_1024_dims_train_within_one_default_share() {
        // 12 rows per list: at matched codes scanned, 8 to 16 rows per list recalled as well
        // as 32 on the soak's vectors (thoth-ng-7oh).
        let share = crate::config::EngineConfig::default()
            .memory
            .index_build_worker_bytes;
        let needed = training_bytes(12 * 4096, 1024, 4096, 16, 13);
        assert!(needed <= share, "{needed} > {share}");
    }

    #[test]
    fn kmeans_trains_the_same_centroids_whatever_the_threads() {
        // 1,024 lists: assignment goes through groups.
        let (dims, nlist) = (8, 1024);
        let mut rng = Rng::new(9);
        let flat: Vec<f32> = (0..4 * nlist * dims)
            .map(|_| rng.below(1000) as f32)
            .collect();
        let sample = rows(&flat, dims);
        let train = |threads| kmeans(&sample, nlist, 3, &mut Rng::new(4), threads);
        let one = train(1);
        assert_eq!(one, train(5));
        assert!(one.iter().all(|x| x.is_finite()));
    }

    #[test]
    fn a_stop_ends_kmeans_inside_an_assignment_and_pq_before_its_next_subspace() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let mut rng = Rng::new(9);
        let flat: Vec<f32> = (0..4 * STOP_ROWS * 4)
            .map(|_| rng.below(100) as f32)
            .collect();
        let sample = rows(&flat, 4);
        // False before the first round, true at the first check inside its assignment.
        let calls = AtomicU32::new(0);
        let stop = || calls.fetch_add(1, Ordering::Relaxed) >= 1;
        assert_eq!(
            kmeans_until(&sample, 8, 5, &mut Rng::new(1), 1, &stop),
            None
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(pq_until(&sample, 2, 5, &mut Rng::new(1), 2, &|| true), None);
    }

    #[test]
    fn sq8_spans_256_levels_between_the_clip_quantiles() {
        let col: Vec<f32> = (0..=255).map(|x| x as f32).collect();
        let (lo, step) = sq8_range(col.len(), 1, 0.0, |i, _| col[i]);
        assert_eq!((lo[0], step[0]), (0.0, 1.0));
        // One far outlier among 1,001 values: clipping 0.1% at each end drops one value at
        // each end, the outlier with it, so the step stays near 1.
        let mut col: Vec<f32> = (0..1000).map(|x| x as f32 * 0.255).collect();
        col.push(1e30);
        let (lo, step) = sq8_range(col.len(), 1, 0.001, |i, _| col[i]);
        assert_eq!(lo[0], 0.255);
        assert!((0.99..1.0).contains(&step[0]), "{}", step[0]);
        // Finite values spanning most of f32 give a finite step.
        let (lo, step) = sq8_range(2, 1, 0.001, |i, _| [-3e38, 3e38][i]);
        assert!(lo[0].is_finite() && step[0].is_finite() && step[0] > 0.0);
    }
}

#[cfg(test)]
mod partition_tests {
    use super::*;
    use thoth_format::{Codebook, FileHeader, Metric};

    /// Standard normal, by Box-Muller.
    fn gauss(rng: &mut Rng) -> f32 {
        let u = |rng: &mut Rng| ((rng.next() >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
        let (a, b) = (u(rng), u(rng));
        ((-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()) as f32
    }

    /// `n` Gaussian vectors of `dims`, each rescaled to a norm drawn from 0.2..3.
    fn mixed_norms(rng: &mut Rng, n: usize, dims: usize) -> Vec<Vec<f32>> {
        (0..n)
            .map(|_| {
                let v: Vec<f32> = (0..dims).map(|_| gauss(rng)).collect();
                let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
                let target = 0.2 + 2.8 * ((rng.next() >> 40) as f32 / (1u64 << 24) as f32);
                v.iter().map(|x| x / norm * target).collect()
            })
            .collect()
    }

    /// Recall@10 when probing `nprobe` of 32 lists, candidates ranked exactly by the metric.
    fn partition_recall(metric: Metric, nprobe: usize) -> f64 {
        let (dims, nlist, k) = (16, 32, 10);
        let mut rng = Rng::new(11);
        let data = mixed_norms(&mut rng, 4000, dims);
        let queries = mixed_norms(&mut rng, 50, dims);
        let prepared: Vec<Vec<f32>> = data
            .iter()
            .map(|v| metric.prepare(v).unwrap().into_owned())
            .collect();
        let sample: Vec<f32> = prepared.iter().flatten().copied().collect();
        let centroids = kmeans(&rows(&sample, dims), nlist, 20, &mut rng, 2);
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 1,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let cb = Codebook::new(
            header,
            1,
            1,
            dims as u32,
            centroids,
            vec![0.0; dims],
            vec![1.0; dims],
        )
        .unwrap()
        .with_metric(metric);
        let lists: Vec<u32> = prepared.iter().map(|v| cb.assign(v)).collect();
        let mut found = 0;
        for q in &queries {
            let q = metric.prepare(q).unwrap();
            let rank = |ids: &mut Vec<usize>| {
                ids.sort_by(|a, b| {
                    metric
                        .distance(&q, &prepared[*a])
                        .total_cmp(&metric.distance(&q, &prepared[*b]))
                        .then(a.cmp(b))
                });
                ids.truncate(k);
            };
            let mut truth: Vec<usize> = (0..prepared.len()).collect();
            rank(&mut truth);
            let probes = cb.nearest_lists(&q, nprobe);
            let mut got: Vec<usize> = (0..prepared.len())
                .filter(|i| probes.contains(&lists[*i]))
                .collect();
            rank(&mut got);
            found += got.iter().filter(|i| truth.contains(i)).count();
        }
        found as f64 / (k * queries.len()) as f64
    }

    /// 4,000 16-dim Gaussian vectors with norms in 0.2..3, unclustered, so every metric is at
    /// its hardest. Measured (seeded): L2 0.732, cosine 0.686, inner product 0.608 (0.736,
    /// 0.700, 0.628 when the sample was f32, before thoth-ng-7oh's 8-bit rows). For inner
    /// product, assigning lists by L2 cells instead of `-v·c` measured the same over six seeds
    /// (0.653 against 0.659 mean recall, one list of a third of the vectors against empty
    /// lists), as did MIPS-to-L2 augmentation (0.624) and radius-bound probing (0.656); plain
    /// k-means also beat spherical k-means for cosine (0.700 against 0.688). So training stays
    /// plain k-means for every metric, and only distances follow the metric.
    #[test]
    fn lists_partition_well_for_every_metric_at_4_of_32() {
        for (metric, floor) in [
            (Metric::L2, 0.7),
            (Metric::Cosine, 0.65),
            (Metric::InnerProduct, 0.6),
        ] {
            let r = partition_recall(metric, 4);
            println!("{metric:?} recall@10 at 4 of 32: {r}");
            assert!(r >= floor, "{metric:?} recall@10 {r} below {floor}");
            assert!(
                r < partition_recall(metric, 16),
                "{metric:?}: more lists find more"
            );
        }
    }

    #[test]
    fn up_to_16_dims_the_by_dimension_scan_is_assigns_exact_choice_and_distance() {
        let mut rng = Rng::new(11);
        for dims in 1..=BY_DIM_MAX {
            let nlist = 256;
            let centroids: Vec<f32> = (0..nlist * dims).map(|_| gauss(&mut rng)).collect();
            let coarse = Coarse::new(centroids, dims);
            let mut by_dim = vec![0f32; nlist * dims];
            for l in 0..nlist {
                for (d, x) in coarse.centroid(l as u32).iter().enumerate() {
                    by_dim[d * nlist + l] = *x;
                }
            }
            let mut sums = vec![0f32; nlist];
            for i in 0..500 {
                // Some rows on a centroid, so ties at 0 are met too.
                let row: Vec<f32> = match i % 5 {
                    0 => coarse.centroid((i % nlist) as u32).to_vec(),
                    _ => (0..dims).map(|_| gauss(&mut rng) * 3.0).collect(),
                };
                let l = coarse.assign(&row, true);
                let want = (l, l2_squared(&row, coarse.centroid(l)));
                let got = nearest_by_dim(&by_dim, &row, &mut sums);
                assert_eq!(
                    (got.0, got.1.to_bits()),
                    (want.0, want.1.to_bits()),
                    "{dims}"
                );
            }
        }
    }
}

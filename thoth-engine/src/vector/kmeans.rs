//! Training a Codebook from a sample: k-means for the coarse centroids, the sample's range for
//! SQ8. Seeded, so the same sample and version train the same Codebook.
use thoth_format::l2_squared;

/// SplitMix64.
pub(crate) struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next(&mut self) -> u64 {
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

/// Fixed-size uniform sample of a stream of rows (Algorithm R).
pub(crate) struct Reservoir {
    pub dims: usize,
    pub capacity: usize,
    pub rows: Vec<f32>,
    pub seen: u64,
}

impl Reservoir {
    pub fn offer(&mut self, row: &[f32], rng: &mut Rng) {
        self.seen += 1;
        if self.rows.len() < self.capacity * self.dims {
            self.rows.extend_from_slice(row);
            return;
        }
        let j = rng.below(self.seen) as usize;
        if j < self.capacity {
            self.rows[j * self.dims..(j + 1) * self.dims].copy_from_slice(row);
        }
    }
}

/// Bytes [`kmeans`] holds besides the sample: centroids, sums, assignments and distances.
pub(crate) fn kmeans_bytes(rows: usize, dims: usize, nlist: usize) -> u64 {
    (nlist * dims * (4 + 8) + rows * (4 + 4 + 8)) as u64
}

/// Lloyd's k-means over `sample` (rows of `dims`) from `nlist` distinct sample rows. A list left
/// empty takes the row farthest from its centroid. Stops after `iterations` rounds or once no
/// row changes list. Needs at least `nlist` rows.
pub(crate) fn kmeans(
    sample: &[f32],
    dims: usize,
    nlist: usize,
    iterations: u32,
    rng: &mut Rng,
) -> Vec<f32> {
    let n = sample.len() / dims;
    assert!(n >= nlist && nlist > 0, "{n} rows for {nlist} lists");
    let row = |i: usize| &sample[i * dims..(i + 1) * dims];
    let mut order: Vec<usize> = (0..n).collect();
    for i in 0..nlist {
        let j = i + rng.below((n - i) as u64) as usize;
        order.swap(i, j);
    }
    let mut centroids: Vec<f32> = order[..nlist]
        .iter()
        .flat_map(|&i| row(i))
        .copied()
        .collect();
    drop(order);
    let mut assign = vec![u32::MAX; n];
    let mut dist = vec![0f32; n];
    let mut sums = vec![0f64; nlist * dims];
    let mut counts = vec![0u32; nlist];
    for _ in 0..iterations {
        let mut moved = false;
        for i in 0..n {
            let (l, d) = nearest(&centroids, dims, row(i));
            moved |= assign[i] != l;
            assign[i] = l;
            dist[i] = d;
        }
        if !moved {
            break;
        }
        sums.fill(0.0);
        counts.fill(0);
        for (i, &l) in assign.iter().enumerate() {
            let l = l as usize;
            counts[l] += 1;
            for (s, x) in sums[l * dims..(l + 1) * dims].iter_mut().zip(row(i)) {
                *s += f64::from(*x);
            }
        }
        for l in 0..nlist {
            let c = &mut centroids[l * dims..(l + 1) * dims];
            if counts[l] > 0 {
                for (c, s) in c.iter_mut().zip(&sums[l * dims..(l + 1) * dims]) {
                    *c = (s / f64::from(counts[l])) as f32;
                }
            } else {
                let far = (0..n).max_by(|a, b| dist[*a].total_cmp(&dist[*b])).unwrap();
                c.copy_from_slice(row(far));
                // Not taken again this round. Its assignment stays stale, so the next round
                // sees it move and recomputes every centroid.
                dist[far] = 0.0;
            }
        }
    }
    centroids
}

fn nearest(centroids: &[f32], dims: usize, v: &[f32]) -> (u32, f32) {
    let mut best = (0, f32::INFINITY);
    for (l, c) in centroids.chunks_exact(dims).enumerate() {
        let d = l2_squared(v, c);
        if d < best.1 {
            best = (l as u32, d);
        }
    }
    best
}

/// Per-dimension minimum and SQ8 step over a sample of finite rows: 256 levels span each
/// dimension's range between the `clip` and `1 - clip` quantiles, so a few outliers do not
/// widen every step (they quantize to the range's ends). The width is computed in f64, so a
/// range spanning most of f32 still yields a finite step.
pub(crate) fn sq8_range(sample: &[f32], dims: usize, clip: f64) -> (Vec<f32>, Vec<f32>) {
    let n = sample.len() / dims;
    let cut = ((n.saturating_sub(1)) as f64 * clip) as usize;
    let mut column = Vec::with_capacity(n);
    let (mut lo, mut step) = (Vec::with_capacity(dims), Vec::with_capacity(dims));
    for d in 0..dims {
        column.clear();
        column.extend(sample.chunks_exact(dims).map(|row| row[d]));
        let l = *column.select_nth_unstable_by(cut, f32::total_cmp).1;
        let h = *column.select_nth_unstable_by(n - 1 - cut, f32::total_cmp).1;
        lo.push(l);
        step.push(((f64::from(h) - f64::from(l)) / 255.0) as f32);
    }
    (lo, step)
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
        let mut c = kmeans(&sample, 2, 3, 20, &mut rng);
        let mut found: Vec<(i32, i32)> = c
            .chunks_exact(2)
            .map(|p| ((p[0] / 10.0).round() as i32, (p[1] / 10.0).round() as i32))
            .collect();
        found.sort();
        assert_eq!(found, vec![(0, 0), (0, 10), (10, 0)], "{c:?}");
        // Four lists over three distinct points: a list never stays empty.
        let dup: Vec<f32> = [[1.0f32, 1.0], [2.0, 2.0], [3.0, 3.0], [3.0, 3.0]].concat();
        c = kmeans(&dup, 2, 4, 5, &mut rng);
        assert_eq!(c.len(), 8);
        assert!(c.iter().all(|x| x.is_finite()));
    }

    #[test]
    fn a_reservoir_keeps_a_uniform_sample_of_fixed_size() {
        let mut rng = Rng::new(7);
        let mut r = Reservoir {
            dims: 1,
            capacity: 100,
            rows: Vec::new(),
            seen: 0,
        };
        for i in 0..10_000 {
            r.offer(&[i as f32], &mut rng);
        }
        assert_eq!((r.rows.len(), r.seen), (100, 10_000));
        let late = r.rows.iter().filter(|x| **x >= 5000.0).count();
        assert!(
            (30..=70).contains(&late),
            "{late} of 100 from the second half"
        );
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
        let c = kmeans(&sample, 2, 3, 10, &mut rng);
        let mut found: Vec<(i32, i32)> = c
            .chunks_exact(2)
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
    fn sq8_spans_256_levels_between_the_clip_quantiles() {
        let col: Vec<f32> = (0..=255).map(|x| x as f32).collect();
        let (lo, step) = sq8_range(&col, 1, 0.0);
        assert_eq!((lo[0], step[0]), (0.0, 1.0));
        // One far outlier among 1,001 values: clipping 0.1% at each end drops one value at
        // each end, the outlier with it, so the step stays near 1.
        let mut col: Vec<f32> = (0..1000).map(|x| x as f32 * 0.255).collect();
        col.push(1e30);
        let (lo, step) = sq8_range(&col, 1, 0.001);
        assert_eq!(lo[0], 0.255);
        assert!((0.99..1.0).contains(&step[0]), "{}", step[0]);
        // Finite values spanning most of f32 give a finite step.
        let (lo, step) = sq8_range(&[-3e38, 3e38], 1, 0.001);
        assert!(lo[0].is_finite() && step[0].is_finite() && step[0] > 0.0);
    }
}

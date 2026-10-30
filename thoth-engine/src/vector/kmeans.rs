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
        let centroids = kmeans(&sample, dims, nlist, 20, &mut rng);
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
    /// its hardest. Measured (seeded): L2 0.736, cosine 0.700, inner product 0.628. For inner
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
}

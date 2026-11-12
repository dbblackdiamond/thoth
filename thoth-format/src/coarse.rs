//! The coarse quantizer: a Codebook's centroids, and how a vector finds its list among them.
//!
//! [`Coarse::nearest`] (a query's lists) compares every centroid. [`Coarse::assign`] (a
//! vector's list, at builds and in k-means) does too below [`GROUPED_LISTS`] lists; from there
//! it compares only the centroids of the [`GROUPS_VISITED`] groups whose means are nearest,
//! the groups being a short k-means of the centroids themselves, `sqrt(GROUPS_VISITED × nlist)`
//! of them. That is about `2 sqrt(32 nlist)` distances instead of `nlist`, and approximate: a
//! vector whose nearest centroid is in a group it does not visit takes the nearest it visits.
//! Groups derive from the centroids alone (deterministic, never stored) and are built on the
//! first `assign`, or by [`Coarse::group_on`] on several threads.
use crate::ivf::{dot, l2_squared};
use std::sync::OnceLock;

/// Lists from which [`Coarse::assign`] goes through groups (thoth-ng-7oh).
pub const GROUPED_LISTS: usize = 1024;
/// Groups whose centroids [`Coarse::assign`] compares. On the soak's vectors (16 latent dims)
/// 32 leaves 2.1% (1024 lists), 3.2% (2048), 3.8% (4096) and 4.9% (16384) of vectors in
/// another list than their nearest centroid's, and recall@10 within 0.005 of exact assignment
/// at every nprobe (thoth-ng-7oh). 8 left 18% at 1024 lists and lost up to 0.03.
pub const GROUPS_VISITED: usize = 32;
/// k-means rounds that group the centroids.
const GROUP_ROUNDS: usize = 4;

/// Centroids of `dims` floats, and the groups [`Coarse::assign`] routes through.
#[derive(Debug, Clone)]
pub struct Coarse {
    dims: usize,
    centroids: Vec<f32>,
    groups: OnceLock<Option<Box<Groups>>>,
}

/// Equal centroids are equal: the groups derive from them.
impl PartialEq for Coarse {
    fn eq(&self, o: &Self) -> bool {
        self.dims == o.dims && self.centroids == o.centroids
    }
}

#[derive(Debug, Clone)]
struct Groups {
    /// Each group's mean centroid.
    means: Coarse,
    /// Lists by group, ascending within one.
    members: Vec<u32>,
    /// Where each group's members end.
    ends: Vec<u32>,
}

impl Coarse {
    /// `centroids` holds rows of `dims` (`dims` > 0).
    pub fn new(centroids: Vec<f32>, dims: usize) -> Self {
        Self {
            dims,
            centroids,
            groups: OnceLock::new(),
        }
    }

    pub fn nlist(&self) -> usize {
        self.centroids.len() / self.dims
    }

    pub fn centroids(&self) -> &[f32] {
        &self.centroids
    }

    pub fn into_centroids(self) -> Vec<f32> {
        self.centroids
    }

    pub fn centroid(&self, list: u32) -> &[f32] {
        &self.centroids[list as usize * self.dims..][..self.dims]
    }

    /// Heap bytes, the groups counted as built.
    pub fn heap_bytes(&self) -> usize {
        Self::bytes(self.nlist(), self.dims)
            + 4 * (self.centroids.capacity() - self.centroids.len())
    }

    /// Heap bytes of `nlist` centroids of `dims` and their groups.
    pub fn bytes(nlist: usize, dims: usize) -> usize {
        let groups = if nlist >= GROUPED_LISTS {
            let k = group_count(nlist);
            4 * (k * dims + k + nlist)
        } else {
            0
        };
        4 * nlist * dims + groups
    }

    /// `v`'s distance to list `l`'s centroid: squared L2 if `l2`, else the negated inner
    /// product (`+ 0.0`, so a zero product ranks the same whatever its sign).
    fn distance(&self, v: &[f32], l: u32, l2: bool) -> f32 {
        self.distance_to(v, self.centroid(l), l2)
    }

    fn distance_to(&self, v: &[f32], c: &[f32], l2: bool) -> f32 {
        if l2 {
            l2_squared(v, c)
        } else {
            -dot(v, c) + 0.0
        }
    }

    /// The `n` lists nearest `v`, every centroid compared, nearest first, ties by list.
    pub fn nearest(&self, v: &[f32], n: usize, l2: bool) -> Vec<u32> {
        let by = (0..self.nlist() as u32).map(|l| (self.distance(v, l, l2), l));
        nearest_of(by.collect(), n)
    }

    /// The list of the centroid nearest `v`, the lowest on a tie; from [`GROUPED_LISTS`]
    /// lists, among the centroids of the [`GROUPS_VISITED`] groups whose means are nearest.
    pub fn assign(&self, v: &[f32], l2: bool) -> u32 {
        let mut best = NONE;
        let mut keep = |l: u32| keep_nearer(&mut best, self.distance(v, l, l2), l);
        match self.groups.get_or_init(|| self.group(1)) {
            None => (0..self.nlist() as u32).for_each(keep),
            Some(g) => {
                for i in g.means.nearest(v, GROUPS_VISITED, l2) {
                    let start = if i == 0 { 0 } else { g.ends[i as usize - 1] };
                    g.members[start as usize..g.ends[i as usize] as usize]
                        .iter()
                        .for_each(|&l| keep(l));
                }
            }
        }
        best.1
    }

    /// Appends to `out` what [`Self::assign`] gives each of the vectors `vs` (rows of `dims`),
    /// bit for bit, but [`TILE_VECTORS`] vectors at a time against blocks of
    /// [`TILE_LISTS`] centroids (all of them, or the members of each group some of them
    /// visit), so a centroid is read from memory once per tile rather than once per vector
    /// (thoth-ng-a9z). The nearest is the least (distance, list) of the centroids compared,
    /// whatever order they are compared in.
    pub fn assign_batch(&self, vs: &[f32], l2: bool, out: &mut Vec<u32>) {
        let groups = self.groups.get_or_init(|| self.group(1));
        let all: Vec<u32> = match groups {
            None => (0..self.nlist() as u32).collect(),
            Some(_) => Vec::new(),
        };
        for tile in vs.chunks(TILE_VECTORS * self.dims) {
            let tile: Vec<&[f32]> = tile.chunks_exact(self.dims).collect();
            let mut best = vec![NONE; tile.len()];
            match groups {
                None => self.keep_nearest(
                    &tile,
                    &(0..tile.len()).collect::<Vec<_>>(),
                    &all,
                    l2,
                    &mut best,
                ),
                Some(g) => {
                    // Each group's visitors in the tile, from the vectors' distances to every
                    // group mean, taken a block of means at a time.
                    let k = g.means.nlist();
                    let mut d = vec![0f32; tile.len() * k];
                    for (b, means) in g.means.centroids.chunks(TILE_LISTS * self.dims).enumerate() {
                        for (row, v) in d.chunks_exact_mut(k).zip(&tile) {
                            for (j, m) in means.chunks_exact(self.dims).enumerate() {
                                row[b * TILE_LISTS + j] = g.means.distance_to(v, m, l2);
                            }
                        }
                    }
                    let mut visitors = vec![Vec::new(); k];
                    for (i, row) in d.chunks_exact(k).enumerate() {
                        let by = row.iter().enumerate().map(|(j, &d)| (d, j as u32));
                        for j in nearest_of(by.collect(), GROUPS_VISITED) {
                            visitors[j as usize].push(i);
                        }
                    }
                    for (i, who) in visitors.iter().enumerate().filter(|(_, w)| !w.is_empty()) {
                        let start = if i == 0 { 0 } else { g.ends[i - 1] };
                        let members = &g.members[start as usize..g.ends[i] as usize];
                        self.keep_nearest(&tile, who, members, l2, &mut best);
                    }
                }
            }
            out.extend(best.iter().map(|b| b.1));
        }
    }

    /// Keeps in `best[i]` the nearer of it and each of `lists` for each vector `tile[i]` of
    /// `who`, [`TILE_LISTS`] lists at a time across them all.
    fn keep_nearest(
        &self,
        tile: &[&[f32]],
        who: &[usize],
        lists: &[u32],
        l2: bool,
        best: &mut [(f32, u32)],
    ) {
        for block in lists.chunks(TILE_LISTS) {
            for &i in who {
                for &l in block {
                    keep_nearer(&mut best[i], self.distance(tile[i], l, l2), l);
                }
            }
        }
    }

    /// Builds the groups the first [`Self::assign`] would, the same ones, on `threads` threads
    /// rather than the calling one (k-means makes a new `Coarse` every round, thoth-ng-yfw).
    pub fn group_on(&self, threads: usize) {
        self.groups.get_or_init(|| self.group(threads));
    }

    /// Groups the centroids by a short k-means seeded with evenly spaced ones (k-means leaves
    /// centroids in no particular order); `None` below [`GROUPED_LISTS`]. A list stays in the
    /// group the last round put it in, each group's mean that of its lists; empty groups are
    /// dropped. Each round assigns runs of lists on `threads` threads: the same groups whatever
    /// the threads, as each list's group depends on that list alone.
    fn group(&self, threads: usize) -> Option<Box<Groups>> {
        let (n, d) = (self.nlist(), self.dims);
        if n < GROUPED_LISTS {
            return None;
        }
        let k = group_count(n);
        let mut means: Vec<f32> = (0..k)
            .flat_map(|g| self.centroid((g * n / k) as u32))
            .copied()
            .collect();
        let mut of = vec![0u32; n];
        let chunk = n.div_ceil(threads.max(1));
        // Each round assigns lists to the means, then moves each mean to its lists' mean.
        for _ in 0..GROUP_ROUNDS {
            let m = Coarse::new(means, d);
            std::thread::scope(|s| {
                let runs = self.centroids.chunks(chunk * d).zip(of.chunks_mut(chunk));
                for (lists, of) in runs {
                    let m = &m;
                    s.spawn(move || {
                        let mut out = Vec::with_capacity(of.len());
                        m.assign_batch(lists, true, &mut out);
                        of.copy_from_slice(&out);
                    });
                }
            });
            means = m.into_centroids();
            let mut sums = vec![0f64; k * d];
            let mut counts = vec![0u32; k];
            for (l, &g) in of.iter().enumerate() {
                counts[g as usize] += 1;
                let sum = &mut sums[g as usize * d..][..d];
                for (s, x) in sum.iter_mut().zip(self.centroid(l as u32)) {
                    *s += f64::from(*x);
                }
            }
            for (g, &c) in counts.iter().enumerate().filter(|(_, c)| **c > 0) {
                for (m, s) in means[g * d..][..d].iter_mut().zip(&sums[g * d..][..d]) {
                    *m = (s / f64::from(c)) as f32;
                }
            }
        }
        let mut by: Vec<Vec<u32>> = vec![Vec::new(); k];
        for (l, &g) in of.iter().enumerate() {
            by[g as usize].push(l as u32);
        }
        let kept: Vec<usize> = (0..k).filter(|&g| !by[g].is_empty()).collect();
        let (mut members, mut ends) = (Vec::with_capacity(n), Vec::with_capacity(kept.len()));
        for &g in &kept {
            members.extend_from_slice(&by[g]);
            ends.push(members.len() as u32);
        }
        let means = kept.iter().flat_map(|&g| &means[g * d..][..d]).copied();
        Some(Box::new(Groups {
            means: Coarse::new(means.collect(), d),
            members,
            ends,
        }))
    }
}

/// Vectors [`Coarse::assign_batch`] compares with each block of centroids.
const TILE_VECTORS: usize = 64;
/// Centroids in a block: 64 KiB of 1024-dim ones.
const TILE_LISTS: usize = 16;

/// No list yet: any distance beats it.
const NONE: (f32, u32) = (f32::INFINITY, u32::MAX);

/// Makes `best` list `l` at distance `d` if that is nearer, or as near and a lower list.
#[inline(always)]
fn keep_nearer(best: &mut (f32, u32), d: f32, l: u32) {
    // NaN (an inner product of infinities) ranks last, but still names a list.
    let d = if d.is_nan() { f32::INFINITY } else { d };
    if d.total_cmp(&best.0).then(l.cmp(&best.1)).is_lt() {
        *best = (d, l);
    }
}

/// The `n` least of `by` (distance, list), nearest first, ties by list.
fn nearest_of(mut by: Vec<(f32, u32)>, n: usize) -> Vec<u32> {
    let cmp = |a: &(f32, u32), b: &(f32, u32)| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1));
    let n = n.clamp(1, by.len());
    if n < by.len() {
        by.select_nth_unstable_by(n - 1, cmp);
        by.truncate(n);
    }
    by.sort_unstable_by(cmp);
    by.into_iter().map(|(_, l)| l).collect()
}

/// Groups for `n` lists: visiting [`GROUPS_VISITED`] of `k` compares about
/// `k + GROUPS_VISITED × n / k` centroids, least at `k = sqrt(GROUPS_VISITED × n)`.
fn group_count(n: usize) -> usize {
    (((GROUPS_VISITED * n) as f64).sqrt().round() as usize).clamp(1, n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grouping_on_threads_gives_the_groups_of_one_thread() {
        // 1,100 lists over 7 threads: runs of 158, the last shorter.
        let (n, d) = (1100, 8);
        let mut x = 1u64;
        let centroids: Vec<f32> = (0..n * d)
            .map(|_| {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                (x >> 40) as f32 / 1e4
            })
            .collect();
        let c = Coarse::new(centroids, d);
        let (one, seven) = (c.group(1).unwrap(), c.group(7).unwrap());
        assert_eq!(one.means, seven.means);
        assert_eq!((one.members, one.ends), (seven.members, seven.ends));
    }
}

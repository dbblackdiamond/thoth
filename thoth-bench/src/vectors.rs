//! Vector files for the ANN comparison (ADR-0011, thoth-ng-mk3), in big-ann-benchmarks'
//! formats: `.fbin` is u32 rows, u32 dims, then rows × dims f32; `.ibin` is the same with u32
//! ids (ground truth: one row of `k` ids per query, nearest first). All little-endian.
//! `scripts/fetch-cohere-wiki.py` writes the real data; `examples/vector_truth.rs` its truth.
//!
//! Insert orders, as permutations of `0..n`: [`shuffled`] (random), and [`cluster_order`]
//! (drifting: one coarse cluster after another), for the real data and the soak's alike:
//! `cluster_order(n, f.dims(), 64, seed, |i| f.row(i))` for an [`Fbin`] `f`, and
//! `cluster_order(n, 1024, 64, seed, |i| data.vector(&mut splitmix(i as u64 ^ s)))` for the
//! soak's `Dataset`. The real files' own order groups an article's paragraphs, so their random
//! order is [`shuffled`], not file order.
use crate::dataset::splitmix;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::Path;
use thoth_engine::vector::kmeans::{kmeans, Rng, Rows};
use thoth_format::Coarse;

// The files are little-endian and are mapped as they are.
const _: () = assert!(cfg!(target_endian = "little"));

/// A read-only memory map of an `.fbin` file.
pub struct Fbin {
    map: *mut libc::c_void,
    len: usize,
    rows: usize,
    dims: usize,
}

// The map is read-only and lives as long as the value.
unsafe impl Send for Fbin {}
unsafe impl Sync for Fbin {}

impl Fbin {
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut f = File::open(path)?;
        let mut h = [0u8; 8];
        f.read_exact(&mut h)?;
        let rows = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize;
        let dims = u32::from_le_bytes(h[4..].try_into().unwrap()) as usize;
        let len = f.metadata()?.len() as usize;
        // Checked: a crafted header must not wrap around to the file's length.
        let want = rows.checked_mul(dims).and_then(|n| n.checked_mul(4));
        if dims == 0 || want.and_then(|n| n.checked_add(8)) != Some(len) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}: {rows} × {dims} f32 is not {len} bytes", path.display()),
            ));
        }
        use std::os::fd::AsRawFd;
        // SAFETY: a private read-only map of a file we opened; checked against MAP_FAILED.
        let map = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                f.as_raw_fd(),
                0,
            )
        };
        if map == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            map,
            len,
            rows,
            dims,
        })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn dims(&self) -> usize {
        self.dims
    }

    /// Every row, back to back.
    pub fn all(&self) -> &[f32] {
        // SAFETY: the map is page-aligned, so the f32s after the 8-byte header are aligned,
        // and `open` checked that the file holds exactly rows × dims of them.
        unsafe {
            std::slice::from_raw_parts(
                (self.map as *const u8).add(8) as *const f32,
                self.rows * self.dims,
            )
        }
    }

    pub fn row(&self, i: usize) -> &[f32] {
        &self.all()[i * self.dims..][..self.dims]
    }
}

impl Drop for Fbin {
    fn drop(&mut self) {
        // SAFETY: `map` and `len` are what mmap returned and took.
        unsafe { libc::munmap(self.map, self.len) };
    }
}

/// The ground truth of a set's first `n` rows, as `vector_truth` writes it: `gt-ip-k10-4M.ibin`
/// for whole millions, else the exact count, e.g. `gt-ip-k10-9966682.ibin` (thoth-ng-aywd.2).
/// No count has both names, so neither can be read for the other.
pub fn truth_file(n: u64) -> String {
    if n > 0 && n.is_multiple_of(1_000_000) {
        format!("gt-ip-k10-{}M.ibin", n / 1_000_000)
    } else {
        format!("gt-ip-k10-{n}.ibin")
    }
}

/// Writes `rows` as an `.ibin` file.
pub fn write_ibin(path: &Path, rows: &[Vec<u32>]) -> io::Result<()> {
    let dims = rows.first().map_or(0, Vec::len);
    assert!(rows.iter().all(|r| r.len() == dims), "ragged ids");
    let mut out = Vec::with_capacity(8 + rows.len() * dims * 4);
    out.extend((rows.len() as u32).to_le_bytes());
    out.extend((dims as u32).to_le_bytes());
    out.extend(rows.iter().flatten().flat_map(|i| i.to_le_bytes()));
    File::create(path)?.write_all(&out)
}

pub fn read_ibin(path: &Path) -> io::Result<Vec<Vec<u32>>> {
    let b = std::fs::read(path)?;
    let n = |i: usize| {
        b.get(i..i + 4)
            .map(|x| u32::from_le_bytes(x.try_into().unwrap()))
    };
    let (Some(rows), Some(dims)) = (n(0), n(4)) else {
        return Err(io::ErrorKind::UnexpectedEof.into());
    };
    let (rows, dims) = (rows as usize, dims as usize);
    if b.len() != 8 + rows * dims * 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{}: not {rows} × {dims} ids", path.display()),
        ));
    }
    Ok((0..rows)
        .map(|r| {
            (0..dims)
                .map(|d| n(8 + (r * dims + d) * 4).unwrap())
                .collect()
        })
        .collect())
}

/// `0..n` in a random order of `seed` (Fisher-Yates).
pub fn shuffled(n: usize, seed: u64) -> Vec<u32> {
    let mut v: Vec<u32> = (0..n as u32).collect();
    let mut x = seed;
    for i in (1..n).rev() {
        x = splitmix(x);
        v.swap(i, (x % (i as u64 + 1)) as usize);
    }
    v
}

/// A drifting insert order: `0..n` grouped by nearest of `k` k-means centroids (squared L2,
/// trained on 64 rows per centroid sampled by `seed`), clusters in id order, ids ascending
/// within one. On unit vectors (the Cohere set) L2 orders like the inner product.
pub fn cluster_order<V: AsRef<[f32]>>(
    n: usize,
    dims: usize,
    k: usize,
    seed: u64,
    vector: impl Fn(usize) -> V + Sync,
) -> Vec<u32> {
    let threads = std::thread::available_parallelism().map_or(8, |t| t.get());
    let mut sample = Rows::new(dims);
    let mut x = seed;
    for _ in 0..(64 * k).min(n) {
        x = splitmix(x);
        sample.push(vector((x % n as u64) as usize).as_ref());
    }
    let coarse = Coarse::new(kmeans(&sample, k, 10, &mut Rng::new(seed), threads), dims);
    let chunk = n.div_ceil(threads).max(1);
    let cluster: Vec<u32> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let (coarse, vector) = (&coarse, &vector);
                s.spawn(move || {
                    (t * chunk..((t + 1) * chunk).min(n))
                        .map(|i| coarse.nearest(vector(i).as_ref(), 1, true)[0])
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let mut order: Vec<u32> = (0..n as u32).collect();
    order.sort_by_key(|&i| cluster[i as usize]);
    order
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fbin_ibin_round_trip_and_orders_are_permutations() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<Vec<f32>> = (0..300)
            .map(|i| (0..4).map(|d| ((i / 100) * 10 + d) as f32).collect())
            .collect();
        let mut b = Vec::new();
        b.extend(300u32.to_le_bytes());
        b.extend(4u32.to_le_bytes());
        b.extend(rows.iter().flatten().flat_map(|x| x.to_le_bytes()));
        let p = dir.path().join("v.fbin");
        std::fs::write(&p, &b).unwrap();
        let f = Fbin::open(&p).unwrap();
        assert_eq!((f.rows(), f.dims()), (300, 4));
        assert_eq!(f.row(250), &rows[250][..]);
        std::fs::write(&p, &b[..b.len() - 4]).unwrap();
        assert!(Fbin::open(&p).is_err());
        // 2^31 × 2^31 × 4 wraps to 0 in 64 bits: a header claiming it is refused, not mapped.
        // Another file: `f` still maps `p`, and reading past a shrunk file's end is SIGBUS on Linux.
        let bad = dir.path().join("bad.fbin");
        std::fs::write(&bad, [0, 0, 0, 128, 0, 0, 0, 128]).unwrap();
        assert!(Fbin::open(&bad).is_err());
        std::fs::write(&bad, [1, 0, 0]).unwrap();
        assert!(Fbin::open(&bad).is_err(), "shorter than the header");

        let ids = vec![vec![3, 1, 2], vec![7, 8, 9]];
        let q = dir.path().join("t.ibin");
        write_ibin(&q, &ids).unwrap();
        assert_eq!(read_ibin(&q).unwrap(), ids);

        let mut s = shuffled(300, 1);
        assert_ne!(s, (0..300).collect::<Vec<_>>());
        s.sort_unstable();
        assert_eq!(s, (0..300).collect::<Vec<_>>());
        // Inner-product distances are negative: the largest products still come first.
        let ip = crate::soak::exact_nearest_by(
            thoth_format::Metric::InnerProduct,
            &[vec![1.0, 0.0, 0.0, 0.0]],
            300,
            2,
            |i| Some(f.row(i as usize).to_vec()),
        );
        assert_eq!(ip, vec![vec![200, 201]]);
        // Three well-separated groups of 100: each comes out contiguous.
        let o = cluster_order(300, 4, 3, 7, |i| rows[i].clone());
        for g in o.chunks(100) {
            assert!(g.iter().all(|&i| i / 100 == g[0] / 100), "{g:?}");
        }
    }
}

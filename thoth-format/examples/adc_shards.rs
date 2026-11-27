//! Whether a search of 4 Shards pays more per PQ code than one of 1 Shard because each Shard's
//! probe holds its own prepared query (ADC table) or because of its lists' shape
//! (thoth-ng-my6s). Synthetic: a PQ Codebook built in-process at 1,024 dims (160 subspaces, as
//! trained), no dataset, no Server.
//!
//! `cargo run --release -p thoth-format --example adc_shards [hot] [threads=N]`
//!
//! Prints per-call costs of `prepare` and `nearest_lists` (1,024 and 2,048 lists), then ns per
//! code scored for the 10M shapes: 1 Shard, 6 Segments of ~950 codes per list; 4 Shards, 37
//! Segments of ~155; the 4-Shard pairs scored with one shared table, with 4 separate tables
//! of the same values, and with the next list prefetched. Pairs are ordered as the pooled
//! probe orders them (each list rank, then Shard, then Segment), on 1 thread and on up to 12 (or `threads=N`),
//! each thread taking every pair (stride 1) or every 12th (stride 12, as dealt to 12
//! threads). Codes live in ~1 GB per shape (beyond any cache) unless `hot` (a few MB).
use std::hint::black_box;
use std::time::Instant;
use thoth_format::{block_len, Codebook, FileHeader, Lut, Metric, Pq, Term, PQ_BLOCK};

const DIMS: usize = 1024;
const M: usize = 160;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn f(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0
    }
}

fn codebook(nlist: usize, rng: &mut Rng) -> Codebook {
    let header = FileHeader {
        tenant_id: 1,
        collection_id: 2,
        origin_shard_id: 0,
        pack_id: 0,
        first_seq: 0,
        block_codec: 0,
    };
    let centroids = (0..nlist * DIMS).map(|_| rng.f()).collect();
    let pq = Pq::new(DIMS, M, (0..DIMS * 16).map(|_| rng.f()).collect()).expect("a PQ");
    Codebook::new_pq(header, 1, 1, DIMS as u32, centroids, pq)
        .expect("a Codebook")
        .with_metric(Metric::InnerProduct)
}

/// One Segment's lists, contiguous: each list's 4-byte keys, then its blocks.
struct Seg {
    bytes: Vec<u8>,
    /// Each list's blocks' offset and codes.
    lists: Vec<(usize, usize)>,
}

/// `nseg` Segments of `nlist` lists of `mean / 2 ..= 3 mean / 2` codes.
fn segments(nseg: usize, nlist: usize, mean: usize, rng: &mut Rng) -> Vec<Seg> {
    (0..nseg)
        .map(|_| {
            let (mut bytes, mut lists) = (Vec::new(), Vec::with_capacity(nlist));
            for _ in 0..nlist {
                let n = mean / 2 + (rng.next() as usize % (mean + 1));
                bytes.extend(std::iter::repeat_n(7u8, 4 * n));
                let at = bytes.len();
                let len = n.div_ceil(PQ_BLOCK) * block_len(M);
                bytes.extend((0..len).map(|_| rng.next() as u8));
                lists.push((at, n));
            }
            Seg { bytes, lists }
        })
        .collect()
}

#[inline(always)]
fn prefetch(p: *const u8) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a prefetch only hints.
    unsafe {
        std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T1 }>(p.cast())
    };
    #[cfg(target_arch = "aarch64")]
    // SAFETY: a prefetch only hints.
    unsafe {
        std::arch::asm!("prfm pldl2keep, [{0}]", in(reg) p, options(nostack, readonly, preserves_flags))
    };
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = p;
}

struct Run<'a> {
    segs: &'a [Seg],
    /// Each Segment's Shard.
    shard_of: &'a [usize],
    /// Shard `s` scores with table `s % len`.
    luts: &'a [Lut],
    nprobe: usize,
    threads: usize,
    queries: usize,
    stride: usize,
    /// Bytes of the next list to prefetch, from its start.
    prefetch: usize,
}

/// ns per code: every query probes the same `nprobe` random lists of every Segment.
fn run(r: &Run<'_>) -> f64 {
    let nlist = r.segs[0].lists.len();
    let shards = r.shard_of.iter().max().expect("a Segment") + 1;
    let done: Vec<(u128, u64)> = std::thread::scope(|s| {
        let threads: Vec<_> = (0..r.threads)
            .map(|t| {
                s.spawn(move || {
                    let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ ((t as u64 + 1) * 7919));
                    let (mut out, mut ns, mut codes) = (Vec::new(), 0u128, 0u64);
                    for _ in 0..r.queries {
                        let order: Vec<usize> =
                            (0..r.nprobe).map(|_| rng.next() as usize % nlist).collect();
                        let mut pairs = Vec::new();
                        for &l in &order {
                            for sh in 0..shards {
                                (r.shard_of.iter().enumerate())
                                    .filter(|(_, &s)| s == sh)
                                    .for_each(|(i, _)| pairs.push((sh, i, l)));
                            }
                        }
                        let off = rng.next() as usize % r.stride;
                        let mine: Vec<_> =
                            pairs.iter().skip(off).step_by(r.stride).copied().collect();
                        let span = |i: usize, l: usize| {
                            let (at, n) = r.segs[i].lists[l];
                            (
                                &r.segs[i].bytes[at..at + n.div_ceil(PQ_BLOCK) * block_len(M)],
                                n,
                            )
                        };
                        let start = Instant::now();
                        for (x, &(sh, i, l)) in mine.iter().enumerate() {
                            if let Some(&(_, j, m)) = mine.get(x + 1).filter(|_| r.prefetch > 0) {
                                let next = span(j, m).0;
                                (next[..next.len().min(r.prefetch)].chunks(64))
                                    .for_each(|c| prefetch(c.as_ptr()));
                            }
                            let (blocks, n) = span(i, l);
                            out.clear();
                            r.luts[sh % r.luts.len()].scan(blocks, n, &mut out);
                            black_box(&out);
                            codes += n as u64;
                        }
                        ns += start.elapsed().as_nanos();
                    }
                    (ns, codes)
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|h| h.join().expect("a run"))
            .collect()
    });
    let ns: u128 = done.iter().map(|d| d.0).sum();
    ns as f64 / done.iter().map(|d| d.1).sum::<u64>() as f64
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let hot = args.iter().any(|a| a == "hot");
    let most = (args.iter())
        .find_map(|a| a.strip_prefix("threads=")?.parse().ok())
        .unwrap_or(12);
    let mut rng = Rng(42);
    let qs: Vec<Vec<f32>> = (0..64)
        .map(|_| (0..DIMS).map(|_| rng.f()).collect())
        .collect();
    for nlist in [1024usize, 2048] {
        let cb = codebook(nlist, &mut rng);
        let n = 400;
        let t = Instant::now();
        (0..n).for_each(|i| drop(black_box(cb.prepare(&qs[i % 64]))));
        let prepare = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        let t = Instant::now();
        (0..n).for_each(|i| drop(black_box(cb.nearest_lists(&qs[i % 64], 128))));
        let nearest = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        println!("{nlist} lists x {DIMS} dims: prepare {prepare:.1} us/call, nearest_lists {nearest:.0} us/call");
    }
    // What `Codebook::prepare` builds for PQ: a byte per centroid per subspace.
    let pq = Pq::new(DIMS, M, (0..DIMS * 16).map(|_| rng.f()).collect()).expect("a PQ");
    let lut = || Lut::new(&pq.table(&qs[0], Term::Dot));
    println!(
        "table: {M} subspaces x 16 centroids x 1 byte = {} bytes; 4 of them {} bytes",
        M * 16,
        4 * M * 16
    );
    let (shared, separate) = (vec![lut()], (0..4).map(|_| lut()).collect::<Vec<_>>());

    let (nlist, nprobe) = if hot { (8, 8) } else { (2048, 128) };
    let one = segments(6, nlist, 950, &mut rng);
    let four = segments(37, nlist, 155, &mut rng);
    let shard_four: Vec<usize> = (0..37).map(|i| i * 4 / 37).collect();
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    for threads in [1, cores.min(most)] {
        for stride in [1, 12] {
            let queries = if threads == 1 { 60 } else { 20 };
            let at = |segs, shard_of, luts, prefetch| {
                run(&Run {
                    segs,
                    shard_of,
                    luts,
                    nprobe,
                    threads,
                    queries,
                    stride,
                    prefetch,
                })
            };
            let a = at(&one, &[0; 6], &shared, 0);
            let b = [0, 1].map(|_| at(&four, &shard_four, &shared, 0));
            let c = [0, 1].map(|_| at(&four, &shard_four, &separate, 0));
            let p = [usize::MAX, 4096, 1024].map(|n| at(&four, &shard_four, &shared, n));
            println!(
                "{} threads {threads:>2} stride {stride:>2}: ns/code 1 Shard {a:.2} | 4 Shards: shared table {:.2} {:.2}, 4 tables {:.2} {:.2}, prefetching the next list (whole, 4 KiB, 1 KiB) {:.2} {:.2} {:.2}",
                if hot { "hot " } else { "dram" },
                b[0], b[1], c[0], c[1], p[0], p[1], p[2],
            );
        }
    }
}

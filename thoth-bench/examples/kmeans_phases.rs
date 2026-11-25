//! thoth-ng-opu part 2: where a Codebook training's time goes, per nlist, on the soak's
//! vectors (1024 dims from 16 latent) and the trainer's sample (`training_sample_vectors`
//! rows): the coarse k-means as a whole, then one of its rounds split into grouping the
//! centroids (`Coarse::group_on` the k-means threads, once per round), assigning every
//! row as `kmeans`' assignment step does (decode, `assign`, distance), and the rest of the
//! round (the update, by difference); what `assign_batch` would cost instead; then PQ training
//! (the engine's `PQ_SUBQUANTIZERS` subspaces).
//!
//! `cargo run --release -p thoth-bench --example kmeans_phases -- <nlist,..> [threads] [rows]`
//! (threads default 7, the trainer's on 12 cores: indexing cores + 1; rows default 32768)
use std::time::Instant;
use thoth_bench::ann::par;
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_engine::vector::kmeans::{kmeans, pq, Rng, Rows};
use thoth_engine::vector::PQ_SUBQUANTIZERS;
use thoth_format::{l2_squared, Coarse};

const DIMS: usize = 1024;
const ITERATIONS: u32 = 10;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let nlists: Vec<usize> = a[1].split(',').map(|s| s.parse().unwrap()).collect();
    let threads: usize = a.get(2).map_or(7, |s| s.parse().unwrap());
    let n: usize = a.get(3).map_or(32768, |s| s.parse().unwrap());
    let data = Dataset::new(42, 16, 1.0, DIMS, 16);
    let mut sample = Rows::new(DIMS);
    for i in 0..n {
        sample.push(&data.vector(&mut splitmix(i as u64 ^ 0x5EED)));
    }
    let secs = |t: Instant| t.elapsed().as_secs_f64();
    println!(
        "nlist,threads,rows,kmeans_s,round_s,group_s,assign_s,update_s,assign_share,\
         batch_assign_s,batch_speedup,pq_s,coarse_share_of_training,centroids_fnv"
    );
    for nlist in nlists {
        let t = Instant::now();
        let centroids = kmeans(&sample, nlist, ITERATIONS, &mut Rng::new(7), threads);
        let total = secs(t);
        // FNV-1a of the centroids' bits: equal across builds and threads if training is.
        let fnv = centroids.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, x| {
            (h ^ u64::from(x.to_bits())).wrapping_mul(0x100_0000_01b3)
        });
        // One round's phases on the trained centroids, threads over contiguous runs of rows.
        let coarse = Coarse::new(centroids, DIMS);
        let t = Instant::now();
        coarse.group_on(threads);
        let group = secs(t);
        let chunk = n.div_ceil(threads);
        let t = Instant::now();
        par(threads, |k| {
            let mut row = vec![0f32; DIMS];
            for i in k * chunk..((k + 1) * chunk).min(n) {
                sample.row(i, &mut row);
                let l = coarse.assign(&row, true);
                std::hint::black_box(l2_squared(&row, coarse.centroid(l)));
            }
        });
        let assign = secs(t);
        // Batched: decode a tile of rows, then assign_batch it, as a batched round would.
        let t = Instant::now();
        par(threads, |k| {
            let (mut rows, mut out) = (Vec::new(), Vec::new());
            for tile in (k * chunk..((k + 1) * chunk).min(n))
                .collect::<Vec<_>>()
                .chunks(64)
            {
                rows.resize(tile.len() * DIMS, 0.0);
                for (j, &i) in tile.iter().enumerate() {
                    sample.row(i, &mut rows[j * DIMS..][..DIMS]);
                }
                out.clear();
                coarse.assign_batch(&rows, true, &mut out);
                for (j, &l) in out.iter().enumerate() {
                    std::hint::black_box(l2_squared(&rows[j * DIMS..][..DIMS], coarse.centroid(l)));
                }
            }
        });
        let batch = secs(t);
        let t = Instant::now();
        std::hint::black_box(pq(
            &sample,
            PQ_SUBQUANTIZERS,
            ITERATIONS,
            &mut Rng::new(8),
            threads,
        ));
        let pq_s = secs(t);
        // Assumes every round ran (no early stop: rows still move at round 10 at these sizes).
        let round = total / ITERATIONS as f64;
        let update = round - group - assign;
        println!(
            "{nlist},{threads},{n},{total:.2},{round:.3},{group:.3},{assign:.3},{update:.3},\
             {:.2},{batch:.3},{:.2},{pq_s:.2},{:.2},{fnv:016x}",
            assign / round,
            assign / batch,
            total / (total + pq_s),
        );
    }
}

//! IVF/SQ8 vector search over a Shard: Codebook training and installation, per-Segment lists
//! built, merged and rebuilt on a version change, nprobe probing with visibility pushdown and
//! raw-vector rerank, measured against brute force; budgets, corruption and power cuts.
mod common;
use ciborium::Value;
use common::derived::*;
use common::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::config::Pool;
use thoth_engine::derived::{
    metric_names, BuildInput, Deriver, IndexBuildError, IndexBuildPool, IndexOutput, Reservation,
    SegmentBuild, SegmentIndexBuild, SegmentIndexBuilder, Step,
};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::log::{LogError, Shard};
use thoth_engine::manifest::{CodebookInfo, ManifestDelta, ManifestError, SegmentIndex};
use thoth_engine::telemetry::{Telemetry, CACHE_HITS, CACHE_MISSES, CORES_IN_USE, POOL_BYTES};
use thoth_engine::vector::{
    VectorDefinition, VectorError, VectorIndex, CODEBOOK_LOADS, PQ_SUBQUANTIZERS, QUERY_SKIPPED,
    SKIPPED,
};
use thoth_format::{
    encode_payload, l2_squared, Codebook, DocKey, EntryShape, FileHeader, FileKind, InlineVector,
    IvfDirectory, IvfListsWriter, Metric, PayloadEncoding, Put, RecordBody,
};

const VEC: u16 = DENSE;
const DIMS: usize = 1024;
const DEF: u64 = 77;

fn vdef(definition_id: u64, field_id: u16) -> VectorDefinition {
    VectorDefinition {
        definition_id,
        field_id,
        dims: DIMS as u32,
        metric: Metric::L2,
    }
}

/// Seals every 512 KiB (about 120 documents of one 1024-dim vector), merges at `fan_in`.
fn vector_config(fan_in: u32, nlist: u32, nprobe: u32) -> EngineConfig {
    let mut c = derived_config(fan_in);
    // About 2 KiB per doc (f16 vectors).
    c.log.seal_size_bytes = 256 * 1024;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.vector.ivf_list_count = nlist;
    c.vector.max_ivf_lists = nlist;
    c.vector.nprobe = nprobe;
    c.vector.training_sample_vectors = 4096;
    c.vector.kmeans_iterations = 10;
    c.validate().unwrap();
    c
}

/// SplitMix64, for reproducible datasets.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in [-1, 1).
    fn unit(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1u64 << 23) as f32 - 1.0
    }

    /// Roughly normal, standard deviation `sigma` (sum of four uniforms).
    fn noise(&mut self, sigma: f32) -> f32 {
        (0..4).map(|_| self.unit()).sum::<f32>() * sigma * (3.0f32 / 4.0).sqrt()
    }
}

/// `n` vectors around `clusters` random centers in [-1, 1]^DIMS, noise `sigma` per dimension.
fn clustered(rng: &mut Rng, n: usize, clusters: usize, sigma: f32) -> Vec<Vec<f32>> {
    let centers: Vec<Vec<f32>> = (0..clusters)
        .map(|_| (0..DIMS).map(|_| rng.unit()).collect())
        .collect();
    (0..n)
        .map(|i| {
            let c = &centers[i % clusters];
            c.iter().map(|x| x + rng.noise(sigma)).collect()
        })
        .collect()
}

fn doc(pk: &str, vector: &[f32]) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.as_bytes().to_vec(),
        vectors: vec![InlineVector::f32(VEC, vector.to_vec())],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[(0, Value::Text(pk.into()))]),
    })
}

/// Puts `docs` (pk, vector) in Batches of 25 (about 100 KiB), then seals the remainder.
fn ingest(h: &Harness, shard: &Shard, docs: &[(String, Vec<f32>)]) {
    ingest_in(h, shard, docs, 25)
}

fn ingest_in(h: &Harness, shard: &Shard, docs: &[(String, Vec<f32>)], batch: usize) {
    for (i, batch) in docs.chunks(batch).enumerate() {
        let n = shard.committed_seq();
        let mutations = batch.iter().map(|(pk, v)| doc(pk, v)).collect();
        append(shard, &format!("op-{n}-{i}"), mutations).unwrap();
    }
    seal_now(h, shard);
    // Merges drop what the visibility generation excludes.
    common::search::settle(shard);
}

fn deriver(h: &Harness, shard: &Shard, index: &VectorIndex) -> Deriver {
    let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(index.clone());
    Deriver::new(
        shard,
        IndexBuildPool::new(&h.config),
        vec![builder],
        h.config.clone(),
    )
    .unwrap()
}

fn until_idle(d: &mut Deriver) -> Vec<Step> {
    let mut steps = Vec::new();
    loop {
        match d.step().unwrap() {
            Step::Idle => return steps,
            Step::BackedOff => panic!("unexpected backoff"),
            s => steps.push(s),
        }
    }
}

/// Trains the next Codebook from the Shard's Projections and installs it.
fn train_and_install(h: &Harness, shard: &Shard, index: &VectorIndex) -> u64 {
    let cb = index.train(shard, &IndexBuildPool::new(&h.config)).unwrap();
    let version = cb.version();
    index.install(shard, cb).unwrap();
    version
}

/// Current revisions and their vectors as stored (rounded to f16), by DocKey.
fn live(shard: &Shard, docs: &BTreeMap<String, Vec<f32>>) -> Vec<(DocKey, Vec<f32>)> {
    docs.iter()
        .map(|(pk, v)| {
            (
                shard.get(pk.as_bytes()).unwrap().unwrap().doc_key,
                rounded(v),
            )
        })
        .collect()
}

fn brute_force(live: &[(DocKey, Vec<f32>)], q: &[f32], k: usize) -> Vec<(DocKey, f32)> {
    let mut all: Vec<(DocKey, f32)> = live
        .iter()
        .map(|(key, v)| (*key, l2_squared(q, v)))
        .collect();
    all.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    all.truncate(k);
    all
}

fn search(
    shard: &Shard,
    index: &VectorIndex,
    q: &[f32],
    k: usize,
) -> thoth_engine::vector::VectorHits {
    index.search(&shard.search_view_latest(), q, k).unwrap()
}

/// Every Segment's entry for the definition is one lists file of Codebook `version`.
fn assert_lists_of(shard: &Shard, version: u64) -> Vec<String> {
    let pin = shard.pin();
    let mut files = Vec::new();
    for s in &pin.manifest().segments {
        let i = s.indexes.iter().find(|i| i.definition_id == DEF).unwrap();
        assert_eq!(i.files.len(), 1, "Segment {}", s.segment_id);
        assert!(
            i.files[0].ends_with(&format!("-ivf-v{version:06}.lists")),
            "Segment {}: {:?}",
            s.segment_id,
            i.files
        );
        files.push(i.files[0].clone());
    }
    files
}

/// Recall@10 against brute force at nprobe 1, 2 and 4 of `nlist`, over queries that are not
/// in the data, each searched through its own view.
fn recall_by_nprobe(
    h: &Harness,
    shard: &Shard,
    live: &[(DocKey, Vec<f32>)],
    queries: &[Vec<f32>],
) -> Vec<f64> {
    [1, 2, 4]
        .iter()
        .map(|&nprobe| {
            let mut c = h.config.clone();
            c.vector.nprobe = nprobe;
            let index = VectorIndex::open(shard, vdef(DEF, VEC), &c).unwrap();
            let found: usize = queries
                .iter()
                .map(|q| {
                    let truth = brute_force(live, q, 10);
                    let r = search(shard, &index, q, 10);
                    assert_eq!(r.exact_segments, 0);
                    // Reranked distances are exact.
                    for (key, dist) in &r.hits {
                        let v = &live.iter().find(|(k, _)| k == key).unwrap().1;
                        assert_eq!(*dist, l2_squared(q, v));
                    }
                    r.hits.iter().filter(|h| truth.contains(h)).count()
                })
                .sum();
            found as f64 / (10 * queries.len()) as f64
        })
        .collect()
}

/// Ingests `vectors`, checks exact search equals brute force before any Codebook, then trains,
/// rebuilds and returns recall@10 at nprobe 1, 2, 4.
fn measure(h: &Harness, vectors: &[Vec<f32>], queries: &[Vec<f32>]) -> Vec<f64> {
    let shard = h.open_real();
    let docs: Vec<(String, Vec<f32>)> = vectors
        .iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:05}"), v.clone()))
        .collect();
    ingest_in(h, &shard, &docs, 200);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(h, &shard, &index);
    until_idle(&mut d);
    let model: BTreeMap<String, Vec<f32>> = docs.into_iter().collect();
    let live = live(&shard, &model);
    let segments = shard.pin().manifest().segments.len() as u32;
    assert!(segments >= 2, "{segments} Segments");
    for q in &queries[..3] {
        let r = search(&shard, &index, q, 10);
        assert_eq!(r.exact_segments, segments);
        assert_eq!(r.hits, brute_force(&live, q, 10));
    }
    assert_eq!(train_and_install(h, &shard, &index), 1);
    let steps = until_idle(&mut d);
    assert_eq!(
        steps.len(),
        segments as usize,
        "every Segment's lists are rebuilt"
    );
    assert_lists_of(&shard, 1);
    recall_by_nprobe(h, &shard, &live, queries)
}

/// `v` as the engine holds it: rounded to f16, widened back.
fn rounded(v: &[f32]) -> Vec<f32> {
    let mut row = Vec::new();
    InlineVector::f32(VEC, v.to_vec()).widen_row_into(0, &mut row);
    row
}

/// 4,000 vectors around 64 centers with noise 1.8 per dimension, so clusters overlap; queries
/// are fresh draws around the centers, not data points. Within a cluster neighbours differ by
/// isotropic 1024-dim noise, which PQ codes cannot rank (at the default rerank factor recall
/// was 0.91, 0.92, 0.91, flat in nprobe), so this test reranks 4,000 candidates, every vector
/// the probed lists of every Segment hold, and measures the lists: 0.9025, 0.9325, 0.9625 at
/// nprobe 1, 2, 4 (seeded, so exact) with SQ8 codes at rerank 4. PQ's own recall is the next
/// test's. 500 candidates (rerank 50), about what 4 of 32 lists hold in one Segment, are not
/// all of them over several Segments, so PQ ranked the rest: 0.79, 0.9, 0.9575 with 8-bit
/// codes, 0.79, 0.9025, 0.9475 with 4-bit ones (thoth-ng-o1qu.4); every one: 0.79, 0.9025, 0.96.
#[test]
fn recall_at_10_on_clustered_data_grows_with_nprobe_and_reaches_0_95_at_4_of_32() {
    let mut c = vector_config(4, 32, 4);
    c.vector.rerank_factor = 400;
    let h = harness_with(c);
    let mut rng = Rng(42);
    let centers: Vec<Vec<f32>> = (0..64)
        .map(|_| (0..DIMS).map(|_| rng.unit()).collect())
        .collect();
    let sigma = 1.8;
    let around = |rng: &mut Rng, c: &Vec<f32>| -> Vec<f32> {
        c.iter().map(|x| x + rng.noise(sigma)).collect()
    };
    let vectors: Vec<Vec<f32>> = (0..4000)
        .map(|i| around(&mut rng, &centers[i % 64]))
        .collect();
    let queries: Vec<Vec<f32>> = (0..40)
        .map(|i| around(&mut rng, &centers[i * 7 % 64]))
        .collect();
    let r = measure(&h, &vectors, &queries);
    println!("clustered recall@10 at nprobe 1, 2, 4 of 32: {r:?}");
    assert!(r[0] < r[1] && r[1] < r[2], "{r:?}");
    assert!(r[2] >= 0.95, "{r:?}");
}

/// 4,000 vectors of low intrinsic dimension, as embeddings and the soak's are: a standard
/// normal point of 16 dims mapped into 1024 by a fixed random map, plus noise 0.1 per
/// dimension; queries fresh. With PQ candidates at the default rerank factor, recall@10 is
/// within 0.02 of reranking every vector the probed lists hold (which only the lists limit).
/// Measured (seeded): 0.27, 0.425, 0.635 at nprobe 1, 2, 4 of 32, both ways.
#[test]
fn pq_candidates_on_low_rank_data_recall_nearly_what_reranking_every_probed_vector_does() {
    let mut rng = Rng(44);
    let basis: Vec<f32> = (0..DIMS * 16).map(|_| rng.noise(0.25)).collect();
    let mut draw = |n: usize| -> Vec<Vec<f32>> {
        (0..n)
            .map(|_| {
                let z: Vec<f32> = (0..16).map(|_| rng.noise(1.0)).collect();
                (basis.as_chunks::<16>().0.iter())
                    .map(|a| a.iter().zip(&z).map(|(a, z)| a * z).sum::<f32>() + rng.noise(0.1))
                    .collect()
            })
            .collect()
    };
    let (vectors, queries) = (draw(4000), draw(40));
    let pq = measure(&harness_with(vector_config(4, 32, 4)), &vectors, &queries);
    let mut c = vector_config(4, 32, 4);
    c.vector.rerank_factor = 50;
    let all = measure(&harness_with(c), &vectors, &queries);
    println!("low-rank recall@10 at nprobe 1, 2, 4 of 32: PQ {pq:?}, every vector {all:?}");
    assert!(pq[0] < pq[1] && pq[1] < pq[2], "{pq:?}");
    for (p, a) in pq.iter().zip(&all) {
        assert!(p + 0.02 >= *a, "PQ {pq:?} against {all:?}");
    }
}

/// 2,000 uniform vectors in [-1, 1]^1024 and uniform queries: no cluster to find, so probing
/// a few of 32 lists misses most neighbours. Measured (seeded): 0.0775, 0.15, 0.265 at nprobe
/// 1, 2, 4.
#[test]
fn recall_at_10_on_unclustered_data_grows_with_nprobe() {
    let h = harness_with(vector_config(4, 32, 4));
    let mut rng = Rng(43);
    let mut uniform = |n: usize| -> Vec<Vec<f32>> {
        (0..n)
            .map(|_| (0..DIMS).map(|_| rng.unit()).collect())
            .collect()
    };
    let (vectors, queries) = (uniform(2000), uniform(40));
    let r = measure(&h, &vectors, &queries);
    println!("unclustered recall@10 at nprobe 1, 2, 4 of 32: {r:?}");
    assert!(r[0] < r[1] && r[1] < r[2], "{r:?}");
    assert!(r[2] >= 0.2, "{r:?}");
}

/// A small Shard with `packs` sealed Packs of 1024-dim vectors over 8 clusters.
fn small_shard(h: &Harness, n: usize) -> (Shard, BTreeMap<String, Vec<f32>>) {
    let shard = h.open_real();
    let mut rng = Rng(7);
    let docs: Vec<(String, Vec<f32>)> = clustered(&mut rng, n, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    ingest(h, &shard, &docs);
    (shard, docs.into_iter().collect())
}

#[test]
fn a_codebook_version_change_rebuilds_every_segments_lists_and_gc_drops_the_old_ones() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    assert_eq!(train_and_install(&h, &shard, &index), 1);
    until_idle(&mut d);
    let v1 = assert_lists_of(&shard, 1);
    let live = live(&shard, &model);
    let q = &model["doc-0003"];
    let before = search(&shard, &index, q, 5);

    // A reader pinned on v1 keeps its lists and Codebook through the change.
    let old = shard.search_view_latest();
    assert_eq!(train_and_install(&h, &shard, &index), 2);
    // Until each Segment's lists are rebuilt, they are probed with v1, never compared exactly,
    // and the manifest keeps v1 listed (and its file) for them.
    let versions = |shard: &Shard| -> Vec<u64> {
        let pin = shard.pin();
        pin.manifest().codebooks.iter().map(|c| c.version).collect()
    };
    let mut steps = 0;
    loop {
        let r = search(&shard, &index, q, 5);
        assert_eq!(r.exact_segments, 0, "after {steps} rebuilds");
        assert_eq!(r.hits, brute_force(&live, q, 5), "after {steps} rebuilds");
        match d.step().unwrap() {
            Step::Idle => break,
            Step::Refreshed { .. } => steps += 1,
            s => panic!("{s:?}"),
        }
        if steps < v1.len() {
            assert_eq!(versions(&shard), [1, 2], "after {steps} rebuilds");
        }
    }
    assert_eq!(steps, v1.len());
    assert_eq!(versions(&shard), [2], "v1 leaves once no lists need it");
    let v2 = assert_lists_of(&shard, 2);
    assert!(
        v1.iter().all(|f| !v2.contains(f)),
        "a rebuild writes new files"
    );
    let m = shard.pin().manifest().clone();
    assert_eq!(
        m.codebooks,
        vec![CodebookInfo {
            definition_id: DEF,
            field_id: VEC,
            version: 2,
            crc32c: index.codebook().unwrap().unwrap().crc(),
            lost: false,
        }]
    );
    assert_eq!(index.search(&old, q, 5).unwrap(), before);
    // nprobe = nlist and a deep rerank: exact, whatever the Codebook.
    assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live, q, 5));
    assert_eq!(before.hits, brute_force(&live, q, 5));

    // Once nothing pins v1, GC removes its lists and Codebook.
    drop(old);
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    for f in v1.iter().chain([&CodebookInfo {
        definition_id: DEF,
        field_id: VEC,
        version: 1,
        crc32c: 0,
        lost: false,
    }
    .path()])
    {
        assert!(!h.root.join(f).exists(), "{f} survived GC");
    }
    for f in v2.iter().chain([&m.codebooks[0].path()]) {
        assert!(h.root.join(f).exists(), "{f} was collected");
    }
    // A reopened index loads v2 and finds nothing stale.
    let reopened = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    assert_eq!(reopened.codebook().unwrap().unwrap().version(), 2);
    assert!(until_idle(&mut deriver(&h, &shard, &reopened)).is_empty());
}

/// ADR-0011's C: a Segment's whole lists file is kept in `memory.ann_resident_bytes` once a
/// search has missed it and its background load is done, admitted into free room only; later
/// probes of it read no list from disk and answer as the per-list reads do; files the manifest
/// no longer names leave with the GC that removes them, and a pool too small for any file is
/// never used.
#[test]
fn resident_lists_are_admitted_into_free_room_served_from_memory_and_released_by_gc() {
    let pool = |t: &Telemetry| t.snapshot().pool_bytes(Pool::AnnResident).unwrap_or(0);
    let count = |t: &Telemetry, name: &str| {
        t.snapshot()
            .counter(name, &[("pool", "ann_resident")])
            .unwrap_or(0)
    };
    let h = harness_with(vector_config(8, 8, 8));
    let telemetry = Telemetry::new();
    let (shard, model) = telemetry.in_scope(|| small_shard(&h, 400));
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let v1 = assert_lists_of(&shard, 1);
    let live1 = live(&shard, &model);
    let q = &model["doc-0003"];
    let bytes_of = |files: &[String]| -> u64 {
        files
            .iter()
            .map(|f| std::fs::metadata(h.root.join(f)).unwrap().len())
            .sum()
    };
    assert_eq!(pool(&telemetry), 0, "nothing is loaded before a search");
    // Searches answer from the files until one misses none; every Segment's file is then
    // charged at least its bytes.
    let all_hit = || {
        let misses = count(&telemetry, CACHE_MISSES);
        assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live1, q, 5));
        count(&telemetry, CACHE_MISSES) == misses
    };
    until_loaded(all_hit);
    let resident = pool(&telemetry);
    assert!(resident >= bytes_of(&v1) && resident <= h.config.memory.ann_resident_bytes);
    // Served from memory now: the same answer, every file a hit, no further load.
    let (hits, misses) = (
        count(&telemetry, CACHE_HITS),
        count(&telemetry, CACHE_MISSES),
    );
    assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live1, q, 5));
    assert_eq!(count(&telemetry, CACHE_MISSES), misses);
    assert_eq!(count(&telemetry, CACHE_HITS), hits + v1.len() as u64);
    assert_eq!(pool(&telemetry), resident);
    // A retrain rebuilds every Segment's lists under new names; GC removes the old files and
    // frees their room, and the new files are loaded once searches miss them.
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    assert_eq!(pool(&telemetry), 0, "v1's lists leave with their files");
    until_loaded(all_hit);
    assert!(pool(&telemetry) >= bytes_of(&assert_lists_of(&shard, 2)));
    drop((index, d));
    drop(shard);
    assert_eq!(pool(&telemetry), 0, "a closed Shard releases its lists");

    // A pool no file fits is never used, and searches answer alike from the files.
    let mut tight = h.config.clone();
    tight.memory.ann_resident_bytes = 1024;
    let h = harness_with(tight);
    let telemetry = Telemetry::new();
    let (shard, model) = telemetry.in_scope(|| small_shard(&h, 400));
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let live = live(&shard, &model);
    for _ in 0..2 {
        assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live, q, 5));
    }
    assert_eq!(pool(&telemetry), 0);
    assert_eq!(count(&telemetry, CACHE_HITS), 0);
}

/// Runs `step` until it returns true, as resident lists load in the background: at most 10 s.
fn until_loaded(mut step: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !step() {
        assert!(
            std::time::Instant::now() < deadline,
            "resident lists never loaded"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// thoth-ng-ybri: a search that misses a lists file reads its lists from the file and leaves
/// the whole file's load to a background thread, one at a time per Engine; it never waits for
/// the load (on the search path, every search missing a new Segment's file waited for one to
/// read it whole: ~100 ms for a 118 MB file on the 10M soak). The load in flight is charged
/// to the pool for its file (thoth-ng-o1qu.8: a 1.14 GB load went uncharged for ~2 s).
#[test]
fn searches_answer_from_the_files_while_their_whole_loads_run_in_the_background() {
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
    use std::time::{Duration, Instant};
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let files = assert_lists_of(&shard, 1);
    assert!(files.len() > 1, "{files:?}");
    let live = live(&shard, &model);
    drop((index, d, shard));
    // Each read of a lists file on a loading thread is held while `held`, at most 10 s, so a
    // search that waited for the load would take that long.
    let (held, holding, held_len) = (
        Arc::new(AtomicBool::new(true)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let hook: OpenHook = {
        let (held, holding, held_len) = (held.clone(), holding.clone(), held_len.clone());
        Arc::new(move |p: &std::path::Path| {
            if p.extension()? != "lists" {
                return None;
            }
            let len = std::fs::metadata(p).ok()?.len();
            let (held, holding, held_len) = (held.clone(), holding.clone(), held_len.clone());
            Some(Arc::new(move || {
                if std::thread::current().name() != Some("resident-lists") {
                    return;
                }
                held_len.store(len, SeqCst);
                holding.fetch_add(1, SeqCst);
                let deadline = Instant::now() + Duration::from_secs(10);
                while held.load(SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }) as Hook)
        })
    };
    let telemetry = Telemetry::new();
    let pool = || {
        telemetry
            .snapshot()
            .pool_bytes(Pool::AnnResident)
            .unwrap_or(0)
    };
    let shard = telemetry.in_scope(|| h.open(Arc::new(HookedOpens(hook))));
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let qs: Vec<&Vec<f32>> = (0..8)
        .map(|i| &model[&format!("doc-{:04}", 7 * i)])
        .collect();
    let started = Instant::now();
    for q in &qs {
        assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live, q, 5));
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "a search waited for a load"
    );
    until_loaded(|| holding.load(SeqCst) > 0);
    assert_eq!(holding.load(SeqCst), 1, "one load at a time");
    let len = held_len.load(SeqCst);
    assert!(
        pool() >= len,
        "the held load's {len}-byte file is charged: pool {}",
        pool()
    );
    // Released, the loads run one after another as searches miss the files, until every file
    // is served from memory.
    held.store(false, SeqCst);
    let misses = || {
        (telemetry.snapshot())
            .counter(CACHE_MISSES, &[("pool", "ann_resident")])
            .unwrap_or(0)
    };
    until_loaded(|| {
        let before = misses();
        assert_eq!(
            search(&shard, &index, qs[0], 5).hits,
            brute_force(&live, qs[0], 5)
        );
        misses() == before
    });
    let bytes: u64 = files
        .iter()
        .map(|f| std::fs::metadata(h.root.join(f)).unwrap().len())
        .sum();
    assert!(pool() >= bytes);
    assert!(holding.load(SeqCst) >= files.len(), "each file loaded");
}

/// thoth-ng-o1qu.7: a merge loads its Segment's lists resident before the publish when they
/// fit the pool beside its inputs' (charged, P6), so the first search after the publish misses
/// no file; when they do not, the publish goes ahead and searches load them as before once the
/// GC has freed the inputs' room.
#[test]
fn a_merged_segments_lists_are_resident_at_its_publish_when_they_fit_beside_its_inputs() {
    let pool = |t: &Telemetry| t.snapshot().pool_bytes(Pool::AnnResident).unwrap_or(0);
    let misses = |t: &Telemetry| {
        (t.snapshot())
            .counter(CACHE_MISSES, &[("pool", "ann_resident")])
            .unwrap_or(0)
    };
    for tight in [false, true] {
        // Segments with lists and no merge yet, every file resident: `all` bytes charged.
        let mut h = harness_with(vector_config(64, 8, 8));
        let (shard, model) = small_shard(&h, 400);
        let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        let mut d = deriver(&h, &shard, &index);
        until_idle(&mut d);
        train_and_install(&h, &shard, &index);
        until_idle(&mut d);
        let segments = assert_lists_of(&shard, 1).len() as u32;
        assert!(segments >= 2, "{segments} Segments");
        let live = live(&shard, &model);
        let q = &model["doc-0003"];
        drop((d, index, shard));
        // One merge of them all; tight, the pool holds the inputs' lists but not the output's
        // beside them.
        h.config.segments.merge_fan_in = segments;
        let telemetry = Telemetry::new();
        let shard = telemetry.in_scope(|| h.open_real());
        let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        let all_hit = |shard: &Shard, index: &VectorIndex| {
            let before = misses(&telemetry);
            assert_eq!(search(shard, index, q, 5).hits, brute_force(&live, q, 5));
            misses(&telemetry) == before
        };
        until_loaded(|| all_hit(&shard, &index));
        let inputs = pool(&telemetry);
        drop((index, shard));
        if tight {
            h.config.memory.ann_resident_bytes = inputs + inputs / 8;
        }
        let shard = telemetry.in_scope(|| h.open_real());
        let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        until_loaded(|| all_hit(&shard, &index));
        let steps = until_idle(&mut deriver(&h, &shard, &index));
        assert!(
            matches!(&steps[..], [Step::Merged { inputs, .. }] if *inputs == segments as usize),
            "{steps:?}"
        );
        let merged = assert_lists_of(&shard, 1);
        assert_eq!(merged.len(), 1);
        assert!(pool(&telemetry) <= h.config.memory.ann_resident_bytes);
        let before = misses(&telemetry);
        assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live, q, 5));
        if !tight {
            assert_eq!(
                misses(&telemetry),
                before,
                "the first search missed {merged:?}"
            );
            let len = std::fs::metadata(h.root.join(&merged[0])).unwrap().len();
            assert!(
                pool(&telemetry) >= inputs + len,
                "charged beside the inputs'"
            );
            continue;
        }
        assert_eq!(misses(&telemetry), before + 1, "no room beside the inputs'");
        shard.gc().unwrap();
        until_loaded(|| all_hit(&shard, &index));
        assert!(pool(&telemetry) <= h.config.memory.ann_resident_bytes);
    }
}

/// A search holds its candidate heaps and the lists it reads from disk from
/// `memory.query_bytes` while it probes them and returns the pool to where it was; a pool with
/// no room for them charges nothing and the search answers alike (P6, V4).
#[test]
fn a_search_holds_its_heaps_and_probed_lists_from_the_query_pool_while_it_reads() {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    let k = 5;
    let mut answers = Vec::new();
    for budget in [64 << 20, 64] {
        let mut c = vector_config(8, 8, 8);
        // No lists file resident: each probed list is read from disk while the search holds.
        c.memory.ann_resident_bytes = 1024;
        c.memory.query_bytes = budget;
        let h = harness_with(c);
        let telemetry = Arc::new(Telemetry::new());
        let pool = {
            let t = telemetry.clone();
            move || t.snapshot().pool_bytes(Pool::Query).unwrap_or(0)
        };
        let peak = Arc::new(AtomicU64::new(0));
        let hook = {
            let (pool, peak) = (pool.clone(), peak.clone());
            move || {
                peak.fetch_max(pool(), Relaxed);
            }
        };
        let fs = Arc::new(HookedReads(".lists", Arc::new(hook)));
        let shard = telemetry.in_scope(|| h.open(fs));
        let mut rng = Rng(7);
        let docs: Vec<(String, Vec<f32>)> = clustered(&mut rng, 400, 8, 0.4)
            .into_iter()
            .enumerate()
            .map(|(i, v)| (format!("doc-{i:04}"), v))
            .collect();
        ingest(&h, &shard, &docs);
        let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        let mut d = deriver(&h, &shard, &index);
        until_idle(&mut d);
        train_and_install(&h, &shard, &index);
        until_idle(&mut d);
        let q = &docs[3].1;
        search(&shard, &index, q, k);
        let before = pool();
        peak.store(0, Relaxed);
        answers.push(search(&shard, &index, q, k).hits);
        assert_eq!(pool(), before, "released once the search returns");
        let peak = peak.load(Relaxed);
        // nprobe is nlist: every list is probed, the largest read whole beside the heap.
        let list = assert_lists_of(&shard, 1)
            .iter()
            .flat_map(|f| {
                let dir = IvfDirectory::decode_file(&std::fs::read(h.root.join(f)).unwrap());
                let dir = dir.unwrap();
                (0..8).map(move |l| dir.list_span(l).1 as u64)
            })
            .max()
            .unwrap();
        let heap = (k * h.config.vector.rerank_factor as usize * size_of::<(f32, DocKey)>()) as u64;
        match budget > 64 {
            true => assert!(
                peak >= before + heap + list,
                "{peak} held over {before}, {heap} + {list}"
            ),
            false => assert_eq!(peak, before, "nothing charged past the pool"),
        }
    }
    assert_eq!(answers[0], answers[1]);
}

/// ADR-0011's C: a query's probed lists are dealt to the caller and the Engine's rerank
/// readers; whatever their number, the answer is the one thread's (the heaps keep the smallest
/// by distance, then DocKey), and equals brute force where every list is probed.
#[test]
fn probes_over_the_readers_answer_as_one_thread_does() {
    let mut c = vector_config(8, 8, 2);
    c.cpu.rerank_readers = 1;
    let mut h = harness_with(c);
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let queries: Vec<&Vec<f32>> = model.values().step_by(17).collect();
    let few = |shard: &Shard, index: &VectorIndex| -> Vec<Vec<(DocKey, f32)>> {
        queries
            .iter()
            .map(|q| search(shard, index, q, 7).hits)
            .collect()
    };
    let live = live(&shard, &model);
    let two_shares = few(&shard, &index);
    drop((index, d));
    drop(shard);
    // Reopened with eight readers: more shares deal the same lists differently.
    h.config.cpu.rerank_readers = 8;
    let shard = h.open_real();
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    assert_eq!(few(&shard, &index), two_shares);
    // Every list probed, a deep rerank: brute force on any number of shares.
    let mut all = h.config.clone();
    all.vector.nprobe = 8;
    all.vector.rerank_factor = 50;
    let wide = VectorIndex::open(&shard, vdef(DEF, VEC), &all).unwrap();
    for q in &queries {
        assert_eq!(search(&shard, &wide, q, 7).hits, brute_force(&live, q, 7));
    }
}

/// The shares of a probe offer into one heap and skip what its bound already beats
/// (thoth-ng-kgbo): with distances tied in fours (each vector four times), dead revisions and
/// every document listed twice (in lists dealt to different shares), the shares of eight
/// readers under concurrent searches answer as one reader's do, every time.
#[test]
fn shares_bounded_by_one_heap_answer_as_two_do_under_ties_deaths_and_multi_entries() {
    let mut c = vector_config(64, 8, 3);
    c.cpu.rerank_readers = 1;
    // A heap of k over hundreds of candidates: the bound drops most, and a tie it settles
    // wrongly changes the answer.
    c.vector.rerank_factor = 1;
    let mut h = harness_with(c);
    let shard = h.open_real();
    // Copies 150 apart, so in other Segments, whose lists go to other shares.
    let vectors = clustered(&mut Rng(11), 150, 8, 0.4);
    let docs: Vec<(String, Vec<f32>)> = (0..4)
        .flat_map(|_| vectors.iter().cloned())
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    ingest(&h, &shard, &docs);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    // Two of each four copies dead, after the lists were built.
    let kill = docs.iter().step_by(4).map(|(pk, _)| delete(pk)).collect();
    append(&shard, "kill", kill).unwrap();
    for s in &shard.pin().manifest().segments {
        as_multi_entries(&h.root.join(&s.indexes[0].files[0]));
    }
    drop((index, d, shard));
    let queries: Vec<Vec<f32>> = docs.iter().step_by(13).map(|(_, v)| v.clone()).collect();
    let answers = |shard: &Shard, index: &VectorIndex| -> Vec<Vec<(DocKey, f32)>> {
        queries
            .iter()
            .map(|q| search(shard, index, q, 5).hits)
            .collect()
    };
    let shard = h.open_real();
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let two_shares = answers(&shard, &index);
    assert!(two_shares.iter().all(|a| a.len() == 5));
    let tied = |a: &Vec<(DocKey, f32)>| a.windows(2).any(|w| w[0].1 == w[1].1);
    assert!(two_shares.iter().all(tied), "ties broken by DocKey");
    drop((index, shard));
    h.config.cpu.rerank_readers = 8;
    let shard = h.open_real();
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for _ in 0..10 {
                    assert_eq!(answers(&shard, &index), two_shares);
                }
            });
        }
    });
}

#[test]
fn an_exact_scan_over_the_readers_answers_as_brute_force() {
    // One Segment without lists of more entries than a thread's chunk (thoth-ng-swv).
    let mut c = vector_config(64, 8, 8);
    c.log.seal_size_bytes = 64 << 20;
    c.cpu.rerank_readers = 4;
    let h = harness_with(c);
    let (shard, model) = small_shard(&h, 9_000);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    assert_eq!(shard.pin().manifest().segments.len(), 1);
    let live = live(&shard, &model);
    // Ordinals follow put_seq, so the DocKey order: the filter keeps the even ones.
    let even: Vec<(DocKey, Vec<f32>)> = live.iter().step_by(2).cloned().collect();
    let filter = [(0..9_000u32).step_by(2).collect::<roaring::RoaringBitmap>()];
    let view = shard.search_view_latest();
    for q in model.values().step_by(997) {
        let r = search(&shard, &index, q, 10);
        assert_eq!(r.exact_segments, 1);
        assert_eq!(r.hits, brute_force(&live, q, 10));
        let f = index.search_filtered(&view, q, 10, &filter, 1).unwrap();
        assert!(
            !f.filter_exact,
            "4,500 matches are over exact_filter_max_docs"
        );
        assert_eq!(f.hits, brute_force(&even, q, 10));
    }
}

/// Each chunk of an exact scan starts from the best live hits merged so far, so a candidate
/// they already beat is never checked for liveness (thoth-ng-o63).
#[test]
fn an_exact_scan_checks_no_candidate_the_live_hits_so_far_beat() {
    let mut c = vector_config(64, 8, 8);
    c.log.seal_size_bytes = 64 << 20;
    c.cpu.rerank_readers = 4;
    let h = harness_with(c);
    let (shard, model) = small_shard(&h, 4_500);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    // A second Segment of two chunks, far from every query, then deleted: every one is dead.
    let far: Vec<(String, Vec<f32>)> = (0..4_500)
        .map(|i| (format!("far-{i:04}"), vec![50.0; DIMS]))
        .collect();
    ingest(&h, &shard, &far);
    until_idle(&mut d);
    assert_eq!(shard.pin().manifest().segments.len(), 2);
    for (i, batch) in far.chunks(100).enumerate() {
        let deletes = batch.iter().map(|(pk, _)| delete(pk)).collect();
        append(&shard, &format!("kill-{i}"), deletes).unwrap();
    }
    let live = live(&shard, &model);
    for q in model.values().step_by(997) {
        let r = search(&shard, &index, q, 10);
        assert_eq!(r.exact_segments, 2);
        assert_eq!(r.hits, brute_force(&live, q, 10));
        // From empty heaps, all 4,500 dead ones were checked.
        assert_eq!(r.excluded, 0);
    }
}

/// An exact scan reads each Put in place, only the searched field's vector widened
/// (thoth-ng-e6m): over Puts with large payloads and several vector fields it answers as brute
/// force, and a damaged payload byte of a scanned Put still fails the search as a bad CRC.
#[test]
fn an_exact_scan_of_large_multi_field_puts_answers_as_brute_force_and_checks_them() {
    let mut c = vector_config(64, 8, 8);
    c.log.seal_size_bytes = 64 << 20;
    c.cpu.rerank_readers = 2;
    let h = harness_with(c);
    let shard = h.open_real();
    let docs: BTreeMap<String, Vec<f32>> = clustered(&mut Rng(5), 5_000, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    let all: Vec<_> = docs.iter().collect();
    for (i, batch) in all.chunks(100).enumerate() {
        let mutations = batch
            .iter()
            .map(|(pk, v)| {
                RecordBody::Put(Put {
                    pk: pk.as_bytes().to_vec(),
                    // The searched field between a shorter one and one of several rows.
                    vectors: vec![
                        InlineVector::f32(VEC + 1, v[..16].to_vec()),
                        InlineVector::f32(VEC, v.to_vec()),
                        InlineVector::f32_rows(VEC + 2, 4, 8, v[..32].to_vec()),
                    ],
                    payload_encoding: PayloadEncoding::Cbor,
                    // About 4 KiB.
                    payload: encode_payload(&[(1, Value::Text(format!("{pk}:").repeat(400)))]),
                })
            })
            .collect();
        append(&shard, &format!("op-{i}"), mutations).unwrap();
    }
    seal_now(&h, &shard);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    let live = live(&shard, &docs);
    for q in docs.values().step_by(997) {
        let r = search(&shard, &index, q, 10);
        assert_eq!(r.exact_segments, 1);
        assert_eq!(r.hits, brute_force(&live, q, 10));
    }

    // Reopened, so no block is cached; one payload byte of one Put flipped.
    drop((index, shard));
    let shard = h.open_real();
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let marker = b"doc-2500:doc-2500:";
    let damaged = shard.packs().iter().any(|p| {
        let pack = h.segments().join(format!("doc-{:06}.pack", p.pack_id));
        let mut bytes = std::fs::read(&pack).unwrap();
        let Some(at) = bytes.windows(marker.len()).position(|w| w == marker) else {
            return false;
        };
        bytes[at + 2] ^= 0x01;
        std::fs::write(&pack, &bytes).unwrap();
        true
    });
    assert!(damaged);
    match index.search(&shard.search_view_latest(), &docs["doc-0001"], 10) {
        Err(VectorError::Log(LogError::Corrupt {
            error: thoth_format::FormatError::BadCrc { .. },
            ..
        })) => {}
        other => panic!("{other:?}"),
    }
}

/// ADR-0011's C: a Codebook is trained with the list count the Shard's size schedules, a
/// retrain is due once the Shard has quadrupled past it, and the next training doubles the
/// lists, up to the cap; search matches brute force through the change.
#[test]
fn training_follows_the_list_count_schedule_and_a_retrain_is_due_once_the_shard_quadruples() {
    let mut c = vector_config(8, 2, 2);
    c.vector.max_ivf_lists = 8;
    c.vector.training_sample_vectors = 64;
    let h = harness_with(c);
    // 10 entries: sqrt is 3, so the floor of 2 lists.
    let (shard, mut model) = small_shard(&h, 10);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    assert!(
        !index.retrain_due().unwrap(),
        "nothing installed: the first training is the caller's"
    );
    let cb = index
        .train(&shard, &IndexBuildPool::new(&h.config))
        .unwrap();
    assert_eq!(cb.nlist(), 2);
    index.install(&shard, cb).unwrap();
    until_idle(&mut d);
    assert!(!index.retrain_due().unwrap());
    // 50 entries: sqrt is 7, so 4 lists; 70: 8, the cap.
    let mut rng = Rng(11);
    for (n, want) in [(50, 4), (70, 8), (200, 8)] {
        let more: Vec<(String, Vec<f32>)> = clustered(&mut rng, n - model.len(), 8, 0.4)
            .into_iter()
            .enumerate()
            .map(|(i, v)| (format!("more-{n}-{i:04}"), v))
            .collect();
        ingest(&h, &shard, &more);
        model.extend(more);
        until_idle(&mut d);
        let entries: u64 = shard
            .pin()
            .manifest()
            .rowsets
            .iter()
            .map(|r| r.doc_keys)
            .sum();
        assert_eq!(entries, n as u64);
        let installed = index.codebook().unwrap().unwrap().nlist();
        assert_eq!(
            index.retrain_due().unwrap(),
            installed < want,
            "{n} entries"
        );
        if installed < want {
            let cb = index
                .train(&shard, &IndexBuildPool::new(&h.config))
                .unwrap();
            assert_eq!(cb.nlist(), want, "{n} entries");
            index.install(&shard, cb).unwrap();
            assert!(!index.retrain_due().unwrap());
            let live = live(&shard, &model);
            let q = &model["doc-0003"];
            // Probed with the older Codebook until rebuilt, then the new one: exact either way
            // at nprobe = nlist and this rerank depth.
            let mut all = h.config.clone();
            all.vector.nprobe = want;
            all.vector.rerank_factor = 50;
            let wide = VectorIndex::open(&shard, vdef(DEF, VEC), &all).unwrap();
            assert_eq!(search(&shard, &wide, q, 5).hits, brute_force(&live, q, 5));
            until_idle(&mut d);
            assert_eq!(search(&shard, &wide, q, 5).hits, brute_force(&live, q, 5));
        }
    }
    assert_eq!(index.codebook().unwrap().unwrap().nlist(), 8);
}

/// thoth-ng-r46: an SQ8 Codebook (the layout before PQ) keeps building and serving SQ8 lists
/// while it is installed; a retrain installs a PQ Codebook, and the Segments' SQ8 lists are
/// probed with the SQ8 Codebook until each is rebuilt with PQ codes.
#[test]
fn sq8_lists_keep_serving_until_a_pq_retrain_rebuilds_them() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    // An SQ8 Codebook v1 over the trained centroids; the clustered values lie in -3..3.
    let trained = index
        .train(&shard, &IndexBuildPool::new(&h.config))
        .unwrap();
    let centroids: Vec<f32> = (0..trained.nlist())
        .flat_map(|l| trained.centroid(l).to_vec())
        .collect();
    let sq8 = Codebook::new(
        *trained.header(),
        VEC,
        1,
        DIMS as u32,
        centroids,
        vec![-3.0; DIMS],
        vec![6.0 / 255.0; DIMS],
    )
    .unwrap();
    index.install(&shard, sq8).unwrap();
    until_idle(&mut d);
    let v1 = assert_lists_of(&shard, 1);
    let footer = |rel: &str| {
        let bytes = std::fs::read(h.root.join(rel)).unwrap();
        IvfDirectory::decode_file(&bytes).unwrap().footer
    };
    assert_eq!(footer(&v1[0]).subquantizers, 0, "SQ8 codes of dims bytes");
    let live = live(&shard, &model);
    let q = &model["doc-0003"];
    assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live, q, 5));
    assert_eq!(train_and_install(&h, &shard, &index), 2);
    let mut steps = 0;
    loop {
        let r = search(&shard, &index, q, 5);
        assert_eq!(r.exact_segments, 0, "after {steps} rebuilds");
        assert_eq!(r.hits, brute_force(&live, q, 5), "after {steps} rebuilds");
        match d.step().unwrap() {
            Step::Idle => break,
            Step::Refreshed { .. } => steps += 1,
            s => panic!("{s:?}"),
        }
    }
    assert_eq!(steps, v1.len());
    let v2 = assert_lists_of(&shard, 2);
    assert_eq!(
        footer(&v2[0]).subquantizers as usize,
        PQ_SUBQUANTIZERS,
        "PQ codes"
    );
}

/// thoth-ng-8jg: a Shard reopened part-way through a rebuild still probes the Segments not yet
/// rebuilt with the older Codebook, GC keeps its file meanwhile, and once the last of them is
/// rebuilt it leaves the manifest, its file goes, and a reopen does not bring it back.
#[test]
fn an_older_codebook_serves_its_lists_across_a_reopen_until_rebuilt_then_leaves() {
    let h = harness_with(vector_config(8, 8, 2));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let v1 = assert_lists_of(&shard, 1);
    assert!(v1.len() >= 3, "{} Segments", v1.len());
    train_and_install(&h, &shard, &index);
    assert!(matches!(d.step().unwrap(), Step::Refreshed { .. }));
    drop((d, index));
    drop(shard);

    let shard = h.open_real();
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    let versions = |shard: &Shard| -> Vec<u64> {
        let pin = shard.pin();
        pin.manifest().codebooks.iter().map(|c| c.version).collect()
    };
    assert_eq!(versions(&shard), [1, 2], "nothing to repair");
    for _ in 0..2 {
        shard.publish(ManifestDelta::default()).unwrap();
    }
    shard.gc().unwrap();
    let v1_path = h.root.join(shard.pin().manifest().codebooks[0].path());
    assert!(
        v1_path.exists(),
        "GC keeps a Codebook that lists still need"
    );
    // nprobe 2 of 8: answers come from lists of both versions, and match the exact ones of
    // a search probing every list.
    let live = live(&shard, &model);
    let mut all = h.config.clone();
    all.vector.nprobe = 8;
    let every = VectorIndex::open(&shard, vdef(DEF, VEC), &all).unwrap();
    for q in ["doc-0003", "doc-0150", "doc-0377"].map(|k| &model[k]) {
        let r = search(&shard, &index, q, 5);
        assert_eq!(r.exact_segments, 0);
        assert_eq!(r.probed_lists, 2);
        let e = search(&shard, &every, q, 5);
        assert_eq!(e.exact_segments, 0);
        assert_eq!(e.hits, brute_force(&live, q, 5));
    }
    until_idle(&mut d);
    assert_eq!(versions(&shard), [2]);
    drop((d, index, every));
    for _ in 0..2 {
        shard.publish(ManifestDelta::default()).unwrap();
    }
    shard.gc().unwrap();
    assert!(!v1_path.exists(), "an unused Codebook is collected");
    drop(shard);

    let shard = h.open_real();
    assert_eq!(versions(&shard), [2]);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    assert!(until_idle(&mut deriver(&h, &shard, &index)).is_empty());
    let q = &model["doc-0003"];
    let r = search(&shard, &index, q, 5);
    assert_eq!(r.exact_segments, 0);
}

#[test]
fn merged_segments_keep_lists_of_the_current_codebook_over_live_revisions_only() {
    let h = harness_with(vector_config(2, 8, 8));
    let (shard, mut model) = small_shard(&h, 240);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    // Upsert a third of the documents with new vectors and delete a few: four more Packs.
    let mut rng = Rng(9);
    let fresh: Vec<(String, Vec<f32>)> = clustered(&mut rng, 80, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{:04}", i * 3), v))
        .collect();
    ingest(&h, &shard, &fresh);
    for (pk, v) in &fresh {
        model.insert(pk.clone(), v.clone());
    }
    append(
        &shard,
        "deletes",
        (0..5)
            .map(|i| delete(&format!("doc-{:04}", i * 7 + 1)))
            .collect(),
    )
    .unwrap();
    for i in 0..5 {
        model.remove(&format!("doc-{:04}", i * 7 + 1));
    }
    ingest(&h, &shard, &[("pad".into(), vec![0.0; DIMS])]);
    model.insert("pad".into(), vec![0.0; DIMS]);
    let steps = until_idle(&mut d);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, Step::Merged { dropped, .. } if *dropped > 0)),
        "{steps:?}"
    );
    let pin = shard.pin();
    assert!(pin.manifest().segments.iter().any(|s| s.tier > 0));
    assert_lists_of(&shard, 1);
    // A merged Segment's lists hold exactly its Rowset's live entries.
    let files = shard.derived_files();
    for s in pin.manifest().segments.iter().filter(|s| s.tier > 0) {
        let info = pin
            .manifest()
            .rowsets
            .iter()
            .find(|r| r.rowset_id == s.rowset_id)
            .unwrap();
        let rel = &s.indexes[0].files[0];
        let bytes = std::fs::read(h.root.join(rel)).unwrap();
        let dir = IvfDirectory::decode_file(&bytes).unwrap();
        assert_eq!(u64::from(dir.footer.entry_count), info.doc_keys);
        assert_eq!(dir.footer.rowset_id, s.rowset_id);
        let rowset = files.rowset(info).unwrap();
        for key in rowset.doc_keys().unwrap() {
            assert!(
                live(&shard, &model).iter().any(|(k, _)| *k == key),
                "{key:?} is dead"
            );
        }
    }
    let live = live(&shard, &model);
    for pk in ["doc-0000", "doc-0010", "doc-0100", "pad"] {
        let q = &model[pk];
        assert_eq!(
            search(&shard, &index, q, 8).hits,
            brute_force(&live, q, 8),
            "{pk}"
        );
    }
}

/// A rebuild-merge held a worker share for minutes and halved ingest (thoth-ng-ea8): a merge of
/// lists of one older Codebook concatenates them at it, and a refresh rebuilds the output later.
#[test]
fn a_merge_over_lists_of_one_older_codebook_keeps_them_until_a_refresh() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let v1 = assert_lists_of(&shard, 1);
    assert!(v1.len() >= 2, "{} Segments", v1.len());
    assert_eq!(train_and_install(&h, &shard, &index), 2);
    let live = live(&shard, &model);
    let queries = ["doc-0003", "doc-0150", "doc-0377"].map(|k| &model[k]);
    let before = queries.map(|q| search(&shard, &index, q, 5).hits);

    // At fan-in 2 the first step merges, before a refresh is due.
    let mut c = h.config.clone();
    c.segments.merge_fan_in = 2;
    let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(index.clone());
    let mut d = Deriver::new(&shard, IndexBuildPool::new(&c), vec![builder], c).unwrap();
    assert!(matches!(d.step().unwrap(), Step::Merged { inputs: 2, .. }));
    let merged = assert_lists_of(&shard, 1);
    assert_eq!(merged.len(), v1.len() - 1);
    assert!(shard.pin().manifest().segments[0].tier > 0);
    for (q, hits) in queries.iter().zip(&before) {
        let r = search(&shard, &index, q, 5);
        assert_eq!(r.exact_segments, 0);
        assert_eq!(&r.hits, hits);
    }

    until_idle(&mut d);
    assert_lists_of(&shard, 2);
    for q in queries {
        assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live, q, 5));
    }
}

#[test]
fn candidates_that_are_not_the_current_revision_are_dropped_before_they_take_a_slot() {
    let h = harness_with(vector_config(8, 8, 2));
    let (shard, mut model) = small_shard(&h, 200);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let q = model["doc-0000"].clone();
    let nearest = brute_force(&live(&shard, &model), &q, 6);
    // Kill the six nearest: three deleted, three upserted far away (indexed later, not yet).
    let pk_of = |key: &DocKey| {
        model
            .keys()
            .find(|pk| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key == *key)
            .unwrap()
            .clone()
    };
    let killed: Vec<String> = nearest.iter().map(|(k, _)| pk_of(k)).collect();
    let mut batch = Vec::new();
    for (i, pk) in killed.iter().enumerate() {
        if i % 2 == 0 {
            batch.push(delete(pk));
            model.remove(pk);
        } else {
            batch.push(doc(pk, &vec![50.0; DIMS]));
            model.insert(pk.clone(), vec![50.0; DIMS]);
        }
    }
    append(&shard, "kill", batch).unwrap();
    let r = search(&shard, &index, &q, 6);
    assert_eq!(r.hits.len(), 6);
    assert!(r.excluded >= 6, "{} excluded", r.excluded);
    let killed_keys: Vec<DocKey> = nearest.iter().map(|(k, _)| *k).collect();
    assert!(r.hits.iter().all(|(k, _)| !killed_keys.contains(k)));
    // The upserts are past the indexed Seqs: not searchable yet, and reported so.
    assert!(r.indexed_through < shard.committed_seq());
    let indexed: BTreeMap<String, Vec<f32>> = model
        .iter()
        .filter(|(pk, _)| !killed.contains(pk))
        .map(|(pk, v)| (pk.clone(), v.clone()))
        .collect();
    let truth = brute_force(&live(&shard, &indexed), &q, 6);
    let found = r.hits.iter().filter(|h| truth.contains(h)).count();
    assert!(
        found >= 5,
        "{found} of 6 live nearest found: {:?} vs {truth:?}",
        r.hits
    );
}

/// Compaction drops only dead revisions, so a candidate whose Put no Pack holds any more is
/// dead, not an error. Until compaction lands, a manifest that no longer lists the first Pack
/// is the same shape: its put_seqs resolve to no Pack's Seq range.
#[test]
fn a_candidate_whose_put_no_pack_holds_is_dead_and_damage_is_still_an_error() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let packs = shard.packs();
    assert!(packs.len() >= 3, "{} Packs", packs.len());
    let first = packs[0].clone();
    let live = live(&shard, &model);
    let in_first = live
        .iter()
        .find(|(k, _)| k.put_seq <= first.last_seq)
        .unwrap();
    let q = in_first.1.clone();
    assert_eq!(search(&shard, &index, &q, 5).hits[0].0, in_first.0);

    shard
        .publish(ManifestDelta {
            remove_packs: vec![first.pack_id],
            ..Default::default()
        })
        .unwrap();
    let held: Vec<(DocKey, Vec<f32>)> = live
        .iter()
        .filter(|(k, _)| k.put_seq > first.last_seq)
        .cloned()
        .collect();
    // Through the lists, and through the exact scan of an index without a Codebook.
    let exact = VectorIndex::open(&shard, vdef(DEF + 1, VEC), &h.config).unwrap();
    for ix in [&index, &exact] {
        let r = search(&shard, ix, &q, 5);
        assert_eq!(r.hits, brute_force(&held, &q, 5));
        assert!(r.excluded > 0);
    }

    // Damage is still an error: on a Shard reopened after training (which reads every Put),
    // so no block is cached yet, every Pack damaged every 2 KiB, so whichever candidate is
    // checked meets a bad block.
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 120);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    drop((d, index, shard));
    let shard = h.open_real();
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    for p in shard.packs() {
        let pack = h.segments().join(format!("doc-{:06}.pack", p.pack_id));
        let mut bytes = std::fs::read(&pack).unwrap();
        for at in (FileHeader::LEN + 100..bytes.len() - 64).step_by(2048) {
            bytes[at] ^= 0x40;
        }
        std::fs::write(&pack, &bytes).unwrap();
    }
    match index.search(&shard.search_view_latest(), &model["doc-0005"], 5) {
        Err(VectorError::Log(LogError::Corrupt { .. })) => {}
        other => panic!("{other:?}"),
    }
}

/// The same through real compaction: every Put of the first Pack is upserted, compaction drops
/// them, and the candidates the lists and the exact scan still name are dead.
#[test]
fn candidates_compaction_dropped_are_dead_and_search_still_matches_brute_force() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, mut model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let first = shard.packs()[0].clone();
    let in_first: Vec<String> = model
        .keys()
        .filter(|pk| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key.put_seq <= first.last_seq)
        .cloned()
        .collect();
    assert!(!in_first.is_empty());
    let q = model[&in_first[0]].clone();
    let far: Vec<(String, Vec<f32>)> = in_first
        .iter()
        .map(|pk| (pk.clone(), vec![50.0; DIMS]))
        .collect();
    ingest(&h, &shard, &far);
    model.extend(far);
    // Compaction keeps a dead Put until the Segments cover its successor (CC2): cover them.
    while shard.pin().manifest().segment_coverage() < shard.committed_seq() {
        d.step().unwrap();
    }
    common::search::settle(&shard);
    flush_for_compaction(&shard, &h.config);
    shard.compact_packs(&[first.pack_id]).unwrap();
    assert_ne!(
        shard.packs()[0].pack_id,
        first.pack_id,
        "the first Pack was replaced"
    );
    let mut puts_left = 0;
    shard
        .replay(1, |r| {
            puts_left += (r.seq <= first.last_seq && matches!(r.body, RecordBody::Put(_))) as u32
        })
        .unwrap();
    assert_eq!(
        puts_left, 0,
        "compaction dropped every dead Put of the first Pack"
    );

    // The answer is brute force over what is indexed.
    let live_now = live(&shard, &model);
    let exact = VectorIndex::open(&shard, vdef(DEF + 1, VEC), &h.config).unwrap();
    for ix in [&index, &exact] {
        let r = search(&shard, ix, &q, 5);
        let indexed: Vec<_> = live_now
            .iter()
            .filter(|(k, _)| k.put_seq <= r.indexed_through)
            .cloned()
            .collect();
        assert_eq!(r.hits, brute_force(&indexed, &q, 5));
        assert!(r.excluded > 0);
    }
    until_idle(&mut d);
    assert_eq!(
        search(&shard, &index, &q, 5).hits,
        brute_force(&live_now, &q, 5)
    );
}

#[test]
fn bad_queries_are_refused() {
    let h = harness_with(vector_config(8, 8, 2));
    let (shard, _) = small_shard(&h, 60);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    for q in [vec![], vec![f32::NAN; DIMS], vec![1.0; 16385]] {
        assert!(matches!(
            index.search(&shard.search_view_latest(), &q, 3),
            Err(VectorError::BadQuery(_))
        ));
    }
    train_and_install(&h, &shard, &index);
    assert!(matches!(
        index.search(&shard.search_view_latest(), &[1.0; 3], 3),
        Err(VectorError::BadQuery(_))
    ));
    assert!(search(&shard, &index, &[0.0; DIMS], 0).hits.is_empty());
}

#[test]
fn training_respects_the_budgets_and_installs_refuse_what_does_not_advance_or_fit() {
    let h = harness_with(vector_config(8, 8, 2));
    // Nothing sealed yet: nothing to sample.
    let pool = IndexBuildPool::new(&h.config);
    let empty = harness_with(h.config.clone());
    let none = empty.open_real();
    assert!(matches!(
        VectorIndex::open(&none, vdef(DEF, VEC), &h.config)
            .unwrap()
            .train(&none, &pool),
        Err(VectorError::NotEnoughVectors { have: 0, need: 8 })
    ));
    let (shard, _) = small_shard(&h, 60);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    // Every worker's share held: training backs off, and runs once a share is free.
    let budget = h.config.memory.index_build_worker_bytes;
    let held: Vec<_> = (0..h.config.memory.index_build_workers)
        .map(|_| pool.try_reserve(budget).unwrap())
        .collect();
    assert!(matches!(
        index.train(&shard, &pool),
        Err(VectorError::BackedOff)
    ));
    drop(held);
    let cb = index.train(&shard, &pool).unwrap();
    // A sample larger than one worker's share is refused before it is taken.
    let mut big = h.config.clone();
    big.vector.training_sample_vectors = 1 << 20;
    let greedy = VectorIndex::open(&shard, vdef(DEF, VEC), &big).unwrap();
    assert!(matches!(
        greedy.train(&shard, &pool),
        Err(VectorError::TrainingOverBudget { .. })
    ));
    // More lists than vectors.
    let mut many = h.config.clone();
    many.vector.ivf_list_count = 100;
    many.vector.max_ivf_lists = 100;
    let sparse = VectorIndex::open(&shard, vdef(DEF, VEC), &many).unwrap();
    assert!(matches!(
        sparse.train(&shard, &pool),
        Err(VectorError::NotEnoughVectors {
            have: 60,
            need: 100
        })
    ));
    // A Codebook over the ANN cache budget, or of another field, is refused.
    let mut tight = h.config.clone();
    tight.memory.ann_cache_bytes = 1024;
    let small = VectorIndex::open(&shard, vdef(DEF, VEC), &tight).unwrap();
    assert!(matches!(
        small.install(&shard, cb.clone()),
        Err(VectorError::CodebookOverBudget { .. })
    ));
    let other = VectorIndex::open(&shard, vdef(DEF, VEC + 1), &h.config).unwrap();
    assert!(matches!(
        other.install(&shard, cb.clone()),
        Err(VectorError::Refused(_))
    ));
    assert!(shard.pin().manifest().codebooks.is_empty());
    // Versions only advance: installing v1 twice is refused and changes nothing, and the
    // manifest refuses a non-advancing Codebook from any publisher.
    index.install(&shard, cb.clone()).unwrap();
    assert!(matches!(
        index.install(&shard, cb.clone()),
        Err(VectorError::Refused(_))
    ));
    let again = shard.publish(ManifestDelta {
        add_codebooks: vec![shard.pin().manifest().codebooks[0].clone()],
        ..Default::default()
    });
    assert!(matches!(
        again,
        Err(LogError::Manifest(ManifestError::Conflict(_)))
    ));
    assert_eq!(index.codebook().unwrap().unwrap().version(), 1);
    // A rebuilt index on a Segment that is not listed conflicts too.
    let conflict = shard.publish(ManifestDelta {
        replace_indexes: vec![(
            999,
            SegmentIndex {
                definition_id: DEF,
                rowset_id: 999,
                files: vec![],
            },
        )],
        ..Default::default()
    });
    assert!(matches!(
        conflict,
        Err(LogError::Manifest(ManifestError::Conflict(_)))
    ));
}

/// With no Segment yet a training samples the Packs, and reads an oversized record (F11) only
/// once its read is reserved from the pool beside the training's share (thoth-ng-qqr9).
#[test]
fn a_first_sample_reads_an_oversized_record_only_once_reserved() {
    let h = harness_with(vector_config(8, 8, 2));
    let shard = h.open_real();
    let mut rng = Rng(7);
    let mut puts: Vec<RecordBody> = clustered(&mut rng, 8, 8, 0.4)
        .iter()
        .enumerate()
        .map(|(i, v)| doc(&format!("doc-{i}"), v))
        .collect();
    // The 8 lists need all 8 vectors, the oversized one's included.
    if let RecordBody::Put(p) = &mut puts[0] {
        p.payload = encode_payload(&[(0, Value::Bytes(vec![7; 300 << 10]))]);
    }
    append(&shard, "op", puts).unwrap();
    seal_now(&h, &shard);
    assert!(shard.pin().manifest().segments.is_empty());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    // Every share but the training's held: no room for the record beside it.
    let pool = IndexBuildPool::new(&h.config);
    let share = h.config.memory.index_build_worker_bytes;
    let rest = Pool::IndexBuild.budget_bytes(&h.config) - share;
    let held = pool.try_reserve(rest).unwrap();
    assert!(matches!(
        index.train(&shard, &pool),
        Err(VectorError::BackedOff)
    ));
    drop(held);
    assert_eq!(index.train(&shard, &pool).unwrap().nlist(), 8);
}

#[test]
fn a_corrupt_lists_file_or_codebook_fails_the_read_instead_of_answering() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 120);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let q = &model["doc-0001"];
    let lists = assert_lists_of(&shard, 1);
    let path = h.root.join(&lists[0]);
    let good = std::fs::read(&path).unwrap();
    // A flipped byte in a list, in the directory, and in the footer.
    for at in [FileHeader::LEN + 3, good.len() - 30, good.len() - 2] {
        let mut b = good.clone();
        b[at] ^= 0x10;
        std::fs::write(&path, &b).unwrap();
        match index.search(&shard.search_view_latest(), q, 3) {
            Err(VectorError::Corrupt { path: p, .. }) => assert_eq!(p, path, "byte {at}"),
            other => panic!("byte {at}: {other:?}"),
        }
    }
    std::fs::write(&path, &good[..good.len() - 1]).unwrap();
    assert!(matches!(
        index.search(&shard.search_view_latest(), q, 3),
        Err(VectorError::Corrupt { .. })
    ));
    std::fs::write(&path, &good).unwrap();
    search(&shard, &index, q, 3);
    // A corrupt Codebook refuses to load.
    let cb = h.root.join(shard.pin().manifest().codebooks[0].path());
    let mut b = std::fs::read(&cb).unwrap();
    b[80] ^= 1;
    std::fs::write(&cb, &b).unwrap();
    shard.release_caches();
    assert!(matches!(
        VectorIndex::open(&shard, vdef(DEF, VEC), &h.config),
        Err(VectorError::Corrupt { .. })
    ));
}

// ---- Power cuts ----

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

/// Four sealed Packs; the first two already have Segments built without a Codebook.
fn crash_template() -> (Harness, BTreeMap<String, Vec<f32>>) {
    let mut c = vector_config(8, 4, 4);
    c.log.seal_size_bytes = 64 * 1024;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open(unsynced_fs());
    let mut rng = Rng(3);
    let docs: Vec<(String, Vec<f32>)> = clustered(&mut rng, 56, 4, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:03}"), v))
        .collect();
    for (i, batch) in docs.chunks(14).enumerate() {
        append(
            &shard,
            &format!("op-{i}"),
            batch.iter().map(|(pk, v)| doc(pk, v)).collect(),
        )
        .unwrap();
        seal_now(&h, &shard);
    }
    assert_eq!(shard.packs().len(), 4);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    for _ in 0..2 {
        assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    }
    (h, docs.into_iter().collect())
}

/// Installs a Codebook unless one is, then derives to idle. Stops at the first failure.
fn install_and_derive(h: &Harness, shard: &Shard) {
    let Ok(index) = VectorIndex::open(shard, vdef(DEF, VEC), &h.config) else {
        return;
    };
    if index.codebook().ok().flatten().is_none() {
        let Ok(cb) = index.train(shard, &IndexBuildPool::new(&h.config)) else {
            return;
        };
        if index.install(shard, cb).is_err() {
            return;
        }
    }
    let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(index);
    let Ok(mut d) = Deriver::new(
        shard,
        IndexBuildPool::new(&h.config),
        vec![builder],
        h.config.clone(),
    ) else {
        return;
    };
    while let Ok(Step::Built { .. } | Step::Merged { .. } | Step::Refreshed { .. }) = d.step() {}
}

/// The recovered manifest references only whole files; a rerun builds every Segment's lists
/// of the installed Codebook, search answers exactly, and GC leaves nothing unreferenced.
fn check_recovered(h: &Harness, fs: Arc<dyn Fs>, model: &BTreeMap<String, Vec<f32>>, what: &str) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
    {
        let pin = shard.pin();
        let m = pin.manifest();
        assert!(m.codebooks.len() <= 1, "{what}");
        if !m.codebooks.is_empty() {
            VectorIndex::open(&shard, vdef(DEF, VEC), &h.config)
                .unwrap_or_else(|e| panic!("{what}: {e}"));
        }
        for s in &m.segments {
            for f in s.indexes.iter().flat_map(|i| &i.files) {
                let bytes =
                    std::fs::read(h.root.join(f)).unwrap_or_else(|e| panic!("{what}: {f}: {e}"));
                IvfDirectory::decode_file(&bytes).unwrap_or_else(|e| panic!("{what}: {f}: {e}"));
            }
        }
    }
    install_and_derive(h, &shard);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let version = index
        .codebook()
        .unwrap()
        .unwrap_or_else(|| panic!("{what}: no Codebook"))
        .version();
    assert_eq!(version, 1, "{what}");
    assert_eq!(assert_lists_of(&shard, 1).len(), 4, "{what}");
    let live = live(&shard, model);
    for pk in ["doc-000", "doc-031"] {
        let q = &model[pk];
        assert_eq!(
            search(&shard, &index, q, 4).hits,
            brute_force(&live, q, 4),
            "{what}: {pk}"
        );
    }
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    let referenced: Vec<String> = shard.pin().manifest().derived_files().collect();
    for name in std::fs::read_dir(h.root.join("indexes")).unwrap() {
        let name = name.unwrap().file_name().into_string().unwrap();
        assert!(
            referenced.contains(&format!("indexes/{name}")),
            "{what}: indexes/{name} left behind"
        );
    }
}

const DURABLE_KINDS: [OpKind; 6] = [
    OpKind::Create,
    OpKind::Append,
    OpKind::SyncData,
    OpKind::Rename,
    OpKind::SyncDir,
    OpKind::Remove,
];

#[test]
fn a_crash_at_every_step_of_an_install_build_and_rebuild_recovers_and_reruns_to_current_lists() {
    let (template, model) = crash_template();
    let fresh = || {
        let h = harness_with(template.config.clone());
        copy_dir(&template.root, &h.root);
        h
    };
    // Count each kind of operation of an uninterrupted run, after the Shard opens.
    let h = fresh();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let shard = h.open(fault.clone());
    let base: Vec<u64> = DURABLE_KINDS.iter().map(|k| fault.op_count(*k)).collect();
    install_and_derive(&h, &shard);
    let points = fault.crash_points_seen();
    let counts: Vec<u64> = DURABLE_KINDS.iter().map(|k| fault.op_count(*k)).collect();
    drop(shard);
    check_recovered(&h, Arc::new(RealFs), &model, "uninterrupted");
    assert!(points.iter().any(|p| p == "codebook.synced"), "{points:?}");

    let mut cuts = 0;
    for name in points.iter().filter(|p| {
        p.starts_with("codebook") || p.starts_with("derived") || p.starts_with("segment")
    }) {
        let h = fresh();
        let fault = Arc::new(FaultFs::with_partial_dir_entries(Arc::new(RealFs), 11));
        let shard = h.open(fault.clone());
        fault.arm_crash_point(name);
        install_and_derive(&h, &shard);
        drop(shard);
        check_recovered(&h, fault.recover(), &model, &format!("crash point {name}"));
        cuts += 1;
    }
    for (i, kind) in DURABLE_KINDS.iter().enumerate() {
        for nth in base[i] + 1..=counts[i] {
            let h = fresh();
            let fault = Arc::new(FaultFs::with_partial_dir_entries(Arc::new(RealFs), nth));
            let shard = h.open(fault.clone());
            fault.crash_at(*kind, nth);
            install_and_derive(&h, &shard);
            drop(shard);
            check_recovered(&h, fault.recover(), &model, &format!("{kind:?} #{nth}"));
            cuts += 1;
        }
    }
    assert!(cuts > 50, "{cuts} cuts");
}

// ---- Review regressions (ds2.7 review) ----

/// Rewrites a lists file through `edit` of its lists, keeping its header and footer fields.
fn rewrite_lists(path: &std::path::Path, edit: impl FnOnce(&mut Vec<Vec<(u32, Vec<u8>)>>)) {
    let bytes = std::fs::read(path).unwrap();
    let d = IvfDirectory::decode_file(&bytes).unwrap();
    let mut lists: Vec<Vec<(u32, Vec<u8>)>> = (0..d.footer.nlist)
        .map(|l| {
            let (offset, len) = d.list_span(l);
            d.decode_list(l, &bytes[offset as usize..offset as usize + len])
                .unwrap()
                .entries()
                .map(|(o, _, c)| (o, c.to_vec()))
                .collect()
        })
        .collect();
    edit(&mut lists);
    let f = d.footer;
    let mut w = IvfListsWriter::new(
        d.header,
        f.field_id,
        f.dims,
        f.subquantizers,
        EntryShape::Single,
        f.codebook_version,
        f.codebook_crc,
        f.rowset_id,
        f.nlist,
    )
    .unwrap();
    let mut out = w.header_bytes().to_vec();
    for (l, list) in lists.iter().enumerate() {
        let entries: Vec<u8> = list
            .iter()
            .flat_map(|(o, c)| o.to_le_bytes().into_iter().chain(c.iter().copied()))
            .collect();
        w.push(l as u32, &entries, &mut out).unwrap();
    }
    out.extend_from_slice(&w.finish());
    std::fs::write(path, out).unwrap();
}

/// An indexed Shard: `n` documents, every Segment's lists of Codebook v1.
fn indexed(h: &Harness, n: usize) -> (Shard, BTreeMap<String, Vec<f32>>, VectorIndex, Deriver) {
    let (shard, model) = small_shard(h, n);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(h, &shard, &index);
    until_idle(&mut d);
    train_and_install(h, &shard, &index);
    until_idle(&mut d);
    (shard, model, index, d)
}

/// A vector of other dims first in a chunk makes the chunk's other rows invalid there: the
/// exact scan and the rerank read them from the canonical record, and the wrong one is
/// skipped and counted.
#[test]
fn vectors_of_other_dims_first_in_a_chunk_leave_the_rest_searchable() {
    let h = harness_with(vector_config(64, 8, 8));
    let telemetry = Telemetry::new();
    let (shard, mut model) = small_shard(&h, 200);
    let mut rng = Rng(99);
    let mut docs = vec![("bad".to_string(), vec![1.0f32; 3])];
    for (i, v) in clustered(&mut rng, 60, 8, 0.4).into_iter().enumerate() {
        docs.push((format!("late-{i:04}"), v));
    }
    ingest(&h, &shard, &docs);
    model.extend(docs[1..].iter().cloned());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    let live = live(&shard, &model);
    let q = docs[5].1.clone();
    let truth = brute_force(&live, &q, 5);
    assert_eq!(
        telemetry.in_scope(|| search(&shard, &index, &q, 5)).hits,
        truth
    );
    train_and_install(&h, &shard, &index);
    telemetry.in_scope(|| until_idle(&mut d));
    assert_eq!(search(&shard, &index, &q, 5).hits, truth);
    // The 3-dim vector is skipped by the scan (a query) and by the builds, counted apart.
    let snap = telemetry.snapshot();
    assert!(snap.counter(QUERY_SKIPPED, &[]).unwrap_or(0) >= 1);
    assert!(snap.counter(SKIPPED, &[]).unwrap_or(0) >= 1);
}

/// Training draws its sample's entries first and reads only their Puts, each frame alone from
/// a cold cache: its reads follow the sample size, not the Shard's Puts (thoth-ng-1wf). Reading
/// every Put, as a reservoir did, took 9,168 reads here; this takes about 480.
#[test]
fn training_reads_about_its_sample_not_every_put() {
    const SAMPLE: u64 = 64;
    let mut c = vector_config(64, 8, 8);
    c.vector.training_sample_vectors = SAMPLE as u32;
    c.validate().unwrap();
    let h = harness_with(c);
    let (shard, model) = small_shard(&h, 3000);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    drop((index, shard));
    // Reopened through a counter, so no block, frame or `.dir` is cached.
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let shard = h.open(fault.clone());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let m = shard.pin().manifest().clone();
    let files = (m.packs.len() + m.segments.len()) as u64;
    let before = fault.op_count(OpKind::ReadAt);
    let cb = index
        .train(&shard, &IndexBuildPool::new(&h.config))
        .unwrap();
    let reads = fault.op_count(OpKind::ReadAt) - before;
    // Per sampled Put its frame table and frame; per Pack its `.dir`, per Segment its Rowset.
    assert!(
        reads <= 8 * SAMPLE + 4 * files,
        "{reads} reads, {files} files"
    );
    index.install(&shard, cb).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    assert_lists_of(&shard, 1);
    for pk in ["doc-0003", "doc-1500", "doc-2999"] {
        let r = search(&shard, &index, &model[pk], 5);
        assert_eq!(r.exact_segments, 0);
        assert_eq!(
            r.hits[0].0,
            shard.get(pk.as_bytes()).unwrap().unwrap().doc_key
        );
    }
}

#[test]
fn training_samples_only_vectors_of_the_definitions_dims() {
    let h = harness_with(vector_config(64, 8, 8));
    let shard = h.open_real();
    let mut rng = Rng(7);
    let mut docs = vec![("bad".to_string(), vec![1.0f32; 3])];
    for (i, v) in clustered(&mut rng, 200, 8, 0.4).into_iter().enumerate() {
        docs.push((format!("doc-{i:04}"), v));
    }
    ingest(&h, &shard, &docs);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    let cb = index
        .train(&shard, &IndexBuildPool::new(&h.config))
        .unwrap();
    assert_eq!(cb.dims() as usize, DIMS);
    // A Codebook of other dims than the definition's is refused.
    let three = VectorIndex::open(
        &shard,
        VectorDefinition {
            dims: 3,
            ..vdef(DEF, VEC)
        },
        &h.config,
    )
    .unwrap();
    assert!(matches!(
        three.install(&shard, cb),
        Err(VectorError::Refused(_))
    ));
}

#[test]
fn non_finite_vectors_are_skipped_by_exact_scans_builds_and_training_and_counted() {
    let h = harness_with(vector_config(64, 8, 8));
    let telemetry = Telemetry::new();
    let (shard, model) = small_shard(&h, 100);
    let neg_nan = f32::from_bits(0xffc0_0000);
    ingest(
        &h,
        &shard,
        &[
            ("nan".to_string(), vec![neg_nan; DIMS]),
            ("inf".to_string(), vec![f32::INFINITY; DIMS]),
        ],
    );
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    let q = model["doc-0003"].clone();
    let live = live(&shard, &model);
    let r = telemetry.in_scope(|| search(&shard, &index, &q, 3));
    assert_eq!(r.hits, brute_force(&live, &q, 3));
    assert_eq!(telemetry.snapshot().counter(QUERY_SKIPPED, &[]), Some(2));
    assert_eq!(telemetry.snapshot().counter(SKIPPED, &[]), None);
    // Training leaves them out; the builds skip and count them again.
    train_and_install(&h, &shard, &index);
    let cb = index.codebook().unwrap().unwrap();
    assert_eq!(cb.dims() as usize, DIMS);
    telemetry.in_scope(|| until_idle(&mut d));
    assert_eq!(telemetry.snapshot().counter(SKIPPED, &[]), Some(2));
    assert_eq!(telemetry.snapshot().counter(QUERY_SKIPPED, &[]), Some(2));
    assert_eq!(
        search(&shard, &index, &q, 3).hits,
        brute_force(&live, &q, 3)
    );
}

#[test]
fn training_succeeds_on_finite_vectors_spanning_all_of_f16() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model) = small_shard(&h, 100);
    ingest(
        &h,
        &shard,
        &[
            ("hi".to_string(), vec![65_504.0; DIMS]),
            ("lo".to_string(), vec![-65_504.0; DIMS]),
        ],
    );
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let q = model["doc-0003"].clone();
    let hits = search(&shard, &index, &q, 3).hits;
    assert_eq!(hits[0].0, shard.get(b"doc-0003").unwrap().unwrap().doc_key);
}

#[test]
fn a_codebook_installed_through_another_handle_reaches_the_derivers_builds() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model) = small_shard(&h, 200);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    let admin = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    train_and_install(&h, &shard, &admin);
    let segments = shard.pin().manifest().segments.len();
    assert_eq!(until_idle(&mut d).len(), segments);
    assert_lists_of(&shard, 1);
    for ix in [&index, &admin] {
        assert_eq!(search(&shard, ix, &model["doc-0003"], 3).exact_segments, 0);
    }
}

#[test]
fn a_search_view_is_unaffected_by_later_deletes_and_upserts() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model) = small_shard(&h, 100);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    let view = shard.search_view_latest();
    let q = model["doc-0003"].clone();
    let before = index.search(&view, &q, 3).unwrap();
    append(
        &shard,
        "del",
        vec![delete("doc-0003"), doc("doc-0004", &[9.0; DIMS])],
    )
    .unwrap();
    assert_eq!(index.search(&view, &q, 3).unwrap(), before);
    let now = search(&shard, &index, &q, 3);
    assert_ne!(now.hits, before.hits);
    assert!(now.excluded >= 2);
}

#[test]
fn stale_definitions_are_rebuilt_while_builds_are_still_pending() {
    let mut c = vector_config(64, 4, 4);
    c.log.seal_size_bytes = 32 * 1024;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.segments.refresh_every_steps = 5;
    c.validate().unwrap();
    let h = harness_with(c);
    let telemetry = Telemetry::new();
    let (shard, _) = small_shard(&h, 300);
    assert!(shard.packs().len() >= 10, "{} Packs", shard.packs().len());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = telemetry.in_scope(|| deriver(&h, &shard, &index));
    for _ in 0..3 {
        assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    }
    train_and_install(&h, &shard, &index);
    // Packs are still waiting, as under sustained ingest, and no rebuild's turn has come. Every
    // ANN search scans a Segment without lists exactly, so their rebuilds go first, back to
    // back, and the pending builds resume after them.
    let steps: Vec<Step> = (0..6)
        .map(|_| telemetry.in_scope(|| d.step().unwrap()))
        .collect();
    let refreshed: Vec<bool> = steps
        .iter()
        .map(|s| matches!(s, Step::Refreshed { .. }))
        .collect();
    assert_eq!(
        refreshed,
        [true, true, true, false, false, false],
        "{steps:?}"
    );
    assert!(steps[3..].iter().all(|s| matches!(s, Step::Built { .. })));
    let stale = telemetry
        .snapshot()
        .gauge(metric_names::STALE_INDEXES, &[("shard", "7.c011.3")]);
    assert_eq!(
        stale,
        Some(0.0),
        "every Segment built without a Codebook has lists"
    );
    let q = vec![0.5; DIMS];
    assert_eq!(search(&shard, &index, &q, 3).exact_segments, 0);
    // A retrain leaves lists of v1, still probed (thoth-ng-8jg): their rebuilds wait their
    // turn behind the pending builds.
    let m = shard.pin().manifest().clone();
    assert!(
        m.segment_coverage() < m.canonical_checkpoint(),
        "builds pending"
    );
    train_and_install(&h, &shard, &index);
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    assert_eq!(search(&shard, &index, &q, 3).exact_segments, 0);
    until_idle(&mut d);
    assert_lists_of(&shard, 2);
}

#[test]
fn segments_built_before_the_definition_was_registered_get_lists() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, _) = small_shard(&h, 200);
    until_idle(
        &mut Deriver::new(
            &shard,
            IndexBuildPool::new(&h.config),
            vec![],
            h.config.clone(),
        )
        .unwrap(),
    );
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    train_and_install(&h, &shard, &index);
    let segments = shard.pin().manifest().segments.len();
    assert!(shard
        .pin()
        .manifest()
        .segments
        .iter()
        .all(|s| s.indexes.is_empty()));
    assert_eq!(until_idle(&mut deriver(&h, &shard, &index)).len(), segments);
    assert_lists_of(&shard, 1);
}

/// A builder that reports every entry stale and rebuilds under its first file name.
struct AlwaysStale(Shared);

impl SegmentIndexBuilder for AlwaysStale {
    fn definition_id(&self) -> u64 {
        self.0.definition_id()
    }

    fn begin(
        &self,
        segment: &thoth_engine::derived::SegmentBuild,
    ) -> Result<
        Box<dyn thoth_engine::derived::SegmentIndexBuild>,
        thoth_engine::derived::IndexBuildError,
    > {
        self.0.begin(segment)
    }

    fn is_stale(&self, _: Option<&SegmentIndex>) -> bool {
        true
    }
}

#[test]
fn a_rebuild_under_a_published_file_name_fails_before_renaming_anything() {
    let mut c = vector_config(64, 8, 8);
    c.segments.refresh_every_steps = u32::MAX;
    let h = harness_with(c);
    let (shard, _) = small_shard(&h, 60);
    let builder: Arc<dyn SegmentIndexBuilder> =
        Arc::new(AlwaysStale(Shared(RecordingBuilder::new(5))));
    let mut d = Deriver::new(
        &shard,
        IndexBuildPool::new(&h.config),
        vec![builder],
        h.config.clone(),
    )
    .unwrap();
    let mut step = d.step();
    while matches!(step, Ok(Step::Built { .. })) {
        step = d.step();
    }
    let before = shard.pin().manifest().clone();
    let keys = h.root.join(&before.segments[0].indexes[0].files[0]);
    let bytes = std::fs::read(&keys).unwrap();
    match step {
        Err(thoth_engine::derived::DerivedError::Inconsistent(m)) => {
            assert!(m.contains("published file name"), "{m}")
        }
        other => panic!("{other:?}"),
    }
    // Again, now that nothing else is left: still refused, nothing renamed or published.
    assert!(d.step().is_err());
    assert_eq!(shard.pin().manifest().segments, before.segments);
    assert_eq!(std::fs::read(&keys).unwrap(), bytes);
}

#[test]
fn lists_of_another_segment_or_a_codebook_of_another_collection_are_corrupt() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model, index, _d) = indexed(&h, 400);
    let lists = assert_lists_of(&shard, 1);
    assert!(lists.len() >= 2);
    let q = &model["doc-0001"];
    let good = std::fs::read(h.root.join(&lists[1])).unwrap();
    std::fs::copy(h.root.join(&lists[0]), h.root.join(&lists[1])).unwrap();
    assert!(matches!(
        index.search(&shard.search_view_latest(), q, 3),
        Err(VectorError::Corrupt { .. })
    ));
    std::fs::write(h.root.join(&lists[1]), &good).unwrap();
    // The same body (so the same CRC) under another Collection's header.
    let info = shard.pin().manifest().codebooks[0].clone();
    let path = h.root.join(info.path());
    let mut bytes = std::fs::read(&path).unwrap();
    let mut header = FileHeader::decode(&bytes, FileKind::Codebook).unwrap();
    header.collection_id += 1;
    bytes[..FileHeader::LEN].copy_from_slice(&header.encode(FileKind::Codebook));
    std::fs::write(&path, &bytes).unwrap();
    shard.release_caches();
    assert!(matches!(
        VectorIndex::open(&shard, vdef(DEF, VEC), &h.config),
        Err(VectorError::Corrupt { .. })
    ));
    // A Codebook of the same version but other content: the lists name another CRC.
    let other = Codebook::new(
        FileHeader {
            collection_id: header.collection_id - 1,
            ..header
        },
        VEC,
        info.version,
        DIMS as u32,
        vec![0.0; DIMS],
        vec![0.0; DIMS],
        vec![1.0; DIMS],
    )
    .unwrap();
    std::fs::write(&path, other.encode().unwrap()).unwrap();
    assert!(matches!(
        VectorIndex::open(&shard, vdef(DEF, VEC), &h.config),
        Err(VectorError::Corrupt { .. })
    ));
}

#[test]
fn an_ordinal_beyond_the_rowset_or_more_entries_than_it_holds_are_corrupt() {
    // No lists file resident: each search reads the file as it is then, not an earlier copy.
    let mut c = vector_config(64, 8, 8);
    c.memory.ann_resident_bytes = 1;
    let h = harness_with(c);
    let (shard, model, index, _d) = indexed(&h, 200);
    let pin = shard.pin();
    let s = &pin.manifest().segments[0];
    let doc_keys = pin.manifest().rowsets[0].doc_keys as u32;
    let path = h.root.join(&s.indexes[0].files[0]);
    let good = std::fs::read(&path).unwrap();
    let rowset = shard
        .derived_files()
        .rowset(&pin.manifest().rowsets[0])
        .unwrap();
    // The query's own entry, the nearest, renumbered past the Rowset.
    let q_key = rowset.doc_key(doc_keys - 1).unwrap();
    let pk = model
        .keys()
        .find(|pk| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key == q_key)
        .unwrap();
    let q = model[pk].clone();
    rewrite_lists(&path, |lists| {
        for l in lists.iter_mut() {
            if let Some(e) = l.iter_mut().find(|e| e.0 == doc_keys - 1) {
                e.0 = doc_keys;
            }
        }
    });
    assert!(matches!(
        index.search(&shard.search_view_latest(), &q, 1),
        Err(VectorError::Corrupt { .. })
    ));
    // One entry more than the Rowset holds, an ordinal of it in a second list: only the count
    // tells.
    std::fs::write(&path, &good).unwrap();
    rewrite_lists(&path, |lists| {
        let another = (lists.iter_mut()).find(|l| l.last().is_some_and(|e| e.0 < doc_keys - 1));
        let code = vec![255; thoth_format::code_len(PQ_SUBQUANTIZERS)];
        another.unwrap().push((doc_keys - 1, code));
    });
    assert!(matches!(
        index.search(&shard.search_view_latest(), &q, 1),
        Err(VectorError::Corrupt { .. })
    ));
}

#[test]
fn an_ordinal_listed_twice_is_one_hit() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model, index, _d) = indexed(&h, 200);
    let pin = shard.pin();
    let info = &pin.manifest().rowsets[0];
    let rowset = shard.derived_files().rowset(info).unwrap();
    let x = rowset.doc_key(3).unwrap();
    let pk = model
        .keys()
        .find(|pk| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key == x)
        .unwrap();
    let q = rounded(&model[pk]);
    // Ordinal 3 also in a second list; one other entry leaves, so the count still fits.
    rewrite_lists(
        &h.root.join(&pin.manifest().segments[0].indexes[0].files[0]),
        |lists| {
            let home = lists
                .iter()
                .position(|l| l.iter().any(|e| e.0 == 3))
                .unwrap();
            let entry = lists[home].iter().find(|e| e.0 == 3).unwrap().clone();
            let other = (home + 1) % lists.len();
            let gone = lists
                .iter()
                .enumerate()
                .find_map(|(i, l)| l.iter().position(|e| e.0 != 3).map(|j| (i, j)))
                .unwrap();
            lists[gone.0].remove(gone.1);
            lists[other].push(entry);
            lists[other].sort_by_key(|e| e.0);
        },
    );
    let hits = search(&shard, &index, &q, 5).hits;
    assert_eq!(hits.len(), 5);
    assert_eq!(hits[0], (x, 0.0));
    let mut keys: Vec<DocKey> = hits.iter().map(|h| h.0).collect();
    keys.dedup();
    assert_eq!(keys.len(), 5, "{hits:?}");
}

/// Rewrites a single-entry lists file as multi entries: each document as row 0 in its list
/// and row 1, of the same code, in the next list. Returns the entry count before.
fn as_multi_entries(path: &std::path::Path) -> u32 {
    let bytes = std::fs::read(path).unwrap();
    let d = IvfDirectory::decode_file(&bytes).unwrap();
    let f = d.footer;
    let mut lists: Vec<Vec<(u32, u16, Vec<u8>)>> = vec![Vec::new(); f.nlist as usize];
    for l in 0..f.nlist {
        let (offset, len) = d.list_span(l);
        let list = d
            .decode_list(l, &bytes[offset as usize..offset as usize + len])
            .unwrap();
        for (o, _, c) in list.entries() {
            lists[l as usize].push((o, 0, c.to_vec()));
            lists[((l + 1) % f.nlist) as usize].push((o, 1, c.to_vec()));
        }
    }
    let mut w = IvfListsWriter::new(
        d.header,
        f.field_id,
        f.dims,
        f.subquantizers,
        EntryShape::Multi,
        f.codebook_version,
        f.codebook_crc,
        f.rowset_id,
        f.nlist,
    )
    .unwrap();
    let mut out = w.header_bytes().to_vec();
    for (l, list) in lists.iter_mut().enumerate() {
        list.sort();
        let mut entries = Vec::new();
        for (o, r, c) in list.iter() {
            EntryShape::Multi.push_key(&mut entries, *o, *r);
            entries.extend_from_slice(c);
        }
        w.push(l as u32, &entries, &mut out).unwrap();
    }
    out.extend_from_slice(&w.finish());
    std::fs::write(path, out).unwrap();
    f.entry_count
}

/// The seam a token-level index uses (thoth-ng-nre.5): a multi-entry file lists a document
/// once per row, and search takes each document once, at its best row, before visibility and
/// rerank. With every list probed the answer is the single-entry file's.
#[test]
fn a_multi_entry_lists_file_gives_each_document_once() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model, index, _d) = indexed(&h, 300);
    // Some revisions dead, so visibility still drops candidates.
    let batch = model.keys().step_by(7).map(|pk| delete(pk)).collect();
    append(&shard, "kill", batch).unwrap();
    let queries: Vec<&Vec<f32>> = model.values().step_by(37).collect();
    let before: Vec<_> = queries
        .iter()
        .map(|q| search(&shard, &index, q, 10))
        .collect();
    assert!(before.iter().any(|r| r.excluded > 0));
    let pin = shard.pin();
    for s in &pin.manifest().segments {
        let path = h.root.join(&s.indexes[0].files[0]);
        let single = std::fs::metadata(&path).unwrap().len();
        let entries = as_multi_entries(&path);
        let d = IvfDirectory::decode_file(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(d.footer.entry_shape, EntryShape::Multi);
        assert_eq!(d.footer.entry_count, 2 * entries);
        // Twice the keys, each 2 bytes of row longer, and twice the codes (decode_file also
        // checked the length against the directory, blocks' padding included).
        let code = thoth_format::code_len(d.footer.subquantizers.into()) as u64;
        let grown = u64::from(entries) * (2 * (6 + code) - (4 + code));
        let len = std::fs::metadata(&path).unwrap().len();
        let pad = 16 * u64::from(d.footer.subquantizers) * u64::from(d.footer.nlist);
        assert!(
            len.abs_diff(single + grown) <= pad,
            "{len} vs {single} + {grown}"
        );
    }
    for (q, before) in queries.iter().zip(&before) {
        let after = search(&shard, &index, q, 10).hits;
        assert_eq!(after, before.hits);
        let mut keys: Vec<DocKey> = after.iter().map(|h| h.0).collect();
        keys.sort();
        keys.dedup();
        assert_eq!(keys.len(), after.len(), "a document twice: {after:?}");
    }
}

#[test]
fn fewer_hits_than_k_with_lists_left_unprobed_is_incomplete() {
    let h = harness_with(vector_config(64, 8, 1));
    let (shard, model, index, _d) = indexed(&h, 120);
    let q = &model["doc-0002"];
    let r = search(&shard, &index, q, 1000);
    assert!(r.hits.len() < 120 && r.incomplete, "{} hits", r.hits.len());
    let mut all = h.config.clone();
    all.vector.nprobe = 8;
    let full = VectorIndex::open(&shard, vdef(DEF, VEC), &all).unwrap();
    let r = search(&shard, &full, q, 1000);
    assert_eq!((r.hits.len(), r.incomplete), (120, false));
}

#[test]
fn ann_cache_bytes_sum_over_definitions_and_versions() {
    let h = harness_with(vector_config(64, 8, 8));
    let telemetry = Telemetry::new();
    // The Engine's Codebook cache reports to the recorder its open saw.
    let (shard, model) = telemetry.in_scope(|| small_shard(&h, 200));
    let (a, b) = telemetry.in_scope(|| {
        (
            VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap(),
            VectorIndex::open(&shard, vdef(DEF + 1, VEC), &h.config).unwrap(),
        )
    });
    let mut d = deriver(&h, &shard, &a);
    until_idle(&mut d);
    telemetry.in_scope(|| {
        train_and_install(&h, &shard, &a);
        train_and_install(&h, &shard, &b);
    });
    // Each cached Codebook is charged its heap and the cache's entry overhead, and the cache
    // its hash table, one size for up to three entries.
    type Codebooks = thoth_engine::log::cache::Lru<(u64, u64, u64), thoth_format::Codebook>;
    let entry = Codebooks::ENTRY_BYTES as f64;
    let table = Codebooks::table_charge(3) as f64;
    let one = a.codebook().unwrap().unwrap().heap_bytes() as f64 + entry + table;
    let two = one + b.codebook().unwrap().unwrap().heap_bytes() as f64 + entry;
    let pool = |t: &Telemetry| t.snapshot().gauge(POOL_BYTES, &[("pool", "ann_cache")]);
    assert_eq!(pool(&telemetry), Some(two));
    // v1 stays cached beside v2, charged, so a view on v1 reads nothing from disk. Evicted
    // Codebooks' reads are counted in every_shards_lexicons_codebooks_and_exclusions_share_...
    until_idle(&mut d);
    let old = shard.search_view_latest();
    telemetry.in_scope(|| train_and_install(&h, &shard, &a));
    let three = two + a.codebook().unwrap().unwrap().heap_bytes() as f64 + entry;
    assert_eq!(pool(&telemetry), Some(three));
    let loads = |t: &Telemetry| t.snapshot().counter(CODEBOOK_LOADS, &[]).unwrap_or(0);
    let before = loads(&telemetry);
    telemetry.in_scope(|| a.search(&old, &model["doc-0001"], 3).unwrap());
    assert_eq!(loads(&telemetry), before, "v1 is still cached");
    drop((a, b, d, old));
    drop(shard);
    assert_eq!(
        pool(&telemetry),
        Some(0.0),
        "a closed Shard releases its Codebooks"
    );
}

// ---- Verification review regressions ----

#[test]
fn concurrent_installs_through_two_handles_publish_exactly_one_codebook() {
    for round in 0..4 {
        let h = harness_with(vector_config(64, 8, 8));
        let (shard, _) = small_shard(&h, 100);
        let a = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        until_idle(&mut deriver(&h, &shard, &a));
        let mut other = h.config.clone();
        other.vector.training_sample_vectors = 50;
        let b = VectorIndex::open(&shard, vdef(DEF, VEC), &other).unwrap();
        let pool = IndexBuildPool::new(&h.config);
        let (ca, cb) = (
            a.train(&shard, &pool).unwrap(),
            b.train(&shard, &pool).unwrap(),
        );
        assert_ne!(ca.crc(), cb.crc());
        let barrier = std::sync::Barrier::new(2);
        let (ra, rb) = std::thread::scope(|s| {
            let ta = s.spawn(|| {
                barrier.wait();
                a.install(&shard, ca)
            });
            let tb = s.spawn(|| {
                barrier.wait();
                b.install(&shard, cb)
            });
            (ta.join().unwrap(), tb.join().unwrap())
        });
        assert!(
            ra.is_ok() != rb.is_ok(),
            "round {round}: exactly one wins: {ra:?} {rb:?}"
        );
        for r in [ra, rb].into_iter().filter_map(Result::err) {
            assert!(matches!(r, VectorError::Refused(_)), "round {round}: {r:?}");
        }
        let reopened = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        assert_eq!(reopened.codebook().unwrap().unwrap().version(), 1);
    }
}

#[test]
fn training_succeeds_at_plus_and_minus_f16_max() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, _) = small_shard(&h, 100);
    ingest(
        &h,
        &shard,
        &[
            ("hi".to_string(), vec![65_519.0; DIMS]),
            ("lo".to_string(), vec![-65_519.0; DIMS]),
        ],
    );
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    index
        .train(&shard, &IndexBuildPool::new(&h.config))
        .unwrap();
}

/// Fails every rebuild: is stale everywhere, and fails to begin on a Segment it already built.
/// It reads the vector field, so its stale entries go ahead of builds while rebuilds succeed.
struct FailingRefresh {
    inner: Shared,
    built: std::sync::Mutex<Vec<u64>>,
}

impl SegmentIndexBuilder for FailingRefresh {
    fn definition_id(&self) -> u64 {
        self.inner.definition_id()
    }

    fn input(&self) -> thoth_engine::derived::BuildInput {
        thoth_engine::derived::BuildInput::Vector(VEC)
    }

    fn begin(
        &self,
        segment: &thoth_engine::derived::SegmentBuild,
    ) -> Result<
        Box<dyn thoth_engine::derived::SegmentIndexBuild>,
        thoth_engine::derived::IndexBuildError,
    > {
        let mut built = self.built.lock().unwrap();
        if built.contains(&segment.segment_id) {
            return Err(thoth_engine::derived::IndexBuildError::Failed(
                "rebuild fails".into(),
            ));
        }
        built.push(segment.segment_id);
        self.inner.begin(segment)
    }

    fn is_stale(&self, _: Option<&SegmentIndex>) -> bool {
        true
    }
}

#[test]
fn a_refresh_that_keeps_failing_still_leaves_builds_their_turns() {
    let mut c = vector_config(64, 4, 4);
    c.log.seal_size_bytes = 32 * 1024;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.segments.refresh_every_steps = 2;
    c.validate().unwrap();
    let h = harness_with(c);
    let (shard, _) = small_shard(&h, 200);
    let packs = shard.packs().len();
    assert!(packs >= 6, "{packs} Packs");
    let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(FailingRefresh {
        inner: Shared(RecordingBuilder::new(5)),
        built: Default::default(),
    });
    let mut d = Deriver::new(
        &shard,
        IndexBuildPool::new(&h.config),
        vec![builder],
        h.config.clone(),
    )
    .unwrap();
    let (mut built, mut failed) = (0, 0);
    for _ in 0..4 * packs {
        match d.step() {
            Ok(Step::Built { .. }) => built += 1,
            Err(_) => failed += 1,
            other => panic!("{other:?}"),
        }
        if built == packs {
            break;
        }
    }
    assert_eq!(built, packs, "{failed} failed refreshes starved the builds");
    assert!(failed > 0);
    assert_eq!(
        shard.pin().manifest().segment_coverage(),
        shard.pin().manifest().canonical_checkpoint()
    );
}

/// A byte edit of a file.
type Edit = fn(&mut Vec<u8>);

/// Rewrites bytes of a lists file, then its header CRC and its footer CRC.
fn patch_lists(path: &std::path::Path, patch: impl FnOnce(&mut Vec<u8>)) {
    let mut b = std::fs::read(path).unwrap();
    patch(&mut b);
    let header = FileHeader::decode(&b[..FileHeader::LEN], FileKind::IvfLists);
    if header.is_err() {
        let crc = crc32c::crc32c(&b[..60]);
        b[60..64].copy_from_slice(&crc.to_le_bytes());
    }
    let n = b.len();
    let nlist = u32::from_le_bytes(b[n - 24..n - 20].try_into().unwrap()) as usize;
    let crc = crc32c::crc32c(&b[n - 44 - 8 * nlist..n - 8]);
    b[n - 8..n - 4].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(path, b).unwrap();
}

#[test]
fn lists_naming_another_first_seq_collection_or_codebook_content_are_corrupt() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, model, index, _d) = indexed(&h, 120);
    let path = h.root.join(&assert_lists_of(&shard, 1)[0]);
    let good = std::fs::read(&path).unwrap();
    let q = &model["doc-0001"];
    let edits: [(&str, Edit); 3] = [
        // Header first_seq at byte 44, collection_id at 16.
        ("first_seq", |b| b[44] ^= 1),
        ("collection", |b| b[16] ^= 1),
        // Footer codebook_crc32c at footer + 16.
        ("codebook CRC", |b| {
            let at = b.len() - 44 + 16;
            b[at] ^= 1
        }),
    ];
    for (what, edit) in edits {
        patch_lists(&path, edit);
        match index.search(&shard.search_view_latest(), q, 3) {
            Err(VectorError::Corrupt { .. }) => {}
            other => panic!("{what}: {other:?}"),
        }
        std::fs::write(&path, &good).unwrap();
    }
    search(&shard, &index, q, 3);
}

/// One Pack, one chunk: its first vector of other dims makes every other row invalid, so
/// training samples only from the canonical records.
#[test]
fn training_reads_invalid_rows_from_the_canonical_record_when_no_chunk_has_our_dims() {
    let mut c = vector_config(64, 8, 8);
    c.log.seal_size_bytes = 8 * 1024 * 1024;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.projection.chunk_bytes = 16 * 1024 * 1024;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let mut rng = Rng(5);
    let mut docs = vec![("bad".to_string(), vec![1.0f32; 3])];
    for (i, v) in clustered(&mut rng, 40, 8, 0.4).into_iter().enumerate() {
        docs.push((format!("doc-{i:04}"), v));
    }
    ingest_in(&h, &shard, &docs, 41);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    assert_eq!(shard.pin().manifest().projections.len(), 1);
    let mut need = h.config.clone();
    need.vector.ivf_list_count = 40;
    need.vector.max_ivf_lists = 40;
    need.vector.nprobe = 40;
    need.vector.training_sample_vectors = 40;
    let exact = VectorIndex::open(&shard, vdef(DEF, VEC), &need).unwrap();
    // 40 lists need all 40 good vectors: every one came from a canonical record.
    assert_eq!(
        exact
            .train(&shard, &IndexBuildPool::new(&need))
            .unwrap()
            .nlist(),
        40
    );
    need.vector.ivf_list_count = 41;
    need.vector.max_ivf_lists = 41;
    need.vector.training_sample_vectors = 41;
    let more = VectorIndex::open(&shard, vdef(DEF, VEC), &need).unwrap();
    assert!(matches!(
        more.train(&shard, &IndexBuildPool::new(&need)),
        Err(VectorError::NotEnoughVectors { have: 40, need: 41 })
    ));
}

#[test]
fn a_codebook_file_longer_than_the_ann_cache_is_refused_before_it_is_read() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, _, index, _d) = indexed(&h, 120);
    let heap = index.codebook().unwrap().unwrap().heap_bytes() as u64;
    let mut tight = h.config.clone();
    // Holds the Codebook in memory, not its file (header, fields and CRC besides).
    tight.memory.ann_cache_bytes = heap + 8;
    // Not served from the Engine's cache: read from its file.
    shard.release_caches();
    assert!(matches!(
        VectorIndex::open(&shard, vdef(DEF, VEC), &tight),
        Err(VectorError::CodebookOverBudget { .. })
    ));
}

#[test]
fn a_lost_indexes_directory_drops_its_codebook_rolls_back_and_rebuilds_until_a_retrain() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    drop(d);
    assert_eq!(shard.pin().manifest().codebooks.len(), 1);
    // The Codebook and every lists file go with the directory.
    std::fs::remove_dir_all(h.root.join("indexes")).unwrap();
    std::fs::create_dir(h.root.join("indexes")).unwrap();
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    let m = shard.pin().manifest().clone();
    assert!(m.codebook(DEF).is_none(), "the missing Codebook is lost");
    assert!(m.codebooks.iter().all(|c| c.lost), "{:?}", m.codebooks);
    assert_eq!(m.segment_coverage(), 0, "every Segment held lists of it");
    until_idle(&mut d);
    let m = shard.pin().manifest().clone();
    assert_eq!(
        m.segment_coverage(),
        m.canonical_checkpoint(),
        "rebuilt without a Codebook"
    );
    // A retrain installs a new Codebook and every Segment gets its lists again.
    let version = train_and_install(&h, &shard, &index);
    assert_eq!(version, 2, "versions keep advancing past the lost one");
    until_idle(&mut d);
    assert_lists_of(&shard, version);
    let live = live(&shard, &model);
    let q = &model["doc-0003"];
    assert_eq!(search(&shard, &index, q, 5).hits, brute_force(&live, q, 5));
}

#[test]
fn training_waits_its_turn_for_the_pool_instead_of_backing_off() {
    let mut c = vector_config(8, 8, 8);
    // Training waits up to one backoff for its turn.
    c.projection.backoff_interval = std::time::Duration::from_secs(2);
    c.validate().unwrap();
    let h = harness_with(c);
    let (shard, _) = small_shard(&h, 200);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    let budget = thoth_engine::config::Pool::IndexBuild.budget_bytes(&h.config);
    let pool = shard.index_build_pool();
    let held = pool.try_reserve(budget).unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(200));
        drop(held);
    });
    let cb = index
        .train(&shard, &pool)
        .expect("trains once the holder releases");
    assert_eq!(cb.version(), 1);
    release.join().unwrap();
}

/// A lagging step's other build thread gives its share back between Packs to a queued
/// training, so the training runs before the step ends (thoth-ng-gz4: a training waited out
/// whole steps, 9-32 backoffs per Codebook at 1M).
#[test]
fn a_lagging_step_gives_a_share_back_between_packs_to_a_queued_training() {
    let mut c = vector_config(64, 8, 8);
    c.memory.engine_budget_bytes = 2 << 30;
    c.memory.index_build_workers = 4;
    c.cpu.max_indexing_cores = 2;
    c.projection.backoff_interval = std::time::Duration::from_secs(30);
    c.validate().unwrap();
    let worker = c.memory.index_build_worker_bytes;
    let h = harness_with(c);
    let (shard, _) = small_shard(&h, 400);
    let packs = shard.packs();
    assert!((3..=8).contains(&packs.len()), "{} Packs", packs.len());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let pool = shard.index_build_pool();
    // Two of the four shares held elsewhere: the step takes the other two.
    let _held = pool.try_reserve(2 * worker).unwrap();
    let (b, entered, release) = BlockingBuilder::new();
    let mut d = Deriver::new(&shard, pool.clone(), vec![b], h.config.clone()).unwrap();
    std::thread::scope(|s| {
        let step = s.spawn(|| d.step());
        entered.recv().unwrap();
        entered.recv().unwrap(); // both threads mid-build, the pool full
        let training = s.spawn(|| index.train(&shard, &pool));
        eventually("the training queues", || pool.waiting() == 1);
        release.send(()).unwrap();
        release.send(()).unwrap();
        // The step's own thread blocks in its next Pack; the other gave its share back.
        eventually("the training ends", || training.is_finished());
        assert_eq!(training.join().unwrap().expect("trains").version(), 1);
        assert!(!step.is_finished(), "the step ended before the training");
        drop(release);
        let built = step.join().unwrap().unwrap();
        assert_eq!(
            built,
            Step::Built {
                first_seq: packs[0].first_seq,
                last_seq: packs[packs.len() - 1].last_seq,
            },
            "every Pack built in the one step"
        );
    });
    let m = shard.pin().manifest().clone();
    for (s, p) in m.segments.iter().zip(&packs) {
        assert_eq!((s.first_seq, s.last_seq), (p.first_seq, p.last_seq));
    }
    assert_eq!(m.segments.len(), packs.len());
}

/// A Shard whose one Segment holds 1,200 vectors and lists of v1, then a v2 installed, so the
/// next step refreshes it in batches of about 255 vectors (an eighth of an 8 MiB share), on
/// `cores` indexing cores and 4 worker shares, the Deriver on the Engine's pool. Its builder
/// holds the refresh at each Put of `at` once armed ([`Held`]). The pool has 10 shares, so it
/// holds one beside an oversized record (ds2.70); the last item holds 6 of them.
fn refresh_ready(
    cores: u32,
    at: &[u32],
) -> (
    Harness,
    Telemetry,
    Shard,
    VectorIndex,
    Arc<Held>,
    Deriver,
    Reservation,
) {
    let mut c = vector_config(64, 8, 8);
    c.log.seal_size_bytes = 8 << 20;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.memory.index_build_worker_bytes = 8 << 20;
    c.memory.index_build_workers = 10;
    c.memory.engine_budget_bytes = 2 << 30;
    c.cpu.max_indexing_cores = cores;
    c.vector.training_sample_vectors = 256;
    c.projection.backoff_interval = std::time::Duration::from_secs(30);
    c.validate().unwrap();
    let h = harness_with(c);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let spare = (shard.index_build_pool().try_reserve(6 * (8 << 20))).unwrap();
    let docs: Vec<(String, Vec<f32>)> = clustered(&mut Rng(7), 1200, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    ingest_in(&h, &shard, &docs, 100);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let held = Arc::new(Held::new(index.clone(), at));
    let builder: Arc<dyn SegmentIndexBuilder> = held.clone();
    let pool = shard.index_build_pool();
    let mut d = Deriver::new(&shard, pool, vec![builder], h.config.clone()).unwrap();
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    assert_eq!(shard.pin().manifest().segments.len(), 1);
    assert_lists_of(&shard, 1);
    assert_eq!(train_and_install(&h, &shard, &index), 2);
    held.armed.store(true, std::sync::atomic::Ordering::Relaxed);
    (h, telemetry, shard, index, held, d, spare)
}

/// The vector index's builder, whose builds tell `entered` and wait for `release` at each
/// ordinal of `at` once `armed`.
struct Held {
    index: VectorIndex,
    at: Vec<u32>,
    armed: std::sync::atomic::AtomicBool,
    entered: std::sync::Mutex<std::sync::mpsc::Sender<()>>,
    entered_rx: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    release: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release_rx: Arc<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>,
}

impl Held {
    fn new(index: VectorIndex, at: &[u32]) -> Self {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        Self {
            index,
            at: at.to_vec(),
            armed: Default::default(),
            entered: entered.into(),
            entered_rx: entered_rx.into(),
            release: Some(release).into(),
            release_rx: Arc::new(release_rx.into()),
        }
    }

    /// Waits until the build is held.
    fn entered(&self) {
        let wait = std::time::Duration::from_secs(30);
        self.entered_rx.lock().unwrap().recv_timeout(wait).unwrap();
    }

    /// Lets the held build go on, to the next ordinal of `at`.
    fn release(&self) {
        let release = self.release.lock().unwrap();
        release.as_ref().unwrap().send(()).unwrap();
    }

    /// Lets every build go on to its end.
    fn release_all(&self) {
        self.release.lock().unwrap().take();
    }
}

/// Lets every held build go on once dropped, so a failed assertion leaves none waiting.
struct Go<'a>(&'a Held);

impl Drop for Go<'_> {
    fn drop(&mut self) {
        self.0.release_all();
    }
}

struct HeldBuild {
    inner: Box<dyn SegmentIndexBuild>,
    at: Vec<u32>,
    entered: std::sync::mpsc::Sender<()>,
    release: Arc<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>,
}

impl SegmentIndexBuild for HeldBuild {
    fn add(&mut self, ordinal: u32, key: DocKey, put: &Put) -> Result<(), IndexBuildError> {
        if self.at.contains(&ordinal) {
            let _ = self.entered.send(());
            let _ = self.release.lock().unwrap().recv();
        }
        self.inner.add(ordinal, key, put)
    }

    fn finish(self: Box<Self>, out: &mut IndexOutput<'_>) -> Result<(), IndexBuildError> {
        self.inner.finish(out)
    }
}

impl SegmentIndexBuilder for Held {
    fn definition_id(&self) -> u64 {
        self.index.definition_id()
    }

    fn input(&self) -> BuildInput {
        SegmentIndexBuilder::input(&self.index)
    }

    fn is_stale(&self, i: Option<&SegmentIndex>) -> bool {
        self.index.is_stale(i)
    }

    fn begin(&self, segment: &SegmentBuild) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
        let inner = self.index.begin(segment)?;
        if !self.armed.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(inner);
        }
        Ok(Box::new(HeldBuild {
            inner,
            at: self.at.clone(),
            entered: self.entered.lock().unwrap().clone(),
            release: Arc::clone(&self.release_rx),
        }))
    }
}

/// Indexing cores in use, Engine-wide.
fn indexing_cores(telemetry: &Telemetry) -> f64 {
    let s = telemetry.snapshot();
    s.gauge(CORES_IN_USE, &[("work", "indexing")])
        .unwrap_or(0.0)
}

/// Every Segment's index files, in Segment order.
fn index_bytes(h: &Harness, shard: &Shard) -> Vec<Vec<u8>> {
    let pin = shard.pin();
    let files = (pin.manifest().segments.iter())
        .flat_map(|s| s.indexes.iter().flat_map(|i| i.files.clone()));
    files
        .map(|f| std::fs::read(h.root.join(f)).unwrap())
        .collect()
}

/// A refresh places its vectors on threads beyond its own, each holding an indexing core and its
/// run's bytes of the pool from batch to batch (leaving the steps a share), and gives them all
/// back once a training queues on the pool, as a lagging step's build threads do between Packs.
/// Before, it placed each batch on the cores free at that moment, which under ingest the
/// builds' threads held, and rebuilt a 2.5M-key Segment on one thread in 240 s (thoth-ng-r10).
#[test]
fn a_refresh_places_on_held_cores_and_shares_and_gives_them_to_a_queued_training() {
    let (h, telemetry, shard, index, held, mut d, spare) = refresh_ready(4, &[300, 600]);
    let pool = shard.index_build_pool();
    let share = h.config.memory.index_build_worker_bytes;
    let spare_bytes = 6 * share;
    std::thread::scope(|s| {
        let step = s.spawn(|| d.step());
        let _go = Go(&held);
        // A batch placed. The step's thread, core and share, and two placing threads, each
        // with a core and what its run holds from the pool.
        held.entered();
        assert_eq!(indexing_cores(&telemetry), 3.0);
        let held_bytes = telemetry.snapshot().pool_bytes(Pool::IndexBuild).unwrap() - spare_bytes;
        assert!(held_bytes > share, "{held_bytes} B held");
        // Held so that a training fits only once the helpers' bytes are back.
        let helpers = held_bytes - share;
        let budget = Pool::IndexBuild.budget_bytes(&h.config) - spare_bytes;
        let rest = (pool.try_reserve(budget - held_bytes - (share - helpers)))
            .expect("all but a share less the helpers' bytes is free");
        assert!(pool.try_reserve(share).is_none(), "no share is free");
        let training = s.spawn(|| index.train(&shard, &pool));
        eventually("the training queues", || pool.waiting() == 1);
        held.release();
        held.entered(); // the next batch placed, the helpers gone
        eventually("the training ends", || training.is_finished());
        assert_eq!(training.join().unwrap().expect("trains").version(), 3);
        assert!(!step.is_finished(), "the refresh ended before the training");
        assert_eq!(
            indexing_cores(&telemetry),
            1.0,
            "the helpers' cores went back"
        );
        drop(rest);
        held.release_all();
        let refreshed = step.join().unwrap().unwrap();
        assert!(matches!(refreshed, Step::Refreshed { .. }), "{refreshed:?}");
    });
    drop(spare);
    assert_eq!(indexing_cores(&telemetry), 0.0);
    assert_eq!(telemetry.snapshot().pool_bytes(Pool::IndexBuild), Some(0));
    assert_lists_of(&shard, 2);
}

/// A refresh writes the same lists on its own thread alone as with its helpers and every free
/// core.
#[test]
fn a_refresh_writes_the_same_lists_whatever_its_threads() {
    let refreshed = |cores| {
        let (h, telemetry, shard, _index, held, mut d, _spare) = refresh_ready(cores, &[]);
        held.release_all();
        let cb = shard.pin().manifest().codebook(DEF).unwrap().crc32c;
        let steps = until_idle(&mut d);
        assert!(matches!(steps[..], [Step::Refreshed { .. }]), "{steps:?}");
        assert_lists_of(&shard, 2);
        assert_eq!(indexing_cores(&telemetry), 0.0);
        (cb, index_bytes(&h, &shard))
    };
    let (cb, one) = refreshed(1);
    for cores in [2, 8] {
        let (c, several) = refreshed(cores);
        assert_eq!(c, cb, "the same Codebook at {cores} cores");
        assert!(several == one, "{cores} cores");
    }
}

/// Pausing a worker whose refresh holds placing threads returns once the refresh ends, every
/// core and share back, and dropping it is as prompt.
#[test]
fn pausing_a_refresh_with_placing_threads_gives_back_every_core_and_share() {
    let (h, telemetry, shard, _index, held, d, spare) = refresh_ready(4, &[300]);
    let worker = Arc::new(thoth_engine::derived::DerivedWorker::start(d, &h.config));
    let go = Go(&held);
    held.entered();
    assert_eq!(
        indexing_cores(&telemetry),
        3.0,
        "the refresh's threads hold cores"
    );
    let w = Arc::clone(&worker);
    let pause = std::thread::spawn(move || w.pause());
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(!pause.is_finished(), "pause returned while a refresh ran");
    drop(go);
    join_within(pause, "pause returns once the refresh ends");
    assert_lists_of(&shard, 2);
    drop(spare);
    assert_eq!(indexing_cores(&telemetry), 0.0);
    assert_eq!(telemetry.snapshot().pool_bytes(Pool::IndexBuild), Some(0));
    let dropped = std::thread::spawn(move || drop(worker));
    join_within(dropped, "the worker drops at once");
}

/// Before the Deriver's first build, training samples the sealed Packs' Puts, so the first
/// Codebook need not wait for a Segment and every build after its install has lists
/// (thoth-ng-bfc).
#[test]
fn the_first_codebook_trains_from_the_sealed_packs_before_any_segment_is_built() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    assert!(shard.pin().manifest().segments.is_empty());
    assert_eq!(train_and_install(&h, &shard, &index), 1);
    until_idle(&mut deriver(&h, &shard, &index));
    assert_lists_of(&shard, 1);
    let live = live(&shard, &model);
    let q = &model["doc-0003"];
    let found = search(&shard, &index, q, 5);
    assert_eq!(found.exact_segments, 0);
    assert_eq!(found.hits, brute_force(&live, q, 5));
}

/// A Segment without lists is refreshed before one holding lists of an older Codebook: ANN
/// searches scan the first exactly but probe the second (thoth-ng-bfc).
#[test]
fn missing_lists_are_rebuilt_before_lists_of_an_older_codebook() {
    let h = harness_with(vector_config(64, 8, 8));
    let (shard, _) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    assert!(shard.pin().manifest().segments.len() > 2);
    train_and_install(&h, &shard, &index);
    let Step::Refreshed {
        segment_id: first, ..
    } = d.step().unwrap()
    else {
        panic!("a refresh");
    };
    train_and_install(&h, &shard, &index);
    for _ in 1..shard.pin().manifest().segments.len() {
        let Step::Refreshed { segment_id, .. } = d.step().unwrap() else {
            panic!("a refresh");
        };
        assert_ne!(segment_id, first, "missing lists go first");
    }
    until_idle(&mut d);
    assert_lists_of(&shard, 2);
}

/// Rerank reads each candidate's frame alone where its block is not cached, on the caller and
/// the Engine's rerank readers (`cpu.rerank_readers`), and answers exactly as block reads do:
/// from a cold cache, from the frames it cached, from blocks a block read cached, and with the first
/// Pack compacted into a blocked one (read whole, as before), at 1, 3 and 16 readers. A cold
/// search reads about a frame per candidate: the 120 candidates' blocks would be every Pack's
/// bytes.
#[test]
fn rerank_reads_only_each_candidates_frame_in_parallel_and_answers_as_block_reads_do() {
    let mut h = harness_with(vector_config(8, 8, 2));
    let docs: BTreeMap<String, Vec<f32>> = clustered(&mut Rng(7), 400, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    let shard = h.open_real();
    ingest(&h, &shard, &docs.clone().into_iter().collect::<Vec<_>>());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    drop(d);
    let live = live(&shard, &docs);
    let first = shard.packs()[0].pack_id;
    drop((index, shard));
    let queries = clustered(&mut Rng(8), 4, 8, 0.4);
    let fs = Arc::new(ReadCountingFs::default());
    let packs = h.segments();
    let mut want = None;
    for compacted in [false, true] {
        if compacted {
            let shard = h.open_real();
            flush_for_compaction(&shard, &h.config);
            shard.compact_packs(&[first]).unwrap();
            assert_ne!(shard.packs()[0].pack_id, first);
        }
        for readers in [1, 3, 16] {
            h.config.cpu.rerank_readers = readers;
            let at = format!("{readers} readers, compacted {compacted}");
            let run = |shard: &Shard, queries: &[Vec<f32>]| {
                let index = VectorIndex::open(shard, vdef(DEF, VEC), &h.config).unwrap();
                let view = shard.search_view();
                let hits: Vec<_> = queries
                    .iter()
                    .map(|q| index.search(&view, q, 10).unwrap())
                    .collect();
                hits
            };
            let shard = h.open(fs.clone());
            let before = fs.bytes_read_under(&packs);
            let reads = [fs.reads("pack"), fs.reads("dir")];
            let mut cold = run(&shard, &queries[..1]);
            let one = fs.bytes_read_under(&packs) - before;
            if !compacted {
                // About 4.2 KiB per frame, where the blocks are 64 KiB.
                assert!(one < 120 * 6 * 1024, "{one} bytes, {at}");
                // Two reads per candidate, its block's frame table then the frame (F12), where
                // a header walk took one per frame before it. On top: each Pack's header and its
                // `.dir`'s header, trailer and index, by every thread missing them at once.
                let n = fs.reads("pack") + fs.reads("dir") - reads[0] - reads[1];
                let loads = 4 * (readers as u64 + 1) * shard.packs().len() as u64;
                assert!(n <= 2 * 120 + loads, "{n} reads, {at}");
            }
            cold.extend(run(&shard, &queries[1..]));
            let read = fs.bytes_read_under(&packs) - before;
            assert_eq!(run(&shard, &queries), cold, "{at}: from the frames cached");
            assert_eq!(fs.bytes_read_under(&packs) - before, read, "{at}: cached");
            drop(shard);
            let shard = h.open(fs.clone());
            // A latest view's currency check reads each Put's whole block (gets read frames).
            let view = shard.search_view_latest();
            for (key, _) in &live {
                assert!(view.is_current(*key).unwrap());
            }
            drop(view);
            let before = fs.bytes_read_under(&packs);
            assert_eq!(run(&shard, &queries), cold, "{at}: from the blocks cached");
            assert_eq!(fs.bytes_read_under(&packs), before, "{at}: blocks cached");
            assert_eq!(want.get_or_insert_with(|| cold.clone()), &cold, "{at}");
        }
    }
    for (q, hits) in queries.iter().zip(want.unwrap()) {
        assert_eq!(hits.hits.len(), 10);
        for (key, dist) in &hits.hits {
            let v = &live.iter().find(|(k, _)| k == key).unwrap().1;
            assert!((dist - l2_squared(q, v)).abs() <= 1e-4 * dist.max(1.0));
        }
    }
}

/// thoth-ng-cge: a training sample's reads cache nothing, so a retrain does not replace the
/// block cache: training twice at one version reads the Packs' bytes again, and trains the
/// same Codebook.
#[test]
fn a_training_sample_is_read_without_caching_its_frames() {
    let mut c = vector_config(8, 8, 2);
    // Each reader missing a frame table at once reads it too, inflating the first pass (by
    // ~12 KB a reader here), not the frames reread.
    c.cpu.rerank_readers = 3;
    let h = harness_with(c);
    let (shard, _) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    drop((d, index, shard));
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let packs = h.segments();
    let train = || {
        let before = fs.bytes_read_under(&packs);
        let cb = index
            .train(&shard, &IndexBuildPool::new(&h.config))
            .unwrap();
        (cb, fs.bytes_read_under(&packs) - before)
    };
    let (first, read) = train();
    let (again, reread) = train();
    assert_eq!(again, first, "the same sample at the same version");
    assert!(read > 0);
    // The second reads every frame again; only the frame tables were cached.
    assert!(
        reread * 10 >= read * 9,
        "{reread} of {read} bytes read again"
    );
}

/// thoth-ng-8x1c: a rerank whose candidates' rows are more than `vector.rerank_cache_fraction`
/// of the block cache caches none of its frames: the cache's bytes are unchanged and a repeat
/// reads the Packs again. One within it caches them, and a repeat reads nothing. The answers
/// are the same with the default fraction, which caches both.
#[test]
fn a_rerank_past_its_share_of_the_block_cache_caches_none_of_its_frames() {
    let mut h = harness_with(vector_config(8, 8, 8));
    let (shard, _) = small_shard(&h, 400);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    drop((d, index, shard));
    let q = clustered(&mut Rng(8), 1, 8, 0.4).remove(0);
    let packs = h.segments();
    let default = h.config.vector.rerank_cache_fraction;
    // Every list probed: top_k 1 reranks 32 candidates, top_k 10 reranks 320, of 2 KiB rows.
    let share = 64.0 * 2048.0 / h.config.memory.block_cache_bytes as f64;
    let mut answers = Vec::new();
    for fraction in [default, share] {
        h.config.vector.rerank_cache_fraction = fraction;
        let telemetry = Telemetry::new();
        let fs = Arc::new(ReadCountingFs::default());
        let shard = telemetry.in_scope(|| h.open(fs.clone()));
        let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        let cached = || telemetry.snapshot().pool_bytes(Pool::BlockCache).unwrap();
        // Its Pack bytes read, and the block cache's bytes it added.
        let run = |k: usize| {
            let (read, held) = (fs.bytes_read_under(&packs), cached());
            let hits = index.search(&shard.search_view(), &q, k).unwrap();
            (hits, fs.bytes_read_under(&packs) - read, cached() - held)
        };
        let (small, read, added) = run(1);
        assert_eq!(small.hits.len(), 1);
        assert!(read > 0 && added > 0, "{fraction}: the frames were cached");
        assert_eq!(
            run(1).1,
            0,
            "{fraction}: a repeat reads them from the cache"
        );
        let (large, read, added) = run(10);
        assert_eq!(large.hits.len(), 10);
        assert!(read > 0, "{fraction}");
        let (again, reread, _) = run(10);
        assert_eq!(again, large, "{fraction}");
        if fraction == default {
            assert!(added > 0, "the frames were cached");
            assert_eq!(reread, 0, "a repeat reads them from the cache");
        } else {
            assert_eq!(added, 0, "nothing was cached");
            assert!(
                reread * 10 >= read * 9,
                "{reread} of {read} bytes read again"
            );
        }
        answers.push((small, large));
    }
    assert_eq!(answers[0], answers[1], "the same answers, cached or not");
}

/// The frame table cache (`memory.frame_table_cache_bytes`) admits a Pack's tables only into
/// free room, evicting nothing. A pool that holds every Pack's tables converges to one read per
/// candidate; one that holds about one Pack's keeps what it admitted, and its other misses read
/// their block's table then the frame, two reads; one too small for any is never used. Answers
/// agree.
#[test]
fn cached_frame_tables_leave_one_read_per_candidate() {
    use thoth_engine::config::Pool;
    let docs: Vec<(String, Vec<f32>)> = clustered(&mut Rng(7), 400, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    let queries = clustered(&mut Rng(8), 3, 8, 0.4);
    let mut answers = Vec::new();
    for pool in ["all", "one", "none"] {
        let mut c = vector_config(8, 8, 2);
        // About 30 Puts per block, so two searches share blocks.
        (c.pack.block_target_min_bytes, c.pack.block_target_max_bytes) = (64 << 10, 256 << 10);
        c.validate().unwrap();
        let mut h = harness_with(c);
        let shard = h.open_real();
        ingest(&h, &shard, &docs);
        let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        let mut d = deriver(&h, &shard, &index);
        until_idle(&mut d);
        train_and_install(&h, &shard, &index);
        until_idle(&mut d);
        drop((d, index, shard));
        // Each Pack's tables: 12 B per Put and the entry's flat charge, rounded up.
        let charges: Vec<u64> = std::fs::read_dir(h.segments())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "dir"))
            .map(|p| {
                let dir = thoth_format::BlockDirectory::decode(&std::fs::read(p).unwrap());
                let puts = dir.unwrap().entries.last().map_or(0, |e| e.frames_end);
                12 * u64::from(puts) + 1024
            })
            .collect();
        let max = *charges.iter().max().unwrap();
        assert!(2 * max < charges.iter().sum(), "{charges:?}");
        h.config.memory.frame_table_cache_bytes = match pool {
            "all" => 16 << 20,
            "one" => max + 64,
            _ => 1,
        };
        let telemetry = Telemetry::new();
        let fs = Arc::new(ReadCountingFs::default());
        let shard = telemetry.in_scope(|| h.open(fs.clone()));
        let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
        let cached = || {
            telemetry
                .snapshot()
                .pool_bytes(Pool::FrameTableCache)
                .unwrap()
        };
        let mut hits = vec![index.search(&shard.search_view(), &queries[0], 10).unwrap()];
        let mut held = cached();
        for q in &queries[1..] {
            let reads = [fs.reads("pack"), fs.reads("dir")];
            hits.push(index.search(&shard.search_view(), q, 10).unwrap());
            let (frames, tables) = (fs.reads("pack") - reads[0], fs.reads("dir") - reads[1]);
            // At most one table read (the block's, or the Pack's when admitted) per frame read.
            assert!(
                tables <= frames,
                "{pool}: {tables} table reads, {frames} frames"
            );
            match pool {
                "all" => assert!(tables <= charges.len() as u64, "{pool}: {tables}"),
                "none" => assert_eq!(tables, frames, "{pool}"),
                _ => {}
            }
            let now = cached();
            assert!(now >= held, "{pool}: a cached Pack's tables were evicted");
            assert!(now <= h.config.memory.frame_table_cache_bytes);
            held = now;
        }
        if pool == "one" {
            assert!(held > 0, "a Pack's tables were admitted");
        }
        answers.push(hits);
    }
    assert!(answers.windows(2).all(|w| w[0] == w[1]));
}

/// A view pinned before a compaction reranks candidates in its inputs from disk, never through
/// the read caches (CC8): the same answer, the caches' bytes unchanged, and GC leaves no handle
/// on the deleted input.
#[test]
fn an_old_view_reranks_compacted_inputs_without_caching_them() {
    use thoth_engine::config::Pool;
    let telemetry = Telemetry::new();
    let h = harness_with(vector_config(8, 8, 2));
    let fs = Arc::new(ReadCountingFs::default());
    let shard = telemetry.in_scope(|| h.open(fs.clone()));
    let docs: Vec<(String, Vec<f32>)> = clustered(&mut Rng(7), 400, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    ingest(&h, &shard, &docs);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    flush_for_compaction(&shard, &h.config);
    let input = shard.packs()[0].clone();
    let live = live(&shard, &docs.into_iter().collect());
    let (key, q) = live
        .iter()
        .find(|(k, _)| k.put_seq <= input.last_seq)
        .unwrap();
    let view = shard.search_view();
    let before = index.search(&view, q, 10).unwrap();
    assert_eq!(before.hits[0].0, *key, "a candidate in the input");
    shard.compact_packs(&[input.pack_id]).unwrap();
    let pools = || {
        let snap = telemetry.snapshot();
        [Pool::BlockCache, Pool::BlockDirCache].map(|p| snap.pool_bytes(p).unwrap())
    };
    let cached = pools();
    assert_eq!(index.search(&view, q, 10).unwrap(), before);
    assert_eq!(pools(), cached, "the input was not cached again");
    let now = index.search(&shard.search_view(), q, 10).unwrap();
    assert_eq!(now.hits, before.hits, "the output holds the same Puts");
    drop(view);
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    let path = h.segments().join(format!("doc-{:06}.pack", input.pack_id));
    assert!(!path.exists(), "GC kept the input");
    assert_eq!(
        fs.open_handles_at(&path),
        0,
        "a handle keeps the input open"
    );
}

/// Rerank reads each candidate's raw vector from its Pack, through the block cache: no
/// raw-vector Projection is written. A repeated search reads no Pack bytes again (the frames
/// are cached), and a Pack changed on disk fails the search as corrupt: whichever frame rerank
/// reads fails its CRC, and the block read it falls back to fails too.
#[test]
fn rerank_reads_each_candidates_vector_from_its_pack_and_checks_it() {
    let h = harness_with(vector_config(8, 8, 2));
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let docs: BTreeMap<String, Vec<f32>> = clustered(&mut Rng(7), 400, 8, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:04}"), v))
        .collect();
    ingest(&h, &shard, &docs.clone().into_iter().collect::<Vec<_>>());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    drop(d);
    assert!(!h.root.join("derived/vectors").exists());
    let live = live(&shard, &docs);
    drop((index, shard));
    let q = clustered(&mut Rng(8), 1, 8, 0.4).remove(0);

    // Reopened, so the block cache is empty.
    let shard = h.open(fs.clone());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let packs = h.segments();
    let (before, pack_reads) = (fs.bytes_read_under(&packs), fs.reads("pack"));
    let hits = index.search(&shard.search_view(), &q, 10).unwrap();
    let frame_reads = fs.reads("pack") - pack_reads;
    assert_eq!((hits.hits.len(), hits.exact_segments), (10, 0));
    // Every distance is exact: reranked against the vector the Pack holds.
    for (key, dist) in &hits.hits {
        let v = &live.iter().find(|(k, _)| k == key).unwrap().1;
        let want = l2_squared(&q, v);
        assert!((dist - want).abs() <= 1e-4 * want.max(1.0), "{key:?}");
    }
    let first = fs.bytes_read_under(&packs) - before;
    assert!(first > 0, "the candidates' blocks are read from the Packs");
    let again = index.search(&shard.search_view(), &q, 10).unwrap();
    assert_eq!(again, hits);
    assert_eq!(fs.bytes_read_under(&packs) - before, first, "cached blocks");
    drop((index, shard));

    // Every frame table damaged: each frame read falls back to its whole block, which answers
    // alike.
    for e in std::fs::read_dir(&packs).unwrap() {
        let path = e.unwrap().path();
        if path.extension().is_some_and(|x| x == "dir") {
            let mut b = std::fs::read(&path).unwrap();
            let dir = thoth_format::BlockDirectory::decode(&b).unwrap();
            for i in 0..dir.entries.len() {
                let (at, n) = dir.frames_at(i);
                b[at as usize + n / 2] ^= 1;
            }
            std::fs::write(&path, &b).unwrap();
        }
    }
    let shard = h.open(fs.clone());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let pack_reads = fs.reads("pack");
    assert_eq!(index.search(&shard.search_view(), &q, 10).unwrap(), hits);
    // A block read takes two (its first frame's header, then the block), a frame read one.
    let block_reads = fs.reads("pack") - pack_reads;
    assert!(
        block_reads > frame_reads * 3 / 2,
        "{block_reads} Pack reads, {frame_reads} reading frames: whole blocks, not frames"
    );
    drop((index, shard));

    // Every 64th byte of every Pack past its header changed: whichever block rerank reads
    // fails its CRC.
    let shard = h.open(fs.clone());
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    for e in std::fs::read_dir(&packs).unwrap() {
        let path = e.unwrap().path();
        if path.extension().is_some_and(|x| x == "pack") {
            let mut b = std::fs::read(&path).unwrap();
            for at in (FileHeader::LEN..b.len().saturating_sub(256)).step_by(64) {
                b[at] ^= 1;
            }
            std::fs::write(&path, &b).unwrap();
        }
    }
    match index.search(&shard.search_view(), &q, 10) {
        Err(VectorError::Log(LogError::Corrupt { .. })) => {}
        other => panic!("{other:?}"),
    }
}

/// Repeated ANN searches over many Packs: bytes read per search, from the Packs (rerank) and
/// the lists, and searches per second. `cargo test --release -p thoth-engine --test vector --
/// --ignored --nocapture ann_search_read_bench`; `BENCH_DOCS` overrides.
#[test]
#[ignore]
fn ann_search_read_bench() {
    let env = |k: &str, default: usize| std::env::var(k).map_or(default, |v| v.parse().unwrap());
    let n = env("BENCH_DOCS", 16_384);
    let mut c = vector_config(8, 64, 8);
    c.log.seal_size_bytes = 4 * 1024 * 1024;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.projection.chunk_bytes = 1024 * 1024;
    c.validate().unwrap();
    let h = harness_with(c);
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let docs: Vec<(String, Vec<f32>)> = clustered(&mut Rng(11), n, 64, 0.4)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:06}"), v))
        .collect();
    ingest_in(&h, &shard, &docs, 64);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    let packs = shard.pin().manifest().packs.len();
    let queries = clustered(&mut Rng(12), 200, 64, 0.4);
    let view = shard.search_view_latest();
    let dirs = [h.segments(), h.root.join("indexes")];
    let read = || dirs.each_ref().map(|d| fs.bytes_read_under(d));
    for q in &queries[..20] {
        index.search(&view, q, 10).unwrap();
    }
    let (before, since) = (read(), std::time::Instant::now());
    for q in &queries {
        let hits = index.search(&view, q, 10).unwrap();
        assert_eq!((hits.hits.len(), hits.exact_segments), (10, 0));
    }
    let secs = since.elapsed().as_secs_f64();
    let after = read();
    let per = |i: usize| (after[i] - before[i]) / queries.len() as u64;
    println!(
        "{n} docs, {packs} Packs: {:.0} searches/s, per search {} B of Packs and {} B \
         of lists",
        queries.len() as f64 / secs,
        per(0),
        per(1)
    );
}

/// An exact scan's cost per Put (thoth-ng-e6m): `EXACT_PUTS` (200,000) Puts of a 1024-dim
/// vector and a ~1 KiB payload in one list-less pass, every block cached, on the caller and one
/// reader; then a frame's CRC and decode alone and an `is_current` per call. `cargo test
/// --release -p thoth-engine --test vector -- --ignored --nocapture exact_scan_bench`.
#[test]
#[ignore]
fn exact_scan_bench() {
    let n: usize = std::env::var("EXACT_PUTS").map_or(200_000, |v| v.parse().unwrap());
    let mut c = vector_config(64, 8, 8);
    c.log.seal_size_bytes = 64 << 20;
    c.pack.block_target_min_bytes = 64 << 10;
    c.pack.block_target_max_bytes = 256 << 10;
    c.memory.block_cache_bytes = 2 << 30;
    c.cpu.rerank_readers = 1;
    let h = harness_with(c);
    let shard = h.open_real();
    let mut rng = Rng(7);
    let put = |j: usize, v: Vec<f32>| Put {
        pk: format!("doc-{j:07}").into_bytes(),
        vectors: vec![InlineVector::f32(VEC, v)],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[(1, Value::Bytes(vec![j as u8; 1000]))]),
    };
    let mut queries = Vec::new();
    for i in (0..n).step_by(500) {
        let batch = (i..(i + 500).min(n))
            .map(|j| {
                let v: Vec<f32> = (0..DIMS).map(|_| rng.unit()).collect();
                if j % 20_000 == 0 {
                    queries.push(v.clone());
                }
                RecordBody::Put(put(j, v))
            })
            .collect();
        append(&shard, &format!("op-{i}"), batch).unwrap();
    }
    seal_now(&h, &shard);
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    let segments = shard.pin().manifest().segments.len() as u32;
    search(&shard, &index, &queries[0], 10);
    // The fastest of three rounds over the queries: the host is shared.
    let scan = (0..3)
        .map(|_| {
            let t = std::time::Instant::now();
            for q in &queries {
                assert_eq!(search(&shard, &index, q, 10).exact_segments, segments);
            }
            t.elapsed().as_nanos() as f64 / (queries.len() * n) as f64
        })
        .fold(f64::MAX, f64::min);

    let frames: Vec<Vec<u8>> = (0..10_000)
        .map(|j| {
            let mut f = Vec::new();
            let v = (0..DIMS).map(|_| rng.unit()).collect();
            thoth_format::LogRecord {
                seq: j as u64 + 1,
                body: RecordBody::Put(put(j, v)),
            }
            .encode(&mut f)
            .unwrap();
            f
        })
        .collect();
    let per = |f: &dyn Fn(&[u8]) -> usize| {
        let t = std::time::Instant::now();
        let sum: usize = (0..5).flat_map(|_| &frames).map(|b| f(b)).sum();
        assert!(sum > 0);
        t.elapsed().as_nanos() as f64 / (5 * frames.len()) as f64
    };
    let crc = per(&|b| crc32c::crc32c(&b[12..]) as usize | 1);
    let decode = per(&|b| thoth_format::LogRecord::decode(b).unwrap().1);
    // Widened into a reused vector, as the scan does.
    let scratch = std::cell::RefCell::new(Vec::new());
    // Then its row widened, as rerank and builds read a decoded Put (thoth-ng-qqr9).
    let decode_row = per(
        &|b| match thoth_format::LogRecord::decode(b).unwrap().0.body {
            RecordBody::Put(p) => {
                let mut v = scratch.borrow_mut();
                p.vectors[0].widen_row_into(0, &mut v);
                std::hint::black_box(&v).len()
            }
            _ => unreachable!(),
        },
    );
    let in_place = per(&|b| {
        let (_, put) = thoth_format::PutRef::decode(b).unwrap().unwrap();
        let mut v = scratch.borrow_mut();
        put.vectors().next().unwrap().widen_into(&mut v);
        std::hint::black_box(&v).len()
    });
    let view = shard.search_view_latest();
    let keys: Vec<DocKey> = (0..n)
        .step_by(20)
        .map(|j| {
            shard
                .get(format!("doc-{j:07}").as_bytes())
                .unwrap()
                .unwrap()
                .doc_key
        })
        .collect();
    let t = std::time::Instant::now();
    assert!(keys.iter().all(|k| view.is_current(*k).unwrap()));
    let current = t.elapsed().as_nanos() as f64 / keys.len() as f64;
    println!(
        "{n} Puts, {segments} Segments: exact scan {scan:.0} ns per Put (2 threads); per frame \
         alone: CRC {crc:.0} ns, LogRecord::decode {decode:.0} ns, and its row widened \
         {decode_row:.0} ns, PutRef::decode and widen {in_place:.0} ns; is_current {current:.0} \
         ns a call"
    );
}

/// Applies `mutations` to a Shard with a Replication group, as its group's next committed entry.
fn apply(shard: &Shard, index: &mut u64, mutations: Vec<RecordBody>) {
    *index += 1;
    let (at, retention) = (1_000, 3_600_000);
    let batch = shard.prepare_replicated(format!("op-{index}").into(), mutations, at, retention);
    let committed = thoth_engine::log::CommittedBatch {
        entry: thoth_format::EntryId {
            primary_term: 1,
            index: *index,
        },
        proposed_at_ms: at,
        op_id_retention_ms: retention,
        batch: batch.unwrap().0,
    };
    block_on(shard.apply_committed(committed)).unwrap();
}

/// Checks that each file `shard`'s manifest names is recorded in it at the length and CRC32C of
/// its bytes on disk; adds the files to `seen`.
fn check_sums(h: &Harness, shard: &Shard, seen: &mut std::collections::BTreeSet<String>) {
    let pin = shard.pin();
    for (rel, sum) in pin.manifest().file_sums() {
        let bytes = std::fs::read(h.root.join(&rel)).unwrap();
        let want = (bytes.len() as u64, crc32c::crc32c(&bytes));
        assert_eq!(sum, Some(want), "{rel}");
        seen.insert(rel);
    }
}

/// The manifest of a Shard with a Replication group records the length and CRC32C of every file
/// it names, whatever wrote it (INVARIANTS.md RS6): a Pack sealed in place, a frame longer than
/// its largest block in it, and one compacted; Projections built and compacted; Rowsets, text and
/// filter indexes and vector lists built and merged, the lists rebuilt for a later Codebook;
/// Codebooks; visibility runs, consolidated too: every kind of file a manifest names, so one
/// added without its sum fails here. A reopen keeps them. A Shard without a group records none,
/// so its manifest is written as before.
#[test]
fn a_replicated_shard_s_manifest_records_the_length_and_crc_of_every_file_it_names() {
    use common::search::{searcher, NUM, TAG, TITLE};
    use thoth_engine::fs::{kind_of, KINDS};
    use thoth_engine::log::{CompactionOutcome, Engine};
    use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
    let mut config = vector_config(2, 4, 4);
    config.visibility.consolidate_at_runs = 2;
    let h = harness_with(config);
    let open = || {
        let directories = h.root.join("derived").join("directories");
        let engine = Engine::open(&directories, h.config.clone()).unwrap();
        let fs: Arc<dyn Fs> = Arc::new(RealFs);
        (engine.open_replicated_shard(fs, &h.root, IDENTITY, h.clock.clone())).unwrap()
    };
    let shard = open();
    let mut seen = std::collections::BTreeSet::new();
    let (mut entry, mut rng) = (0, Rng(7));
    let index = VectorIndex::open(&shard, vdef(DEF, VEC), &h.config).unwrap();
    let mut builders = searcher(&h, &shard).builders();
    builders.push(Arc::new(index.clone()));
    let pool = IndexBuildPool::new(&h.config);
    let mut d = Deriver::new(&shard, pool, builders, h.config.clone()).unwrap();
    let mut worker = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    let (mut steps, mut consolidated, mut compacted) = (Vec::new(), 0, [0; 2]);
    for round in 0..6 {
        // Each round puts most of the last one's documents again.
        for (i, batch) in clustered(&mut rng, 100, 4, 0.05).chunks(25).enumerate() {
            let pk = |j| format!("pk-{}", round * 3 + i * 25 + j);
            let docs = batch.iter().enumerate().map(|(j, v)| {
                let RecordBody::Put(mut put) = doc(&pk(j), v) else {
                    unreachable!("a Put")
                };
                put.payload = encode_payload(&[
                    (TITLE, Value::Text(format!("title {}", pk(j)))),
                    (TAG, Value::Text(format!("tag-{}", j % 3))),
                    (NUM, Value::Integer(j.into())),
                ]);
                RecordBody::Put(put)
            });
            apply(&shard, &mut entry, docs.collect());
        }
        // Past the largest block, so the seal reads it in pieces.
        let large = vec![round as u8; 600 * 1024];
        apply(&shard, &mut entry, vec![put("pk-large", &large)]);
        seal_now(&h, &shard);
        check_sums(&h, &shard, &mut seen);
        steps.extend(until_idle(&mut d));
        check_sums(&h, &shard, &mut seen);
        if round == 0 {
            train_and_install(&h, &shard, &index);
            check_sums(&h, &shard, &mut seen);
            steps.extend(until_idle(&mut d));
        }
        shard.flush_pk_directory().unwrap();
        loop {
            match worker.step(&shard).unwrap() {
                VisibilityStep::Idle => break,
                step => consolidated += usize::from(step == VisibilityStep::Consolidated),
            }
            check_sums(&h, &shard, &mut seen);
        }
        while let CompactionOutcome::Compacted(_) = shard.compact().unwrap() {
            compacted[0] += 1;
            check_sums(&h, &shard, &mut seen);
        }
        compacted[1] += compact_projections(&shard).len();
        check_sums(&h, &shard, &mut seen);
    }
    let did = |what: fn(&Step) -> bool| steps.iter().any(what);
    assert!(did(|s| matches!(s, Step::Merged { .. })), "{steps:?}");
    assert!(did(|s| matches!(s, Step::Refreshed { .. })), "{steps:?}");
    assert!(consolidated > 0, "no visibility run consolidated");
    assert!(compacted.iter().all(|n| *n > 0), "{compacted:?} compacted");
    // Those no manifest names; a file of a kind not among [`KINDS`] is an "other".
    let unnamed = [
        "log",
        "vector_projection",
        "manifest",
        "text_spill",
        "ivf_spill",
        "other",
    ];
    let named = KINDS.into_iter().filter(|k| !unnamed.contains(k));
    let kinds = seen.iter().map(|f| kind_of(std::path::Path::new(f)));
    let kinds: std::collections::BTreeSet<_> = kinds.collect();
    assert_eq!(kinds, named.collect(), "{seen:?}");
    // The filter indexes' two.
    for file in ["eq", "num"] {
        assert!(seen.iter().any(|f| f.ends_with(file)), "{file}: {seen:?}");
    }
    let kept = shard.pin().manifest().sums.clone();
    drop((d, worker, index, shard));
    let shard = open();
    assert_eq!(shard.pin().manifest().sums, kept);
    check_sums(&h, &shard, &mut seen);

    let alone = harness_with(vector_config(2, 4, 4));
    let shard = alone.open_real();
    ingest(&alone, &shard, &[("pk".into(), vec![1.0; DIMS])]);
    let pin = shard.pin();
    assert!(!pin.manifest().packs.is_empty() && pin.manifest().sums.is_empty());
}

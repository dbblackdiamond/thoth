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
use thoth_engine::derived::{Deriver, IndexBuildPool, SegmentIndexBuilder, Step};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::log::{LogError, Shard};
use thoth_engine::manifest::{CodebookInfo, ManifestDelta, ManifestError, SegmentIndex};
use thoth_engine::vector::{VectorError, VectorIndex};
use thoth_format::{
    encode_payload, l2_squared, DocKey, FileHeader, InlineVector, IvfDirectory, PayloadEncoding,
    Put, RecordBody,
};

const VEC: u16 = DENSE;
const DIMS: usize = 1024;
const DEF: u64 = 77;

/// Seals every 512 KiB (about 120 documents of one 1024-dim vector), merges at `fan_in`.
fn vector_config(fan_in: u32, nlist: u32, nprobe: u32) -> EngineConfig {
    let mut c = derived_config(fan_in);
    c.log.seal_size_bytes = 512 * 1024;
    c.compaction.small_pack_max_bytes = c.log.seal_size_bytes;
    c.vector.ivf_list_count = nlist;
    c.vector.nprobe = nprobe;
    c.vector.training_sample_vectors = 4096;
    c.vector.kmeans_iterations = 10;
    c.vector.rerank_factor = 4;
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
        vectors: vec![InlineVector {
            field_id: VEC,
            values: vector.to_vec(),
        }],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[(0, Value::Text(pk.into()))]),
    })
}

/// Puts `docs` (pk, vector) in batches, then seals the remainder.
fn ingest(h: &Harness, shard: &Shard, docs: &[(String, Vec<f32>)]) {
    for (i, batch) in docs.chunks(40).enumerate() {
        let n = shard.committed_seq();
        let mutations = batch.iter().map(|(pk, v)| doc(pk, v)).collect();
        append(shard, &format!("op-{n}-{i}"), mutations).unwrap();
    }
    seal_now(h, shard);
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
    let version = cb.version;
    index.install(shard, cb).unwrap();
    version
}

/// Current revisions and their vectors, by DocKey.
fn live(shard: &Shard, docs: &BTreeMap<String, Vec<f32>>) -> Vec<(DocKey, Vec<f32>)> {
    docs.iter()
        .map(|(pk, v)| {
            (
                shard.get(pk.as_bytes()).unwrap().unwrap().doc_key,
                v.clone(),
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
    index.search(shard, &shard.pin(), q, k).unwrap()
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

/// 2,000 vectors around 64 centers with noise 1.5 per dimension, so clusters overlap: probing
/// one list of 32 measured 0.88, four 0.9775, eight 0.995.
#[test]
fn recall_at_10_against_brute_force_is_at_least_0_95_probing_4_of_32_lists() {
    let h = harness_with(vector_config(4, 32, 4));
    let shard = h.open_real();
    let mut rng = Rng(42);
    let vectors = clustered(&mut rng, 2000, 64, 1.5);
    let docs: Vec<(String, Vec<f32>)> = vectors
        .iter()
        .enumerate()
        .map(|(i, v)| (format!("doc-{i:05}"), v.clone()))
        .collect();
    ingest(&h, &shard, &docs);
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    let model: BTreeMap<String, Vec<f32>> = docs.into_iter().collect();
    let live = live(&shard, &model);
    let queries: Vec<Vec<f32>> = (0..40)
        .map(|i| {
            vectors[i * 37 % vectors.len()]
                .iter()
                .map(|x| x + rng.noise(0.3))
                .collect()
        })
        .collect();

    // Without a Codebook every Segment is searched exactly: brute force, exactly.
    let segments = shard.pin().manifest().segments.len() as u32;
    assert!(segments >= 2, "{segments} Segments");
    for q in &queries[..5] {
        let r = search(&shard, &index, q, 10);
        assert_eq!(r.exact_segments, segments);
        assert_eq!(r.hits, brute_force(&live, q, 10));
        assert!(!r.incomplete);
    }

    let version = train_and_install(&h, &shard, &index);
    assert_eq!(version, 1);
    let steps = until_idle(&mut d);
    assert_eq!(
        steps.len(),
        segments as usize,
        "every Segment's lists are rebuilt: {steps:?}"
    );
    assert!(steps.iter().all(|s| matches!(
        s,
        Step::Refreshed {
            definition_id: DEF,
            ..
        }
    )));
    assert_lists_of(&shard, 1);

    let recall_at = |nprobe: u32| {
        let mut c = h.config.clone();
        c.vector.nprobe = nprobe;
        let index = VectorIndex::open(&shard, DEF, VEC, &c).unwrap();
        let found: usize = queries
            .iter()
            .map(|q| {
                let truth = brute_force(&live, q, 10);
                let r = search(&shard, &index, q, 10);
                r.hits.iter().filter(|h| truth.contains(h)).count()
            })
            .sum();
        found as f64 / (10 * queries.len()) as f64
    };
    for q in &queries {
        let r = search(&shard, &index, q, 10);
        assert_eq!(r.exact_segments, 0);
        assert_eq!(r.hits.len(), 10);
        let truth = brute_force(&live, q, 10);
        // Reranked distances are exact.
        for (key, dist) in &r.hits {
            let v = &live.iter().find(|(k, _)| k == key).unwrap().1;
            assert_eq!(*dist, l2_squared(q, v));
        }
        assert!(r.hits.iter().any(|h| truth.contains(h)));
    }
    let (one, four) = (recall_at(1), recall_at(4));
    println!("recall@10 probing 1 of 32: {one}, 4 of 32: {four}");
    assert!(four >= 0.95, "recall@10 {four} at nprobe 4");
    assert!(one < four, "probing more lists finds more: {one} vs {four}");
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
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    assert_eq!(train_and_install(&h, &shard, &index), 1);
    until_idle(&mut d);
    let v1 = assert_lists_of(&shard, 1);
    let live = live(&shard, &model);
    let q = &model["doc-0003"];
    let before = search(&shard, &index, q, 5);

    // A reader pinned on v1 keeps its lists and Codebook through the change.
    let old = shard.pin();
    assert_eq!(train_and_install(&h, &shard, &index), 2);
    let steps = until_idle(&mut d);
    assert_eq!(steps.len(), v1.len());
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
            version: 2
        }]
    );
    assert_eq!(index.search(&shard, &old, q, 5).unwrap(), before);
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
    }
    .path()])
    {
        assert!(!h.root.join(f).exists(), "{f} survived GC");
    }
    for f in v2.iter().chain([&m.codebooks[0].path()]) {
        assert!(h.root.join(f).exists(), "{f} was collected");
    }
    // A reopened index loads v2 and finds nothing stale.
    let reopened = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    assert_eq!(reopened.codebook().unwrap().version, 2);
    assert!(until_idle(&mut deriver(&h, &shard, &reopened)).is_empty());
}

#[test]
fn merged_segments_keep_lists_of_the_current_codebook_over_live_revisions_only() {
    let h = harness_with(vector_config(2, 8, 8));
    let (shard, mut model) = small_shard(&h, 240);
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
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

#[test]
fn candidates_that_are_not_the_current_revision_are_dropped_before_they_take_a_slot() {
    let h = harness_with(vector_config(8, 8, 2));
    let (shard, mut model) = small_shard(&h, 200);
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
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
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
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
    let exact = VectorIndex::open(&shard, DEF + 1, VEC, &h.config).unwrap();
    for ix in [&index, &exact] {
        let r = search(&shard, ix, &q, 5);
        assert_eq!(r.hits, brute_force(&held, &q, 5));
        assert!(r.excluded > 0);
    }

    // Damage is still an error: on a fresh Shard whose blocks no read has cached yet, every
    // Pack damaged every 2 KiB, so whichever candidate is checked meets a bad block.
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 120);
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    until_idle(&mut d);
    train_and_install(&h, &shard, &index);
    until_idle(&mut d);
    for p in shard.packs() {
        let pack = h.segments().join(format!("doc-{:06}.pack", p.pack_id));
        let mut bytes = std::fs::read(&pack).unwrap();
        for at in (FileHeader::LEN + 100..bytes.len() - 64).step_by(2048) {
            bytes[at] ^= 0x40;
        }
        std::fs::write(&pack, &bytes).unwrap();
    }
    match index.search(&shard, &shard.pin(), &model["doc-0005"], 5) {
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
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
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
    shard.flush_pk_directory().unwrap();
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

    // The upserts are not indexed yet: the answer is brute force over what is.
    let live_now = live(&shard, &model);
    let exact = VectorIndex::open(&shard, DEF + 1, VEC, &h.config).unwrap();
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
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    until_idle(&mut deriver(&h, &shard, &index));
    for q in [vec![], vec![f32::NAN; DIMS], vec![1.0; 16385]] {
        assert!(matches!(
            index.search(&shard, &shard.pin(), &q, 3),
            Err(VectorError::BadQuery(_))
        ));
    }
    train_and_install(&h, &shard, &index);
    assert!(matches!(
        index.search(&shard, &shard.pin(), &[1.0; 3], 3),
        Err(VectorError::BadQuery(_))
    ));
    assert!(search(&shard, &index, &[0.0; DIMS], 0).hits.is_empty());
}

#[test]
fn training_respects_the_budgets_and_installs_refuse_what_does_not_advance_or_fit() {
    let h = harness_with(vector_config(8, 8, 2));
    let (shard, _) = small_shard(&h, 60);
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    // Nothing projected yet: nothing to sample.
    let pool = IndexBuildPool::new(&h.config);
    assert!(matches!(
        index.train(&shard, &pool),
        Err(VectorError::NotEnoughVectors { have: 0, need: 8 })
    ));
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
    let greedy = VectorIndex::open(&shard, DEF, VEC, &big).unwrap();
    assert!(matches!(
        greedy.train(&shard, &pool),
        Err(VectorError::TrainingOverBudget { .. })
    ));
    // More lists than vectors.
    let mut many = h.config.clone();
    many.vector.ivf_list_count = 100;
    let sparse = VectorIndex::open(&shard, DEF, VEC, &many).unwrap();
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
    let small = VectorIndex::open(&shard, DEF, VEC, &tight).unwrap();
    assert!(matches!(
        small.install(&shard, cb.clone()),
        Err(VectorError::CodebookOverBudget { .. })
    ));
    let other = VectorIndex::open(&shard, DEF, VEC + 1, &h.config).unwrap();
    assert!(matches!(
        other.install(&shard, cb.clone()),
        Err(VectorError::Refused(_))
    ));
    assert!(shard.pin().manifest().codebooks.is_empty());
    // Versions only advance: installing v1 twice conflicts and changes nothing.
    index.install(&shard, cb.clone()).unwrap();
    assert!(matches!(
        index.install(&shard, cb),
        Err(VectorError::Log(LogError::Manifest(
            ManifestError::Conflict(_)
        )))
    ));
    assert_eq!(index.codebook().unwrap().version, 1);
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

#[test]
fn a_corrupt_lists_file_or_codebook_fails_the_read_instead_of_answering() {
    let h = harness_with(vector_config(8, 8, 8));
    let (shard, model) = small_shard(&h, 120);
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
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
        match index.search(&shard, &shard.pin(), q, 3) {
            Err(VectorError::Corrupt { path: p, .. }) => assert_eq!(p, path, "byte {at}"),
            other => panic!("byte {at}: {other:?}"),
        }
    }
    std::fs::write(&path, &good[..good.len() - 1]).unwrap();
    assert!(matches!(
        index.search(&shard, &shard.pin(), q, 3),
        Err(VectorError::Corrupt { .. })
    ));
    std::fs::write(&path, &good).unwrap();
    search(&shard, &index, q, 3);
    // A corrupt Codebook refuses to load.
    let cb = h.root.join(shard.pin().manifest().codebooks[0].path());
    let mut b = std::fs::read(&cb).unwrap();
    b[80] ^= 1;
    std::fs::write(&cb, &b).unwrap();
    assert!(matches!(
        VectorIndex::open(&shard, DEF, VEC, &h.config),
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
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    let mut d = deriver(&h, &shard, &index);
    for _ in 0..2 {
        assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    }
    (h, docs.into_iter().collect())
}

/// Installs a Codebook unless one is, then derives to idle. Stops at the first failure.
fn install_and_derive(h: &Harness, shard: &Shard) {
    let Ok(index) = VectorIndex::open(shard, DEF, VEC, &h.config) else {
        return;
    };
    if index.codebook().is_none() {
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
            VectorIndex::open(&shard, DEF, VEC, &h.config)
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
    let index = VectorIndex::open(&shard, DEF, VEC, &h.config).unwrap();
    let version = index
        .codebook()
        .unwrap_or_else(|| panic!("{what}: no Codebook"))
        .version;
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

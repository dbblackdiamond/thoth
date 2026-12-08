//! The Engine's Codebook trainer (ADR 0015): one Codebook version per vector definition per
//! Collection on an Engine, trained from a sample across its Shards and installed in each;
//! retrains on the list-count schedule, a lost Codebook and drift, with or without a caller;
//! and a crash part-way through an install across Shards converges on the next pass.
mod common;
use ciborium::Value;
use common::derived::*;
use common::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::clock::ManualClock;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::derived::{Deriver, SegmentIndexBuilder, Step};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::manifest::CodebookInfo;
use thoth_engine::telemetry::{Telemetry, CORES_IN_USE};
use thoth_engine::vector::{
    Maintained, Reason, Sample, VectorDefinition, VectorError, VectorIndex, DRIFT,
};
use thoth_format::{encode_payload, InlineVector, Metric, PayloadEncoding, Put, RecordBody};

/// 4-dim PQ subspaces: at 1-dim ones the sampled rows' 8-bit rounding is as large as the code
/// error, and skews the held-out baseline by up to a quarter.
const DIMS: usize = 256;

fn def() -> VectorDefinition {
    VectorDefinition::new(DENSE, DIMS as u32, Metric::L2)
}

/// 4 to 16 lists, a first Codebook from 64 vectors, drift judged over 100 new vectors.
fn config() -> EngineConfig {
    let mut c = derived_config(64);
    c.vector.ivf_list_count = 4;
    c.vector.max_ivf_lists = 16;
    c.vector.nprobe = 4;
    c.vector.training_sample_vectors = 64;
    c.vector.kmeans_iterations = 8;
    c.vector.drift_min_vectors = 100;
    c.validate().unwrap();
    c
}

/// SplitMix64.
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
}

/// `n` vectors around 8 fixed cluster centers in [-1, 1]^DIMS moved by `offset` in every
/// dimension, uniform noise of `spread` per dimension.
fn cloud(rng: &mut Rng, n: usize, offset: f32, spread: f32) -> Vec<Vec<f32>> {
    let mut centers = Rng(42);
    let centers: Vec<Vec<f32>> = (0..8)
        .map(|_| (0..DIMS).map(|_| centers.unit() + offset).collect())
        .collect();
    (0..n)
        .map(|i| {
            (centers[i % 8].iter())
                .map(|c| c + rng.unit() * spread)
                .collect()
        })
        .collect()
}

struct Rig {
    // Dropped before the Shard: the Deriver holds its state.
    deriver: Deriver,
    index: VectorIndex,
    shard: Shard,
}

/// Shards 1..=n of one Collection under one Engine, each with the vector definition and a
/// Deriver stepped by hand.
struct World {
    rigs: Vec<Rig>,
    engine: Engine,
    clock: Arc<ManualClock>,
    config: EngineConfig,
    base: PathBuf,
    docs: usize,
    _dir: Option<tempfile::TempDir>,
}

fn identity(shard_id: u32) -> ShardIdentity {
    ShardIdentity {
        shard_id,
        ..IDENTITY
    }
}

impl World {
    fn new(config: EngineConfig, shards: u32) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().to_owned();
        let mut w = Self::open(&base, config, shards, Arc::new(RealFs), &Telemetry::new());
        w._dir = Some(dir);
        w
    }

    fn open(
        base: &Path,
        config: EngineConfig,
        shards: u32,
        fs: Arc<dyn Fs>,
        telemetry: &Telemetry,
    ) -> Self {
        telemetry.in_scope(|| {
            let engine = Engine::open(&base.join("directories"), config.clone()).unwrap();
            let clock = Arc::new(ManualClock::new(1_700_000_000_000));
            let mut w = Self {
                rigs: Vec::new(),
                engine,
                clock,
                config,
                base: base.to_owned(),
                docs: 0,
                _dir: None,
            };
            for id in 1..=shards {
                let rig = w.rig(Arc::clone(&fs), id).unwrap();
                w.rigs.push(rig);
            }
            w
        })
    }

    fn rig(&self, fs: Arc<dyn Fs>, id: u32) -> Result<Rig, String> {
        let e = |e: &dyn std::fmt::Display| e.to_string();
        let shard = (self.engine)
            .open_shard(fs, &self.root(id), identity(id), self.clock.clone())
            .map_err(|x| e(&x))?;
        let index = VectorIndex::open(&shard, def(), &self.config).map_err(|x| e(&x))?;
        let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(index.clone());
        let pool = shard.index_build_pool();
        let deriver =
            Deriver::new(&shard, pool, vec![builder], self.config.clone()).map_err(|x| e(&x))?;
        Ok(Rig {
            deriver,
            index,
            shard,
        })
    }

    fn root(&self, id: u32) -> PathBuf {
        self.base.join(format!("shard-{id}"))
    }

    /// Appends `vectors` to Shard `i` (0-based), seals and derives every Shard to idle.
    fn ingest(&mut self, i: usize, vectors: &[Vec<f32>]) {
        self.append_sealed(i, vectors);
        self.derive();
    }

    /// Appends `vectors` to Shard `i` and seals them, deriving nothing.
    fn append_sealed(&mut self, i: usize, vectors: &[Vec<f32>]) {
        let shard = &self.rigs[i].shard;
        for (b, batch) in vectors.chunks(20).enumerate() {
            let docs = (batch.iter())
                .map(|v| {
                    self.docs += 1;
                    let pk = format!("doc-{}", self.docs);
                    RecordBody::Put(Put {
                        pk: pk.clone().into_bytes(),
                        vectors: vec![InlineVector::f32(DENSE, v.clone())],
                        payload_encoding: PayloadEncoding::Cbor,
                        payload: encode_payload(&[(0, Value::Text(pk))]),
                    })
                })
                .collect();
            append(shard, &format!("op-{}-{b}", self.docs), docs).unwrap();
        }
        let committed = shard.committed_seq();
        self.clock.advance(self.config.log.seal_age);
        eventually("the active log seals", || {
            (shard.packs().last()).is_some_and(|p| p.last_seq == committed)
        });
    }

    fn derive(&mut self) {
        (0..self.rigs.len()).for_each(|i| self.derive_one(i));
    }

    fn derive_one(&mut self, i: usize) {
        loop {
            match self.rigs[i].deriver.step().unwrap() {
                Step::Idle => break,
                Step::BackedOff => std::thread::sleep(Duration::from_millis(1)),
                _ => {}
            }
        }
    }

    /// Every Shard's installed Codebook entry.
    fn installed(&self) -> Vec<Option<CodebookInfo>> {
        (self.rigs.iter())
            .map(|r| {
                r.shard
                    .pin()
                    .manifest()
                    .codebook(def().definition_id)
                    .cloned()
            })
            .collect()
    }

    /// The one entry every Shard's manifest names, failing if they differ or one has none.
    fn shared_version(&self) -> CodebookInfo {
        let installed = self.installed();
        let first = installed[0].clone().expect("a Codebook is installed");
        assert!(
            installed.iter().all(|c| c.as_ref() == Some(&first)),
            "the Shards hold different Codebooks: {installed:?}"
        );
        first
    }
}

#[test]
fn one_version_is_trained_across_every_shard_and_installed_in_each() {
    let mut w = World::new(config(), 3);
    let mut rng = Rng(1);
    // Each Shard holds its own region: only a sample across all three has lists in each.
    for i in 0..3 {
        w.ingest(i, &cloud(&mut rng, 40, 4.0 * i as f32, 0.2));
    }
    assert_eq!(
        w.rigs[1].index.maintain().unwrap(),
        Maintained::Trained {
            version: 1,
            reason: Reason::First,
            shards: 3
        }
    );
    let info = w.shared_version();
    assert_eq!(info.version, 1);
    let cb = w.rigs[2].index.codebook().unwrap().unwrap();
    for i in 0..3 {
        let region = 4.0 * i as f32;
        let near = (0..cb.nlist()).any(|l| {
            let c = cb.centroid(l);
            (c.iter().sum::<f32>() / c.len() as f32 - region).abs() < 1.5
        });
        assert!(near, "no list covers Shard {}'s vectors", i + 1);
    }
    assert_eq!(w.rigs[0].index.maintain().unwrap(), Maintained::Idle);
}

#[test]
fn the_shards_of_a_collection_cache_one_copy_of_its_codebook() {
    let telemetry = Telemetry::new();
    let dir = tempfile::tempdir().unwrap();
    let mut w = World::open(dir.path(), config(), 3, Arc::new(RealFs), &telemetry);
    let mut rng = Rng(2);
    for i in 0..3 {
        w.ingest(i, &cloud(&mut rng, 40, 0.0, 0.2));
    }
    w.rigs[0].index.maintain().unwrap();
    w.derive();
    let cb = w.rigs[0].index.codebook().unwrap().unwrap();
    for rig in &w.rigs {
        let hits = telemetry.in_scope(|| {
            (rig.index)
                .search(
                    &rig.shard.search_view(),
                    &cloud(&mut rng, 1, 0.0, 0.2)[0],
                    3,
                )
                .unwrap()
        });
        assert_eq!((hits.hits.len(), hits.exact_segments), (3, 0));
    }
    let cached = telemetry.snapshot().pool_bytes(Pool::AnnCache).unwrap();
    assert!(
        cached >= cb.heap_bytes() as u64 && cached < 2 * cb.heap_bytes() as u64,
        "{cached} bytes cached for a {}-byte Codebook in 3 Shards",
        cb.heap_bytes()
    );
}

/// The schedule counts the Collection's entries, not the largest Shard's: every Shard probes
/// the same lists, so together they scan what one Shard of all the entries would
/// (thoth-ng-s2ev.1).
#[test]
fn the_list_count_schedule_retrains_every_shard_once_the_collection_grows() {
    let nlist = |w: &World| w.rigs[0].index.codebook().unwrap().unwrap().nlist();
    let mut rng = Rng(3);
    // One Shard is its Collection: 70 entries, 8 lists.
    let mut one = World::new(config(), 1);
    one.ingest(0, &cloud(&mut rng, 70, 0.0, 0.3));
    one.rigs[0].index.maintain().unwrap();
    assert_eq!(nlist(&one), 8);
    // 40 entries a Shard, 160 in all: 8 lists.
    let mut w = World::new(config(), 4);
    for i in 0..4 {
        w.ingest(i, &cloud(&mut rng, 40, 0.0, 0.3));
    }
    assert!(matches!(
        w.rigs[0].index.maintain().unwrap(),
        Maintained::Trained {
            reason: Reason::First,
            ..
        }
    ));
    assert_eq!(nlist(&w), 8);
    // 70 a Shard, 8 lists' worth each, but 280 in all: 16 lists, for every Shard.
    for i in 0..4 {
        w.ingest(i, &cloud(&mut rng, 30, 0.0, 0.3));
    }
    assert!(w.rigs[1].index.retrain_due().unwrap());
    assert_eq!(
        w.rigs[0].index.maintain().unwrap(),
        Maintained::Trained {
            version: 2,
            reason: Reason::Schedule,
            shards: 4
        }
    );
    w.shared_version();
    assert_eq!(nlist(&w), 16);
    assert!(!w.rigs[2].index.retrain_due().unwrap());
    assert_eq!(w.rigs[0].index.maintain().unwrap(), Maintained::Idle);
}

#[test]
fn new_vectors_that_drift_retrain_and_stationary_ones_do_not() {
    let mut c = config();
    // A fixed list count: only drift can retrain.
    c.vector.max_ivf_lists = 4;
    c.vector.training_sample_vectors = 256;
    let telemetry = Telemetry::new();
    let dir = tempfile::tempdir().unwrap();
    let mut w = World::open(dir.path(), c.clone(), 1, Arc::new(RealFs), &telemetry);
    let mut rng = Rng(4);
    w.ingest(0, &cloud(&mut rng, 300, 0.0, 0.3));
    w.rigs[0].index.maintain().unwrap();
    let cb = w.rigs[0].index.codebook().unwrap().unwrap();
    let (coarse, code) = cb
        .baselines()
        .expect("baselines measured on held-out vectors");
    assert!(coarse > 0.0 && code > 0.0, "{coarse} {code}");
    let gauge = || {
        let labels = [
            ("collection", "7-49169"),
            ("definition", &def().definition_id.to_string()),
        ];
        telemetry.snapshot().gauge(DRIFT, &labels)
    };
    // Refreshes of the Segments built before it re-place old vectors: not counted.
    w.derive();
    assert_eq!(w.rigs[0].index.drift(), None);
    // More of the same: the new vectors fit as the held-out ones did.
    w.ingest(0, &cloud(&mut rng, 150, 0.0, 0.3));
    let stationary = w.rigs[0].index.drift().expect("150 new vectors measured");
    assert!(
        (0.9..1.1).contains(&stationary),
        "stationary drift {stationary}"
    );
    assert_eq!(gauge(), Some(stationary));
    // A trainer on another Node reads the same judgement from the Shard (thoth-ng-yyyx.39).
    assert!(!w.rigs[0].index.held().drifted);
    assert_eq!(w.rigs[0].index.maintain().unwrap(), Maintained::Idle);
    // Vectors from elsewhere: far from every centroid.
    w.ingest(0, &cloud(&mut rng, 200, 3.0, 0.3));
    let drifted = w.rigs[0].index.drift().unwrap();
    assert!(drifted > c.vector.drift_retrain_ratio, "drift {drifted}");
    assert!(w.rigs[0].index.held().drifted);
    assert_eq!(
        w.rigs[0].index.maintain().unwrap(),
        Maintained::Trained {
            version: 2,
            reason: Reason::Drift,
            shards: 1
        }
    );
    assert_eq!(w.rigs[0].index.drift(), None, "the estimate starts afresh");
    assert!(!w.rigs[0].index.held().drifted);
}

/// A Shard tells a trainer on another Node that its Codebook was lost, before its Deriver marks
/// it lost and after, its floor kept (thoth-ng-yyyx.39).
#[test]
fn a_shard_tells_a_trainer_elsewhere_that_its_codebook_was_lost() {
    let mut w = World::new(config(), 2);
    let mut rng = Rng(15);
    for i in 0..2 {
        w.ingest(i, &cloud(&mut rng, 40, 0.0, 0.3));
    }
    w.rigs[0].index.maintain().unwrap();
    let held = |w: &World, i: usize| {
        let h = w.rigs[i].index.held();
        (h.floor, h.lost)
    };
    assert_eq!([held(&w, 0), held(&w, 1)], [(1, false); 2]);
    drop(w.rigs.pop());
    std::fs::remove_dir_all(w.root(2).join("indexes")).unwrap();
    std::fs::create_dir(w.root(2).join("indexes")).unwrap();
    let rig = w.rig(Arc::new(RealFs), 2).unwrap();
    w.rigs.push(rig);
    assert_eq!(held(&w, 1), (1, true));
    w.derive();
    assert_eq!([held(&w, 0), held(&w, 1)], [(1, false), (1, true)]);
}

#[test]
fn the_background_trainer_trains_and_retrains_a_lost_codebook_without_a_caller() {
    let mut c = config();
    c.vector.trainer_interval = Duration::from_millis(5);
    // 4 lists fixed: 80 entries in all schedule 8, a retrain that would race the checks below.
    c.vector.max_ivf_lists = 4;
    let mut w = World::new(c, 2);
    let mut rng = Rng(5);
    for i in 0..2 {
        w.ingest(i, &cloud(&mut rng, 40, 0.0, 0.3));
    }
    eventually("the trainer installs a first Codebook", || {
        w.installed().iter().all(Option::is_some)
    });
    assert_eq!(w.shared_version().version, 1);
    // Shard 2 loses its indexes directory: reopened, its Deriver marks the Codebook lost.
    let rig = w.rigs.pop().unwrap();
    drop(rig);
    std::fs::remove_dir_all(w.root(2).join("indexes")).unwrap();
    std::fs::create_dir(w.root(2).join("indexes")).unwrap();
    let rig = w.rig(Arc::new(RealFs), 2).unwrap();
    w.rigs.push(rig);
    eventually("the trainer retrains past the lost version", || {
        let installed = w.installed();
        installed[0].as_ref().is_some_and(|c| c.version == 2) && installed[0] == installed[1]
    });
    w.derive();
    let rig = &w.rigs[1];
    let q = cloud(&mut rng, 1, 0.0, 0.3).remove(0);
    let hits = rig.index.search(&rig.shard.search_view(), &q, 3).unwrap();
    assert_eq!((hits.hits.len(), hits.exact_segments), (3, 0));
}

const DURABLE_KINDS: [OpKind; 6] = [
    OpKind::Create,
    OpKind::Append,
    OpKind::SyncData,
    OpKind::Rename,
    OpKind::SyncDir,
    OpKind::Remove,
];

fn copy_dir(from: &Path, to: &Path) {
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

/// After a cut part-way through installing v2 in three Shards, each holds v1 or v2 whole, and
/// passes of the trainer bring all three onto one version, without anyone choosing it.
#[test]
fn a_crash_part_way_through_an_install_across_shards_converges_on_restart() {
    let template = tempfile::tempdir().unwrap();
    let mut rng = Rng(6);
    {
        let mut w = World::open(
            template.path(),
            config(),
            3,
            Arc::new(RealFs),
            &Telemetry::new(),
        );
        for i in 0..3 {
            w.ingest(i, &cloud(&mut rng, 40, 0.0, 0.3));
        }
        w.rigs[0].index.maintain().unwrap();
        // Shard 1 grows the Collection from 120 entries to 260: the next pass trains v2 of 16
        // lists for all three.
        w.ingest(0, &cloud(&mut rng, 140, 0.0, 0.3));
        assert!(w.rigs[0].index.retrain_due().unwrap());
    }
    let fresh = || {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(template.path(), dir.path());
        dir
    };
    let open = |dir: &Path, fs: Arc<dyn Fs>| World::open(dir, config(), 3, fs, &Telemetry::new());
    let check = |dir: &Path, fs: Arc<dyn Fs>, what: &str| {
        let w = open(dir, fs);
        // Each Shard holds the old or the new version, whole: its index opened and read it.
        for (i, c) in w.installed().iter().enumerate() {
            let v = c.as_ref().map(|c| c.version);
            assert!(matches!(v, Some(1 | 2)), "{what}: Shard {}: {v:?}", i + 1);
            assert!(w.rigs[i].index.codebook().unwrap().is_some(), "{what}");
        }
        let mut passes = 0;
        while w.rigs[2].index.maintain().unwrap() != Maintained::Idle {
            passes += 1;
            assert!(passes <= 2, "{what}: no convergence");
        }
        assert_eq!(w.shared_version().version, 2, "{what}");
    };
    // An uninterrupted pass, counting each kind of durable operation it makes.
    let dir = fresh();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let w = open(dir.path(), fault.clone());
    let base: Vec<u64> = DURABLE_KINDS.iter().map(|k| fault.op_count(*k)).collect();
    assert_eq!(
        w.rigs[0].index.maintain().unwrap(),
        Maintained::Trained {
            version: 2,
            reason: Reason::Schedule,
            shards: 3
        }
    );
    let counts: Vec<u64> = DURABLE_KINDS.iter().map(|k| fault.op_count(*k)).collect();
    assert_eq!(fault.crash_point_hits("codebook.synced"), 3);
    drop(w);
    check(dir.path(), Arc::new(RealFs), "uninterrupted");

    let cut = |what: String, arm: &dyn Fn(&FaultFs), seed: u64| {
        let dir = fresh();
        let fault = Arc::new(FaultFs::with_partial_dir_entries(Arc::new(RealFs), seed));
        let w = open(dir.path(), fault.clone());
        arm(&fault);
        assert!(w.rigs[0].index.maintain().is_err(), "{what}: no crash");
        drop(w);
        check(dir.path(), fault.recover(), &what);
    };
    let mut cuts = 0;
    for nth in 1..=3 {
        let arm = |f: &FaultFs| f.arm_crash_point_at("codebook.synced", nth);
        cut(format!("codebook.synced #{nth}"), &arm, nth);
        cuts += 1;
    }
    for (i, kind) in DURABLE_KINDS.iter().enumerate() {
        for nth in base[i] + 1..=counts[i] {
            cut(
                format!("{kind:?} #{nth}"),
                &|f: &FaultFs| f.crash_at(*kind, nth),
                nth,
            );
            cuts += 1;
        }
    }
    assert!(cuts > 20, "{cuts} cuts");
}

// ---- ds2.33 review ----

/// Two Shards that each got a different Codebook of one version (a pass over one Shard opened
/// alone while the other held a newer version) are retrained onto one version above both,
/// instead of thrashing the Collection's cache entry between them.
#[test]
fn shards_holding_different_codebooks_of_one_version_are_retrained_onto_one() {
    let mut w = World::new(config(), 2);
    let mut rng = Rng(7);
    for i in 0..2 {
        w.ingest(i, &cloud(&mut rng, 40, 4.0 * i as f32, 0.2));
    }
    for rig in &w.rigs {
        let cb = rig.index.train(&rig.shard, &rig.shard.index_build_pool());
        rig.index.install(&rig.shard, cb.unwrap()).unwrap();
    }
    let installed = w.installed();
    let (a, b) = (installed[0].clone().unwrap(), installed[1].clone().unwrap());
    assert_eq!((a.version, b.version), (1, 1));
    assert_ne!(a.crc32c, b.crc32c);
    assert_eq!(
        w.rigs[0].index.maintain().unwrap(),
        Maintained::Trained {
            version: 2,
            reason: Reason::Diverged,
            shards: 2
        }
    );
    w.shared_version();
    assert_eq!(w.rigs[1].index.maintain().unwrap(), Maintained::Idle);
}

/// A Deriver starting on a Shard leaves Codebook staging alone: an install may be writing it
/// under the definition's install lock (the trainer converges a Shard just opened), and the
/// index removes its own leftovers when it opens.
#[test]
fn a_starting_deriver_leaves_a_codebook_being_staged_alone() {
    let mut w = World::new(config(), 1);
    let staged = w.root(1).join(format!(
        "indexes/cb-d{:06}-v{:06}.cbk.tmp",
        def().definition_id,
        1
    ));
    std::fs::write(&staged, b"an install in progress").unwrap();
    let rig = &mut w.rigs[0];
    let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(rig.index.clone());
    let pool = rig.shard.index_build_pool();
    rig.deriver = Deriver::new(&rig.shard, pool, vec![builder], w.config.clone()).unwrap();
    assert!(staged.exists(), "the Deriver removed a staged Codebook");
}

/// A Shard closed while a handle of its index lives on is no member: the pass trains and
/// installs in the open Shards instead of failing on the closed one every interval.
#[test]
fn a_closed_shard_is_left_out_of_a_pass() {
    let mut w = World::new(config(), 2);
    let mut rng = Rng(8);
    // Each Shard alone holds enough for a first Codebook.
    for i in 0..2 {
        w.ingest(i, &cloud(&mut rng, 70, 0.0, 0.3));
    }
    // A reader still holding Shard 2's state (a search, a late Deriver) outlives its close.
    let (handle, view) = (w.rigs[1].index.clone(), w.rigs[1].shard.search_view());
    drop(w.rigs.pop());
    assert_eq!(
        w.rigs[0].index.maintain().unwrap(),
        Maintained::Trained {
            version: 1,
            reason: Reason::First,
            shards: 1
        }
    );
    drop((handle, view));
}

/// A training that fails after sampling backs off before the next: a lost Codebook whose
/// schedule wants more lists than there are vectors is not re-sampled every pass.
#[test]
fn a_failed_training_backs_off_before_sampling_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = World::open(dir.path(), config(), 1, Arc::new(RealFs), &Telemetry::new());
    w.ingest(0, &cloud(&mut Rng(9), 70, 0.0, 0.3));
    w.rigs[0].index.maintain().unwrap();
    drop(w);
    std::fs::remove_dir_all(dir.path().join("shard-1/indexes")).unwrap();
    std::fs::create_dir(dir.path().join("shard-1/indexes")).unwrap();
    // 128 lists for 70 vectors: the retrain of the lost Codebook cannot succeed.
    let mut c = config();
    (c.vector.ivf_list_count, c.vector.max_ivf_lists) = (128, 128);
    c.vector.training_sample_vectors = 128;
    c.validate().unwrap();
    let w = World::open(dir.path(), c, 1, Arc::new(RealFs), &Telemetry::new());
    assert!(matches!(
        w.rigs[0].index.maintain(),
        Err(VectorError::NotEnoughVectors {
            have: 70,
            need: 128
        })
    ));
    assert!(matches!(
        w.rigs[0].index.maintain(),
        Err(VectorError::Waiting(_))
    ));
}

/// thoth-ng-8x4o: a training from samples gathered elsewhere that fails backs off as the
/// Engine's trainer's does, in the same group: the next one waits, gathering nothing, and so
/// does a pass of the Engine's trainer.
#[test]
fn a_failed_training_from_samples_backs_off_before_gathering_again() {
    let mut w = World::new(config(), 1);
    w.ingest(0, &cloud(&mut Rng(16), 100, 0.0, 0.2));
    let index = &w.rigs[0].index;
    let failed = index.train_version(1, 100, (72, || Ok(vec![])), 5);
    assert!(
        matches!(failed, Err(VectorError::NotEnoughVectors { have: 0, .. })),
        "{failed:?}"
    );
    let mut gathered = false;
    let gather = (72, || {
        gathered = true;
        Ok(vec![])
    });
    let waiting = index.train_version(1, 100, gather, 5);
    assert!(
        matches!(waiting, Err(VectorError::Waiting(_))),
        "{waiting:?}"
    );
    assert!(!gathered);
    let pass = index.maintain();
    assert!(matches!(pass, Err(VectorError::Waiting(_))), "{pass:?}");
}

/// A Shard whose Packs are not derived yet still gives the first Codebook its share of the
/// sample, by its Pack records.
#[test]
fn the_first_codebook_samples_shards_without_segments_too() {
    let mut w = World::new(config(), 2);
    let mut rng = Rng(10);
    w.append_sealed(0, &cloud(&mut rng, 40, 0.0, 0.2));
    w.append_sealed(1, &cloud(&mut rng, 40, 8.0, 0.2));
    w.derive_one(0);
    assert!(w.rigs[1].shard.pin().manifest().segments.is_empty());
    w.rigs[0].index.maintain().unwrap();
    let cb = w.rigs[0].index.codebook().unwrap().unwrap();
    let near = (0..cb.nlist()).any(|l| {
        let c = cb.centroid(l);
        (c.iter().sum::<f32>() / c.len() as f32 - 8.0).abs() < 1.5
    });
    assert!(near, "no list covers the underived Shard's vectors");
}

/// A training no stop interrupts trains the bytes it did before k-means could stop: same
/// sample, same seed, same Codebook (pinned from the trainer before thoth-ng-4lg; re-pinned
/// for 4-bit PQ, thoth-ng-o1qu.4).
#[test]
fn an_unstopped_training_trains_the_same_codebook_bytes() {
    // 4 lists, as when pinned: 80 entries in all schedule 8 since thoth-ng-s2ev.1.
    let mut c = config();
    c.vector.max_ivf_lists = 4;
    let mut w = World::new(c, 2);
    let mut rng = Rng(12);
    for i in 0..2 {
        w.ingest(i, &cloud(&mut rng, 40, 4.0 * i as f32, 0.2));
    }
    w.rigs[0].index.maintain().unwrap();
    let crc = w.rigs[0].index.codebook().unwrap().unwrap().crc();
    assert_eq!(crc, 0x4058_ce0d, "{crc:#010x}");
}

/// The trainer trains a file and installs that file by its hash in each Shard, and it is the
/// file the trainer wrote before that split: the same Codebook, so the same recall (BLAKE3
/// pinned from the trainer before thoth-ng-yyyx.38, on the data of the test above).
#[test]
fn the_trainer_installs_the_file_it_installed_before_the_split() {
    let mut c = config();
    c.vector.max_ivf_lists = 4;
    let mut w = World::new(c, 2);
    let mut rng = Rng(12);
    for i in 0..2 {
        w.ingest(i, &cloud(&mut rng, 40, 4.0 * i as f32, 0.2));
    }
    w.rigs[0].index.maintain().unwrap();
    let info = w.shared_version();
    for id in 1..=2 {
        let file = std::fs::read(w.root(id).join(info.path())).unwrap();
        assert_eq!(
            blake3::hash(&file).to_hex().as_str(),
            "f042e2303a0dad539683d99ccc30a7861b258547a1259e9e76473dbe6593ea31"
        );
    }
}

/// What a trainer on another Node runs (thoth-ng-yyyx.38): each Shard gives a sample of at
/// most what one training draws, a version trains from the samples into a file and its hash
/// with no Shard changed, and each Shard installs it from that file only.
#[test]
fn a_version_trained_from_samples_installs_only_from_its_own_file() {
    let mut w = World::new(config(), 2);
    let mut rng = Rng(14);
    w.ingest(0, &cloud(&mut rng, 100, 0.0, 0.2));
    w.ingest(1, &cloud(&mut rng, 40, 4.0, 0.2));
    let samples: Vec<Sample> = (w.rigs.iter())
        .map(|r| r.index.sample(&r.shard, [usize::MAX; 2], 3).unwrap())
        .collect();
    // 64 to train on and 8 held out at most; the second Shard has 40 in all.
    let rows: Vec<_> = samples.iter().map(Sample::rows).collect();
    assert_eq!(rows, [[64, 8], [40, 0]]);
    let gather = (112, || Ok(samples));
    let (file, hash) = (w.rigs[0].index).train_version(1, 140, gather, 5).unwrap();
    assert_eq!(blake3::hash(&file).as_bytes(), &hash);
    assert_eq!(w.installed(), [None, None], "training installs nothing");
    let mut other = file.clone();
    *other.last_mut().unwrap() ^= 1;
    for rig in &w.rigs {
        let differs = rig.index.install_version(&rig.shard, 1, &hash, &other);
        assert!(
            matches!(differs, Err(VectorError::Refused(_))),
            "{differs:?}"
        );
        let misnamed = rig.index.install_version(&rig.shard, 2, &hash, &file);
        assert!(
            matches!(misnamed, Err(VectorError::Refused(_))),
            "{misnamed:?}"
        );
    }
    assert_eq!(w.installed(), [None, None]);
    for rig in &w.rigs {
        rig.index
            .install_version(&rig.shard, 1, &hash, &file)
            .unwrap();
    }
    let info = w.shared_version();
    assert_eq!(info.version, 1);
    for id in 1..=2 {
        assert_eq!(std::fs::read(w.root(id).join(info.path())).unwrap(), file);
    }
    // 140 entries schedule 8 lists, so the Engine's trainer has nothing to do.
    assert_eq!(w.rigs[1].index.codebook().unwrap().unwrap().nlist(), 8);
    assert_eq!(w.rigs[0].index.maintain().unwrap(), Maintained::Idle);
}

/// thoth-ng-yyyx.55: a trainer on another Node holds its index-build share while it gathers
/// the Shards' samples, as the Engine's trainer holds one through its sampling; without room
/// in the pool it backs off before it gathers any.
#[test]
fn a_version_trained_from_samples_holds_its_share_while_it_gathers_them() {
    let mut w = World::new(config(), 1);
    w.ingest(0, &cloud(&mut Rng(15), 100, 0.0, 0.2));
    let (index, shard) = (&w.rigs[0].index, &w.rigs[0].shard);
    let (pool, whole) = (
        shard.index_build_pool(),
        Pool::IndexBuild.budget_bytes(&w.config),
    );
    let held = pool.try_reserve(whole).unwrap();
    let mut gathered = false;
    let gather = (72, || {
        gathered = true;
        Ok(vec![])
    });
    let refused = index.train_version(1, 100, gather, 5);
    assert!(
        matches!(refused, Err(VectorError::BackedOff)),
        "{refused:?}"
    );
    assert!(!gathered);
    drop(held);
    let gather = (72, || {
        assert!(pool.try_reserve(whole).is_none(), "no share held");
        Ok(vec![index.sample(shard, [usize::MAX; 2], 3)?])
    });
    index.train_version(1, 100, gather, 5).unwrap();
    assert!(pool.try_reserve(whole).is_some(), "the share is kept");
}

/// thoth-ng-yyyx.63: a Shard's share of a sample for a training on another Node is held from
/// its own index-build pool while it is drawn: without room it backs off, and the share goes
/// back once drawn. Drawn for a training of this Engine as it gathers, it is in that training's
/// share already and waits for no more room.
#[test]
fn a_sample_served_for_a_training_elsewhere_holds_its_share_of_the_pool_while_drawn() {
    let mut w = World::new(config(), 1);
    w.ingest(0, &cloud(&mut Rng(17), 100, 0.0, 0.2));
    let (index, shard) = (&w.rigs[0].index, &w.rigs[0].shard);
    let (pool, whole) = (
        shard.index_build_pool(),
        Pool::IndexBuild.budget_bytes(&w.config),
    );
    let held = pool.try_reserve(whole).unwrap();
    let refused = index.sample(shard, [usize::MAX; 2], 3);
    assert!(
        matches!(refused, Err(VectorError::BackedOff)),
        "{:?}",
        refused.map(|s| s.rows())
    );
    drop(held);
    let sample = index.sample(shard, [usize::MAX; 2], 3).unwrap();
    assert_eq!(sample.rows(), [64, 8]);
    assert!(pool.try_reserve(whole).is_some(), "the share is kept");
    let gather = (72, || {
        let share = w.config.memory.index_build_worker_bytes;
        let _rest = pool.try_reserve(whole - share).unwrap();
        Ok(vec![index.sample(shard, [usize::MAX; 2], 3)?])
    });
    index.train_version(1, 100, gather, 5).unwrap();
}

/// thoth-ng-yyyx.63: a training from samples gathered elsewhere that fails backs off from the
/// Engine's `vector.trainer_interval`, though its handle was opened with none, as a Server opens
/// its handles: 4 s here, not the 1 s a handle's zero gives.
#[test]
fn a_failed_training_from_samples_backs_off_from_the_engine_s_trainer_interval() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config();
    c.vector.trainer_interval = Duration::from_secs(4);
    c.validate().unwrap();
    let engine = Engine::open(&dir.path().join("directories"), c.clone()).unwrap();
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let root = dir.path().join("shard-1");
    let shard = (engine.open_shard(Arc::new(RealFs), &root, identity(1), clock)).unwrap();
    let mut handles = c;
    handles.vector.trainer_interval = Duration::ZERO;
    let index = VectorIndex::open(&shard, def(), &handles).unwrap();
    let failed = index.train_version(1, 100, (72, || Ok(vec![])), 5);
    assert!(
        matches!(failed, Err(VectorError::NotEnoughVectors { have: 0, .. })),
        "{failed:?}"
    );
    match index.train_version(1, 100, (72, || Ok(vec![])), 5) {
        Err(VectorError::Waiting(wait)) => assert!(wait > Duration::from_secs(3), "{wait:?}"),
        other => panic!("{other:?}"),
    }
}

/// Closing the Engine (its Shards, then itself) while a training is in k-means stops it
/// within a bound: it installs nothing and gives its index-build share and cores back at
/// once (thoth-ng-4lg).
#[test]
fn closing_the_engine_stops_a_training_in_kmeans() {
    let mut c = config();
    // Seconds of k-means in a debug build: 1,024 rows of 256 dims into 64 lists, then 64
    // subspaces of 256 centroids, up to 50 rounds each.
    (c.vector.ivf_list_count, c.vector.max_ivf_lists) = (64, 64);
    c.vector.training_sample_vectors = 1024;
    c.vector.kmeans_iterations = 50;
    c.validate().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let telemetry = Telemetry::new();
    let mut w = World::open(dir.path(), c.clone(), 1, Arc::new(RealFs), &telemetry);
    w.append_sealed(0, &cloud(&mut Rng(13), 1200, 0.0, 1.0));
    let index = w.rigs[0].index.clone();
    let training = std::thread::spawn(move || index.maintain());
    // No Deriver steps meanwhile, so an indexing core in use is k-means'.
    let cores = || {
        let s = telemetry.snapshot();
        s.gauge(CORES_IN_USE, &[("work", "indexing")])
            .unwrap_or(0.0)
    };
    // Close as soon as k-means holds its cores: a release build trains this in ~130 ms.
    eventually("k-means starts", || cores() > 0.0);
    let closed = Instant::now();
    drop(w);
    println!("closed in {:?}", closed.elapsed());
    let result = training.join().unwrap();
    let took = closed.elapsed();
    println!("stopped {took:?} after close");
    assert!(took < Duration::from_secs(1));
    assert!(matches!(result, Err(VectorError::Stopped)), "{result:?}");
    assert_eq!(telemetry.snapshot().pool_bytes(Pool::IndexBuild), Some(0));
    assert_eq!(cores(), 0.0);
    let reopened = World::open(dir.path(), c, 1, Arc::new(RealFs), &Telemetry::new());
    assert_eq!(reopened.installed(), vec![None]);
}

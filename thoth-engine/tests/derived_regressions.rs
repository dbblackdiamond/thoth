//! Regressions from the ds2.5 review: GC racing a staged derived file, worker shares of 4 GiB
//! and more, an in-doubt publish, merges racing an unbuilt successor, a panicking definition.
mod common;
use ciborium::Value;
use common::derived::*;
use common::*;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use thoth_engine::derived::{Deriver, IndexBuildPool, SegmentIndexBuilder, Step};
use thoth_engine::fs::{Fs, FsError, FsFile, RealFs};
use thoth_engine::manifest::{ManifestDelta, ManifestStore, Staged};
use thoth_format::encode_payload;

type Hook = Box<dyn Fn(&str) + Send + Sync>;

/// RealFs with a hook on crash points and an optional one-shot failure of the n-th
/// `sync_dir` of one directory.
struct ProbeFs {
    hook: OnceLock<Hook>,
    fail_dir: Mutex<Option<(PathBuf, usize)>>,
    seen: AtomicUsize,
    /// Removes of files with this name fail (a GC cut short after its derived sweep).
    fail_remove: Mutex<Option<String>>,
}

impl ProbeFs {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            hook: OnceLock::new(),
            fail_dir: Mutex::new(None),
            seen: AtomicUsize::new(0),
            fail_remove: Mutex::new(None),
        })
    }
}

impl Fs for ProbeFs {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open(p)
    }
    fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<(), FsError> {
        RealFs.rename(a, b)
    }
    fn remove(&self, p: &Path) -> Result<(), FsError> {
        if let Some(n) = self.fail_remove.lock().unwrap().as_deref() {
            if p.file_name().is_some_and(|f| f == n) {
                return Err(std::io::Error::other("injected remove failure").into());
            }
        }
        RealFs.remove(p)
    }
    fn list(&self, d: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(d)
    }
    fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(p)
    }
    fn sync_dir(&self, d: &Path) -> Result<(), FsError> {
        let mut armed = self.fail_dir.lock().unwrap();
        if let Some((dir, nth)) = armed.as_ref() {
            if dir == d && self.seen.fetch_add(1, Ordering::SeqCst) + 1 == *nth {
                *armed = None;
                return Err(std::io::Error::other("injected sync_dir failure").into());
            }
        }
        RealFs.sync_dir(d)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        if let Some(h) = self.hook.get() {
            h(name);
        }
        Ok(())
    }
}

/// GC snapshots `staged_files` before it lists the derived directories. A derived commit that
/// stages, writes and renames a file into place in that window has its file deleted, and the
/// publish that follows references a missing file.
#[test]
fn gc_never_deletes_a_file_staged_after_it_started() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("shard");
    RealFs.create_dir_all(&root.join("docs/segments")).unwrap();
    let fs = ProbeFs::new();
    let store = Arc::new(ManifestStore::open(fs.clone(), &root, IDENTITY).unwrap());
    store.publish(ManifestDelta::default()).unwrap();
    let rel = "derived/rowsets/rowset-000007.map".to_owned();
    let guard: Arc<Mutex<Option<Staged>>> = Arc::default();
    {
        let (store, guard, root, rel) = (
            Arc::downgrade(&store),
            guard.clone(),
            root.clone(),
            rel.clone(),
        );
        let _ = fs.hook.set(Box::new(move |name| {
            // The Deriver's Staging::create + commit, racing GC between snapshot and list.
            if name == "gc.segments_synced" && guard.lock().unwrap().is_none() {
                let store = store.upgrade().unwrap();
                *guard.lock().unwrap() = Some(store.stage_files(std::slice::from_ref(&rel)));
                let path = root.join(&rel);
                RealFs.create_dir_all(path.parent().unwrap()).unwrap();
                let mut f = RealFs.create(&path).unwrap();
                f.append(b"rowset").unwrap();
            }
        }));
    }
    store.gc().unwrap();
    assert!(guard.lock().unwrap().is_some(), "the hook ran");
    assert!(
        root.join(&rel).exists(),
        "GC deleted a file whose staging guard is still held"
    );
}

/// `Budget::try_acquire` refuses any request above u32::MAX units, and the pool counts bytes:
/// with `memory.index_build_worker_bytes` >= 4 GiB (which validates) every step backs off.
#[test]
fn a_worker_share_of_4_gib_still_builds() {
    let mut c = derived_config(64);
    c.memory.index_build_worker_bytes = 4 << 30;
    c.memory.engine_budget_bytes = 64 << 30;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    append(
        &shard,
        "a",
        vec![put("a", &encode_payload(&[(0, Value::Bool(true))]))],
    )
    .unwrap();
    seal_now(&h, &shard);
    let mut d = Deriver::new(
        &shard,
        IndexBuildPool::new(&h.config),
        vec![],
        h.config.clone(),
    )
    .unwrap();
    assert!(
        matches!(d.step().unwrap(), Step::Built { .. }),
        "an empty pool must have room for one worker's share"
    );
}

/// A publish that fails after `CURRENT` was renamed (its directory sync fails) leaves the new
/// manifest durable while the store keeps the old one in memory. The staging guards drop with
/// the error, so the next GC deletes the derived files the on-disk `CURRENT` references.
#[test]
fn an_in_doubt_derived_publish_keeps_its_files_through_gc() {
    let h = harness_with(derived_config(64));
    let fs = ProbeFs::new();
    let shard = h.open(fs.clone());
    append(
        &shard,
        "a",
        vec![put("a", &encode_payload(&[(0, Value::Bool(true))]))],
    )
    .unwrap();
    seal_now(&h, &shard);
    let builder: Arc<dyn SegmentIndexBuilder> = Arc::new(Shared(RecordingBuilder::new(1)));
    let mut d = Deriver::new(
        &shard,
        IndexBuildPool::new(&h.config),
        vec![builder],
        h.config.clone(),
    )
    .unwrap();
    // Fail the root sync right after CURRENT is renamed (current.dir_synced).
    {
        let (probe, root) = (Arc::downgrade(&fs), h.root.clone());
        let _ = fs.hook.set(Box::new(move |name| {
            if name == "current.renamed" {
                let probe = probe.upgrade().unwrap();
                probe.seen.store(0, Ordering::SeqCst);
                *probe.fail_dir.lock().unwrap() = Some((root.clone(), 1));
            }
        }));
    }
    d.step().unwrap_err();
    let current = std::fs::read_to_string(h.root.join("CURRENT")).unwrap();
    // GC sweeps derived files, then fails (or the power fails) before removing that manifest.
    *fs.fail_remove.lock().unwrap() = Some(current.trim().to_owned());
    assert!(shard.gc().is_err());
    drop(d);
    drop(shard);
    let shard = h.open_real();
    let pin = shard.pin();
    let m = pin.manifest();
    assert_eq!(m.segments.len(), 1, "CURRENT names the in-doubt manifest");
    let files = shard.derived_files();
    for r in &m.rowsets {
        files
            .rowset(r)
            .unwrap_or_else(|e| panic!("the recovered manifest references a deleted Rowset: {e}"));
    }
}

/// Merges drop a revision as soon as the live PK directory names a newer one, even when that
/// newer revision is still in the active log and no Segment holds it: segment-only search
/// loses the document until its successor is sealed and built.
#[test]
fn a_merge_keeps_a_revision_whose_successor_no_segment_holds() {
    let h = harness_with(derived_config(2));
    let shard = h.open_real();
    append(
        &shard,
        "a",
        vec![put("a", &encode_payload(&[(0, Value::Bool(true))]))],
    )
    .unwrap();
    seal_now(&h, &shard);
    append(
        &shard,
        "b",
        vec![put("b", &encode_payload(&[(0, Value::Bool(true))]))],
    )
    .unwrap();
    seal_now(&h, &shard);
    let mut d = Deriver::new(
        &shard,
        IndexBuildPool::new(&h.config),
        vec![],
        h.config.clone(),
    )
    .unwrap();
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    // Re-put "a" in the active log: committed, not sealed, in no Segment.
    append(
        &shard,
        "a2",
        vec![put("a", &encode_payload(&[(0, Value::Bool(false))]))],
    )
    .unwrap();
    // The generation knows "a" was re-put, by a Put no Segment covers: a deferred exclusion,
    // which does not count yet.
    common::search::settle(&shard);
    let step = d.step().unwrap();
    assert!(matches!(step, Step::Merged { dropped: 0, .. }), "{step:?}");
    let pin = shard.pin();
    let m = pin.manifest();
    let mut held = 0;
    for r in &m.rowsets {
        held += shard.derived_files().rowset(r).unwrap().len();
    }
    assert_eq!(
        held, 2,
        "some revision of every live PK stays in a Segment: {step:?}"
    );
}

struct PanickingBuilder;

impl SegmentIndexBuilder for PanickingBuilder {
    fn definition_id(&self) -> u64 {
        9
    }
    fn begin(
        &self,
        _: &thoth_engine::derived::SegmentBuild,
    ) -> Result<
        Box<dyn thoth_engine::derived::SegmentIndexBuild>,
        thoth_engine::derived::IndexBuildError,
    > {
        panic!("an Index definition bug");
    }
}

/// A panicking definition kills the worker thread with `busy` still set: `pause` then waits
/// forever, and nothing builds again (the log writer, by contrast, catches panics, L3).
#[test]
fn a_panicking_definition_does_not_hang_pause() {
    let h = harness_with(derived_config(64));
    let telemetry = thoth_engine::telemetry::Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let d = telemetry.in_scope(|| {
        Deriver::new(
            &shard,
            IndexBuildPool::new(&h.config),
            vec![Arc::new(PanickingBuilder)],
            h.config.clone(),
        )
        .unwrap()
    });
    let worker = Arc::new(thoth_engine::derived::DerivedWorker::start(d, &h.config));
    append(
        &shard,
        "a",
        vec![put("a", &encode_payload(&[(0, Value::Bool(true))]))],
    )
    .unwrap();
    seal_now(&h, &shard);
    std::thread::sleep(std::time::Duration::from_millis(200));
    let w = worker.clone();
    let t = std::thread::spawn(move || w.pause());
    join_within(t, "pause returns after the worker's step panicked");
    let panics = telemetry
        .snapshot()
        .counter(thoth_engine::derived::metric_names::STEP_PANICS, &[])
        .unwrap();
    assert!(
        panics >= 1,
        "the panic is counted and the worker kept retrying"
    );
    assert_eq!(
        shard.pin().manifest().segment_coverage(),
        0,
        "nothing was published"
    );
}

mod follow_review {
    //! Regressions from the ds2.5-follow review: pool fairness, rebuilt chunk names.
    use super::*;
    use std::time::{Duration, Instant};
    use thoth_engine::derived::DerivedWorker;
    use thoth_engine::log::{Engine, ShardIdentity};

    /// The shared pool is taken with `try_reserve` and a backoff: a Shard with a backlog releases
    /// and retakes its share within microseconds, so another Shard that backs off for
    /// `projection.backoff_interval` almost never finds room until the busy one is idle.
    #[test]
    fn a_busy_shard_does_not_starve_another_of_the_shared_pool() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = derived_config(64);
        // One share free: the test holds the other (below).
        config.memory.index_build_workers = 2;
        config.projection.backoff_interval = Duration::from_millis(100);
        config.validate().unwrap();
        let engine = Engine::open(&dir.path().join("directories"), config.clone()).unwrap();
        let clock = Arc::new(thoth_engine::clock::ManualClock::new(1_700_000_000_000));
        let open = |shard_id: u32| {
            engine
                .open_shard(
                    Arc::new(thoth_engine::fs::RealFs),
                    &dir.path().join(format!("shard-{shard_id}")),
                    ShardIdentity {
                        shard_id,
                        ..IDENTITY
                    },
                    clock.clone(),
                )
                .unwrap()
        };
        let (a, b) = (open(1), open(2));
        let share = config.memory.index_build_worker_bytes;
        let _held = a.index_build_pool().try_reserve(share).unwrap();
        for j in 0..240 {
            append(
                &a,
                &format!("a-{j}"),
                vec![put(&format!("pk-{j}"), &[1u8; 1000])],
            )
            .unwrap();
        }
        append(&b, "b", vec![put("pk", b"x")]).unwrap();
        clock.advance(config.log.seal_age);
        eventually("both seal", || {
            [&a, &b]
                .iter()
                .all(|s| s.packs().last().map(|p| p.last_seq) == Some(s.committed_seq()))
        });
        let sealed_a = a.pin().manifest().canonical_checkpoint();
        let wa = DerivedWorker::start(
            Deriver::new(&a, a.index_build_pool(), vec![], config.clone()).unwrap(),
            &config,
        );
        std::thread::sleep(Duration::from_millis(20));
        let wb = DerivedWorker::start(
            Deriver::new(&b, b.index_build_pool(), vec![], config.clone()).unwrap(),
            &config,
        );
        let start = Instant::now();
        while b.pin().manifest().segment_coverage() == 0 {
            assert!(start.elapsed() < Duration::from_secs(60), "B never built");
            std::thread::sleep(Duration::from_millis(1));
        }
        let a_covered = a.pin().manifest().segment_coverage();
        eprintln!(
            "B built after {:?}; A had covered {a_covered} of {sealed_a} ({} Packs)",
            start.elapsed(),
            a.packs().len()
        );
        drop((wa, wb));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "B waited {:?} for one build while A drained its backlog",
            start.elapsed()
        );
    }

    fn idle(d: &mut Deriver) {
        while !matches!(d.step().unwrap(), thoth_engine::derived::Step::Idle) {}
    }

    /// A rollback's rebuild writes Projection chunks under the same Seq-ranged names, renaming over
    /// files that older manifests still reference (a reader's pin, M4's predecessor). After
    /// canonical compaction dropped dead Puts, the rebuilt file differs: the pinned reader's
    /// published file changed under it (principle 9).
    #[test]
    fn a_rollback_rebuild_never_rewrites_a_file_a_pinned_manifest_references() {
        let h = harness_with(derived_config(64));
        let shard = h.open_real();
        for i in 0..60u32 {
            let batch = vec![
                put("a", &[i as u8; 500]),
                put(&format!("u{i}"), &[i as u8; 500]),
            ];
            append(&shard, &format!("op-{i}"), batch).unwrap();
        }
        seal_now(&h, &shard);
        let mut d =
            Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).unwrap();
        idle(&mut d);
        drop(d);
        let old = shard.pin();
        let chunk = old.manifest().projections[0].clone();
        let files = shard.derived_files();
        let read = |p: Option<thoth_format::FieldProjection>| {
            p.map(|p| format!("{:?}", p.get(chunk.first_put_seq)))
        };
        let before = read(files.field(&chunk, 0).unwrap());
        assert!(
            before.as_deref().is_some_and(|v| v.starts_with("Some")),
            "{before:?}"
        );
        flush_for_compaction(&shard, &h.config);
        let first_pack = shard.packs()[0].pack_id;
        shard.compact_packs(&[first_pack]).unwrap();
        let seg0 = old.manifest().segments[0].rowset_id;
        std::fs::remove_file(h.root.join(thoth_engine::manifest::rowset_path(seg0))).unwrap();
        let mut d =
            Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).unwrap();
        idle(&mut d);
        let after = files
            .field(&chunk, 0)
            .unwrap_or_else(|e| panic!("the pinned manifest's chunk no longer reads: {e}"));
        assert_eq!(
            read(after),
            before,
            "the pinned manifest's published chunk changed under it"
        );
    }
}

mod verify {
    //! Regressions from the ds2.5-follow verification: pause while queued, pin before listing.
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};
    use thoth_engine::derived::DerivedWorker;

    #[test]
    fn pause_returns_promptly_while_the_worker_is_queued_for_its_share() {
        let mut c = derived_config(64);
        c.projection.backoff_interval = Duration::from_secs(3);
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        append(&shard, "a", vec![put("a", b"x")]).unwrap();
        seal_now(&h, &shard);
        let budget = thoth_engine::config::Pool::IndexBuild.budget_bytes(&h.config);
        let held = shard.index_build_pool().try_reserve(budget).unwrap();
        let w = DerivedWorker::start(
            Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).unwrap(),
            &h.config,
        );
        std::thread::sleep(Duration::from_millis(200)); // backed off once, now queued
        let t = Instant::now();
        w.pause();
        let paused = t.elapsed();
        let t = Instant::now();
        drop(w);
        let dropped = t.elapsed();
        drop(held);
        assert!(
            paused < Duration::from_millis(500),
            "pause waited {paused:?}"
        );
        assert!(
            dropped < Duration::from_millis(500),
            "drop waited {dropped:?}"
        );
    }

    /// RealFs whose first `list` of a derived directory runs a hook.
    struct ListHook {
        armed: AtomicBool,
        hook: OnceLock<Box<dyn Fn() + Send + Sync>>,
    }

    impl Fs for ListHook {
        fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.create(p)
        }
        fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.open(p)
        }
        fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
            RealFs.open_append(p)
        }
        fn rename(&self, a: &Path, b: &Path) -> Result<(), FsError> {
            RealFs.rename(a, b)
        }
        fn remove(&self, p: &Path) -> Result<(), FsError> {
            RealFs.remove(p)
        }
        fn list(&self, d: &Path) -> Result<Vec<String>, FsError> {
            let names = RealFs.list(d)?;
            if d.ends_with("derived/projections") && self.armed.swap(false, Ordering::SeqCst) {
                (self.hook.get().unwrap())();
            }
            Ok(names)
        }
        fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
            RealFs.create_dir_all(p)
        }
        fn sync_dir(&self, d: &Path) -> Result<(), FsError> {
            RealFs.sync_dir(d)
        }
    }

    /// A build published while a Deriver starts lists its directories: the starting Deriver
    /// pinned first, so the new Segment's files are not in its pin and nothing looks missing.
    #[test]
    fn a_build_published_while_a_deriver_lists_its_files_is_not_rolled_back() {
        let h = harness_with(derived_config(64));
        let fs = Arc::new(ListHook {
            armed: AtomicBool::new(false),
            hook: OnceLock::new(),
        });
        let shard = Arc::new(h.open(fs.clone()));
        for p in 0..2 {
            append(&shard, &format!("p{p}"), vec![put(&format!("k{p}"), b"x")]).unwrap();
            seal_now(&h, &shard);
        }
        let first = Arc::new(Mutex::new(
            Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).unwrap(),
        ));
        assert!(matches!(
            first.lock().unwrap().step().unwrap(),
            Step::Built { .. }
        ));
        {
            let first = first.clone();
            let _ = fs.hook.set(Box::new(move || {
                // Another worker of this Shard publishes the second Segment right now.
                assert!(matches!(
                    first.lock().unwrap().step().unwrap(),
                    Step::Built { .. }
                ));
            }));
        }
        fs.armed.store(true, Ordering::SeqCst);
        let telemetry = thoth_engine::telemetry::Telemetry::new();
        let _second = telemetry.in_scope(|| {
            Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).unwrap()
        });
        assert!(!fs.armed.load(Ordering::SeqCst), "the hook ran");
        let m = shard.pin().manifest().clone();
        assert_eq!(m.segments.len(), 2, "nothing rolled back");
        assert_eq!(
            telemetry
                .snapshot()
                .counter(thoth_engine::derived::metric_names::DERIVED_ROLLBACKS, &[]),
            Some(0)
        );
    }
}

mod stuck {
    //! thoth-ng-3uv: a step that fails the same way every retry (a build over its share) was
    //! retried every `projection.backoff_interval` forever, with a warning each time.
    use super::*;
    use std::sync::atomic::AtomicU64;
    use std::time::{Duration, Instant};
    use thoth_engine::derived::{
        metric_names, DerivedWorker, IndexBuildError, SegmentBuild, SegmentIndexBuild,
    };
    use thoth_engine::log::Shard;
    use thoth_engine::telemetry::Telemetry;

    /// Which work a [`Needs`] builder's builds need its bytes for (thoth-ng-ue6).
    #[derive(Clone, Copy, PartialEq)]
    enum Over {
        /// Every build.
        Builds,
        /// Merges' (tier above 0) only; a merge of two Segments is pending.
        Merges,
        /// Every build, and it is stale wherever it has no entry: a Segment built without it
        /// is pending a refresh.
        Refreshes,
    }

    /// Fails each build begun with less than `needs` bytes, as a build over its share does;
    /// else records it.
    struct Needs {
        needs: AtomicU64,
        refused: AtomicUsize,
        rec: Arc<RecordingBuilder>,
        over: Over,
    }

    struct Of(Arc<Needs>);

    impl SegmentIndexBuilder for Of {
        fn definition_id(&self) -> u64 {
            self.0.rec.id
        }
        fn begin(
            &self,
            segment: &SegmentBuild,
        ) -> Result<Box<dyn SegmentIndexBuild>, IndexBuildError> {
            let needed = match self.0.over {
                Over::Merges if segment.tier == 0 => 0,
                _ => self.0.needs.load(Ordering::SeqCst),
            };
            if segment.memory_bytes < needed {
                self.0.refused.fetch_add(1, Ordering::SeqCst);
                return Err(IndexBuildError::OverBudget {
                    needed,
                    budget: segment.memory_bytes,
                });
            }
            common::derived::Shared(self.0.rec.clone()).begin(segment)
        }
        fn is_stale(&self, index: Option<&thoth_engine::manifest::SegmentIndex>) -> bool {
            self.0.over == Over::Refreshes && index.is_none()
        }
    }

    fn start(workers: u32, needs: u64) -> (Harness, Telemetry, Shard, Arc<Needs>, DerivedWorker) {
        start_over(workers, needs, Over::Builds)
    }

    fn start_over(
        workers: u32,
        needs: u64,
        over: Over,
    ) -> (Harness, Telemetry, Shard, Arc<Needs>, DerivedWorker) {
        let mut config = derived_config(if over == Over::Merges { 2 } else { 64 });
        config.memory.index_build_workers = workers;
        config.validate().unwrap();
        let h = harness_with(config);
        let telemetry = Telemetry::new();
        let shard = telemetry.in_scope(|| h.open_real());
        let seal = |pk: &str| {
            let payload = encode_payload(&[(0, Value::Bool(true))]);
            append(&shard, pk, vec![put(pk, &payload)]).unwrap();
            seal_now(&h, &shard);
        };
        seal("a");
        match over {
            Over::Builds => {}
            Over::Merges => seal("b"),
            Over::Refreshes => {
                // Built without it, so only its refresh is left.
                let mut d = Deriver::new(
                    &shard,
                    IndexBuildPool::new(&h.config),
                    vec![],
                    h.config.clone(),
                )
                .unwrap();
                while d.step().unwrap() != Step::Idle {}
            }
        }
        let needs = Arc::new(Needs {
            needs: AtomicU64::new(needs),
            refused: AtomicUsize::new(0),
            rec: RecordingBuilder::new(9),
            over,
        });
        let d = telemetry.in_scope(|| {
            Deriver::new(
                &shard,
                IndexBuildPool::new(&h.config),
                vec![Arc::new(Of(needs.clone()))],
                h.config.clone(),
            )
            .unwrap()
        });
        let worker = DerivedWorker::start(d, &h.config);
        (h, telemetry, shard, needs, worker)
    }

    /// The builds `needs` recorded with `bytes` of memory or more.
    fn built_on(needs: &Needs, bytes: u64) -> Vec<Built> {
        let built = needs.rec.builds.lock().unwrap();
        built
            .iter()
            .filter(|b| b.memory_bytes >= bytes)
            .cloned()
            .collect()
    }

    fn stuck(t: &Telemetry) -> Option<f64> {
        t.snapshot()
            .gauge(metric_names::DERIVED_STUCK, &[("shard", "7.c011.3")])
    }

    /// A build that never fits flags the Shard stuck and backs off harder each retry instead of
    /// redoing the build every interval; a later step that succeeds clears the flag.
    #[test]
    fn a_build_that_never_fits_its_share_flags_the_shard_stuck_until_a_step_succeeds() {
        // Needs more than any reservation the pool has to retry with (one share was valid
        // before ds2.70; the pool now holds two).
        let (_h, telemetry, shard, needs, worker) = start(2, u64::MAX);
        eventually("the Shard is flagged stuck", || {
            stuck(&telemetry) == Some(1.0)
        });
        // At a 2 ms backoff a retry every interval refuses ~150 builds in 300 ms; doubling
        // from the third failure leaves a handful.
        let before = needs.refused.load(Ordering::SeqCst);
        let t = Instant::now();
        std::thread::sleep(Duration::from_millis(300));
        let retries = needs.refused.load(Ordering::SeqCst) - before;
        assert!(
            retries <= 10,
            "{retries} retries in {:?}: the backoff grows while stuck",
            t.elapsed()
        );
        assert_eq!(shard.pin().manifest().segment_coverage(), 0);
        needs.needs.store(0, Ordering::SeqCst);
        eventually("the build succeeds and the flag clears", || {
            shard.pin().manifest().segment_coverage() == shard.committed_seq()
                && stuck(&telemetry) == Some(0.0)
        });
        drop(worker);
    }

    /// A build over its share retries on two when the pool can spare them, and builds.
    #[test]
    fn a_build_over_its_share_retries_on_two_shares_and_builds_the_range() {
        let share = derived_config(64).memory.index_build_worker_bytes;
        // More than one share leaves the build, less than two.
        let (_h, telemetry, shard, needs, worker) = start(2, share);
        eventually("the range is built on two shares", || {
            shard.pin().manifest().segment_coverage() == shard.committed_seq()
        });
        drop(worker);
        assert!(
            needs.refused.load(Ordering::SeqCst) >= 1,
            "one share was refused"
        );
        let built = needs.rec.builds.lock().unwrap();
        assert_eq!(built.len(), 1);
        assert!(built[0].memory_bytes >= share);
        assert_ne!(stuck(&telemetry), Some(1.0));
    }

    /// thoth-ng-ue6: a range over two shares retries on three, one more each time.
    #[test]
    fn a_build_over_two_shares_escalates_to_three_and_builds_the_range() {
        let share = derived_config(64).memory.index_build_worker_bytes;
        let (_h, telemetry, shard, needs, worker) = start(3, 2 * share);
        eventually("the range is built on three shares", || {
            shard.pin().manifest().segment_coverage() == shard.committed_seq()
        });
        drop(worker);
        assert!(
            needs.refused.load(Ordering::SeqCst) >= 2,
            "one and two refused"
        );
        assert_eq!(built_on(&needs, 2 * share).len(), 1);
        assert_ne!(stuck(&telemetry), Some(1.0));
    }

    /// thoth-ng-ue6: a merge beside the steps over its share retries on two (the pool keeps a
    /// third free for the steps) and merges.
    #[test]
    fn a_merge_over_its_share_retries_on_two_shares_and_merges() {
        let share = derived_config(64).memory.index_build_worker_bytes;
        let (_h, telemetry, shard, needs, worker) = start_over(3, share, Over::Merges);
        eventually("the two Segments merge on two shares", || {
            let m = shard.pin().manifest().clone();
            m.segments.len() == 1 && m.segments[0].tier == 1
        });
        drop(worker);
        assert!(
            needs.refused.load(Ordering::SeqCst) >= 1,
            "one share refused"
        );
        let merged = built_on(&needs, share);
        assert_eq!(merged.len(), 1, "{merged:?}");
        assert_eq!(merged[0].tier, 1);
        assert_ne!(stuck(&telemetry), Some(1.0));
    }

    /// thoth-ng-ue6: a refresh beside the steps over its share retries on two and rebuilds.
    #[test]
    fn a_refresh_over_its_share_retries_on_two_shares_and_rebuilds_the_entry() {
        let share = derived_config(64).memory.index_build_worker_bytes;
        let (_h, telemetry, shard, needs, worker) = start_over(3, share, Over::Refreshes);
        eventually("the entry is rebuilt on two shares", || {
            let m = shard.pin().manifest().clone();
            (m.segments.iter()).all(|s| s.indexes.iter().any(|i| i.definition_id == 9))
        });
        drop(worker);
        assert!(
            needs.refused.load(Ordering::SeqCst) >= 1,
            "one share refused"
        );
        assert_eq!(built_on(&needs, share).len(), 1);
        assert_ne!(stuck(&telemetry), Some(1.0));
    }

    /// thoth-ng-ue6: beside the steps a retry leaves them a whole share (R5), so with two in
    /// the pool a merge over one never gets a second: it is flagged stuck, its inputs stay,
    /// until it fits.
    #[test]
    fn a_merge_the_pool_cannot_widen_beside_the_steps_is_flagged_stuck_until_it_fits() {
        let share = derived_config(64).memory.index_build_worker_bytes;
        let (_h, telemetry, shard, needs, worker) = start_over(2, share, Over::Merges);
        eventually("the Shard is flagged stuck", || {
            stuck(&telemetry) == Some(1.0)
        });
        assert_eq!(shard.pin().manifest().segments.len(), 2);
        assert!(built_on(&needs, share).is_empty(), "never on two shares");
        needs.needs.store(0, Ordering::SeqCst);
        eventually("the merge succeeds and the flag clears", || {
            shard.pin().manifest().segments.len() == 1 && stuck(&telemetry) == Some(0.0)
        });
        drop(worker);
    }
}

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
    let step = d.step().unwrap();
    assert!(matches!(step, Step::Merged { .. }), "{step:?}");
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

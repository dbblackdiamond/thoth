//! The filesystem seam: RealFs semantics, and every fault FaultFs can inject.
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, OpKind, RealFs};

fn real() -> (tempfile::TempDir, Arc<dyn Fs>) {
    (tempfile::tempdir().unwrap(), Arc::new(RealFs))
}

fn read_all(fs: &dyn Fs, path: &Path) -> Vec<u8> {
    let f = fs.open(path).unwrap();
    let mut buf = vec![0; f.len() as usize];
    f.read_at(0, &mut buf).unwrap();
    buf
}

#[test]
fn real_fs_appends_reads_and_reopens() {
    let (dir, fs) = real();
    let path = dir.path().join("active.log");
    let mut f = fs.create(&path).unwrap();
    f.append(b"hello ").unwrap();
    f.append(b"world").unwrap();
    f.sync_data().unwrap();
    f.sync_all().unwrap();
    assert_eq!(f.len(), 11);
    let mut buf = [0u8; 5];
    f.read_at(6, &mut buf).unwrap();
    assert_eq!(&buf, b"world");
    drop(f);
    assert_eq!(read_all(&*fs, &path), b"hello world");
    let mut reopened = fs.open_append(&path).unwrap();
    assert_eq!(reopened.len(), 11);
    reopened.append(b"!").unwrap();
    assert_eq!(read_all(&*fs, &path), b"hello world!");
}

#[test]
fn real_fs_open_is_read_only() {
    let (dir, fs) = real();
    let path = dir.path().join("doc-1.pack");
    fs.create(&path).unwrap().append(b"sealed").unwrap();
    let mut sealed = fs.open(&path).unwrap();
    assert!(matches!(sealed.append(b"!"), Err(FsError::Io(_))));
    assert!(matches!(sealed.set_len(0), Err(FsError::Io(_))));
    assert_eq!(read_all(&*fs, &path), b"sealed");
    assert!(
        matches!(fs.open_append(&dir.path().join("nope")), Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound)
    );
}

#[test]
fn real_fs_create_refuses_to_clobber_and_open_requires_existence() {
    let (dir, fs) = real();
    let path = dir.path().join("MANIFEST-000001");
    fs.create(&path).unwrap();
    assert!(
        matches!(fs.create(&path), Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists)
    );
    assert!(
        matches!(fs.open(&dir.path().join("nope")), Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound)
    );
}

#[test]
fn real_fs_truncates_and_appends_after_the_cut() {
    let (dir, fs) = real();
    let path = dir.path().join("f");
    let mut f = fs.create(&path).unwrap();
    f.append(b"aaaaaa").unwrap();
    f.set_len(4).unwrap();
    assert_eq!(f.len(), 4);
    f.append(b"d").unwrap();
    assert_eq!(read_all(&*fs, &path), b"aaaad");
}

#[test]
fn real_fs_read_past_the_end_is_an_error() {
    let (dir, fs) = real();
    let mut f = fs.create(&dir.path().join("f")).unwrap();
    f.append(b"abc").unwrap();
    let mut buf = [0u8; 4];
    assert!(
        matches!(f.read_at(0, &mut buf), Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof)
    );
}

#[test]
fn real_fs_manages_directories() {
    let (dir, fs) = real();
    let segments = dir.path().join("docs/segments");
    fs.create_dir_all(&segments).unwrap();
    fs.create_dir_all(&segments).unwrap(); // idempotent
    for name in ["doc-2.pack", "doc-1.pack", "doc-1.dir"] {
        fs.create(&segments.join(name)).unwrap();
    }
    fs.sync_dir(&segments).unwrap();
    assert_eq!(
        fs.list(&segments).unwrap(),
        ["doc-1.dir", "doc-1.pack", "doc-2.pack"]
    );
    fs.rename(&segments.join("doc-2.pack"), &segments.join("doc-3.pack"))
        .unwrap();
    fs.remove(&segments.join("doc-1.dir")).unwrap();
    assert_eq!(fs.list(&segments).unwrap(), ["doc-1.pack", "doc-3.pack"]);
    assert!(fs.crash_point("anything").is_ok(), "RealFs never crashes");
}

#[test]
fn real_fs_rename_replaces_the_target_atomically() {
    let (dir, fs) = real();
    let (current, staged) = (dir.path().join("CURRENT"), dir.path().join("CURRENT.tmp"));
    fs.create(&current).unwrap().append(b"MANIFEST-1").unwrap();
    fs.create(&staged).unwrap().append(b"MANIFEST-2").unwrap();
    fs.rename(&staged, &current).unwrap();
    assert_eq!(read_all(&*fs, &current), b"MANIFEST-2");
    assert_eq!(fs.list(dir.path()).unwrap(), ["CURRENT"]);
}

// ---- FaultFs ----

struct Rig {
    _dir: tempfile::TempDir,
    root: PathBuf,
    fault: Arc<FaultFs>,
    file: Box<dyn FsFile>,
}

/// A FaultFs over a temp dir with one open file `f` holding "seed".
fn rig() -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let mut file = RealFs.create(&root.join("f")).unwrap();
    file.append(b"seed").unwrap();
    drop(file);
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let file = fault.open_append(&root.join("f")).unwrap();
    Rig {
        _dir: dir,
        root,
        fault,
        file,
    }
}

/// Performs one operation of `kind` through the rig; each call uses fresh names so it can repeat.
fn perform(rig: &mut Rig, kind: OpKind, n: usize) -> Result<(), FsError> {
    let p = |name: &str| rig.root.join(format!("{name}-{n}"));
    match kind {
        OpKind::Create => rig.fault.create(&p("created")).map(drop),
        OpKind::Open => rig.fault.open(&rig.root.join("f")).map(drop),
        OpKind::OpenAppend => rig.fault.open_append(&rig.root.join("f")).map(drop),
        OpKind::Append => rig.file.append(b"x"),
        OpKind::ReadAt => rig.file.read_at(0, &mut [0u8; 1]),
        OpKind::SetLen => rig.file.set_len(4),
        OpKind::SyncData => rig.file.sync_data(),
        OpKind::SyncAll => rig.file.sync_all(),
        OpKind::Rename => {
            RealFs.create(&p("from")).unwrap();
            rig.fault.rename(&p("from"), &p("to"))
        }
        OpKind::Remove => {
            RealFs.create(&p("doomed")).unwrap();
            rig.fault.remove(&p("doomed"))
        }
        OpKind::List => rig.fault.list(&rig.root).map(drop),
        OpKind::CreateDirAll => rig.fault.create_dir_all(&p("dir")),
        OpKind::SyncDir => rig.fault.sync_dir(&rig.root),
    }
}

#[test]
fn fault_fs_passes_operations_through_when_no_fault_is_armed() {
    let mut rig = rig();
    for (i, kind) in OpKind::ALL.into_iter().enumerate() {
        perform(&mut rig, kind, i).unwrap_or_else(|e| panic!("{kind:?}: {e}"));
        assert_eq!(
            rig.fault.op_count(kind),
            if kind == OpKind::OpenAppend { 2 } else { 1 },
            "{kind:?}"
        );
    }
}

#[test]
fn fail_at_k_fails_exactly_the_kth_operation_of_each_kind() {
    for kind in OpKind::ALL {
        let mut rig = rig();
        let already = rig.fault.op_count(kind); // the rig itself opened one file
        rig.fault.fail_at(kind, already + 2);
        perform(&mut rig, kind, 0).unwrap_or_else(|e| panic!("{kind:?} op 1: {e}"));
        match perform(&mut rig, kind, 1) {
            Err(FsError::Injected { op, nth }) => assert_eq!((op, nth), (kind, already + 2)),
            other => panic!("{kind:?}: expected injected failure, got {other:?}"),
        }
        let retry = perform(&mut rig, kind, 2);
        if matches!(kind, OpKind::SyncData | OpKind::SyncAll) {
            assert!(
                matches!(retry, Err(FsError::SyncPoisoned)),
                "{kind:?}: a failed sync poisons the file"
            );
        } else {
            retry.unwrap_or_else(|e| panic!("{kind:?}: the fault is one-shot, got {e}"));
        }
        assert!(
            !rig.fault.crashed(),
            "{kind:?}: an injected error is not a crash"
        );
    }
}

/// A removal fails by its file's name, each time, however many others come before it.
#[test]
fn every_removal_of_a_file_of_a_name_fails_and_removes_nothing() {
    let rig = rig();
    let [kept, other] = ["kept", "other"].map(|name| rig.root.join(name));
    for path in [&kept, &other] {
        rig.fault.create(path).unwrap();
    }
    rig.fault.fail_removing("kept");
    rig.fault.remove(&other).unwrap();
    for _ in 0..2 {
        let refused = rig.fault.remove(&kept);
        assert!(matches!(refused, Err(FsError::Injected { .. })));
    }
    assert!(kept.exists() && !other.exists());
}

#[test]
fn an_injected_append_failure_writes_nothing() {
    let mut rig = rig();
    rig.fault.fail_at(OpKind::Append, 2);
    rig.file.append(b"1").unwrap();
    assert!(rig.file.append(b"2").is_err());
    rig.file.append(b"3").unwrap();
    assert_eq!(read_all(&RealFs, &rig.root.join("f")), b"seed13");
}

#[test]
/// A failed fsync may have dropped dirty pages, so a later fsync succeeding proves nothing:
/// the file stays poisoned and the caller must recover from durable state instead of retrying.
fn a_failed_fsync_poisons_the_file() {
    let mut rig = rig();
    rig.fault.fail_at(OpKind::SyncData, 1);
    rig.file.append(b"data").unwrap();
    assert!(matches!(
        rig.file.sync_data(),
        Err(FsError::Injected {
            op: OpKind::SyncData,
            nth: 1
        })
    ));
    assert!(matches!(rig.file.sync_data(), Err(FsError::SyncPoisoned)));
    assert!(matches!(rig.file.sync_all(), Err(FsError::SyncPoisoned)));
    let mut reopened = rig.fault.open_append(&rig.root.join("f")).unwrap();
    assert!(
        matches!(reopened.sync_data(), Err(FsError::SyncPoisoned)),
        "poison follows the file, not the handle"
    );
    reopened.append(b"more").unwrap();
    assert!(!rig.fault.crashed(), "a failed sync is not a power cut");
    let other = rig.fault.create(&rig.root.join("g")).unwrap();
    other.sync_data().unwrap();
    assert_eq!(
        read_all(&*rig.fault.recover(), &rig.root.join("f")),
        b"seed",
        "nothing after the failure is durable"
    );
}

#[test]
fn concurrent_operations_never_land_after_the_power_cut() {
    // Every sync that returned Ok must be on disk after recovery, and none that failed may be.
    const THREADS: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let mut files = Vec::new();
    for i in 0..THREADS {
        files.push(fault.create(&dir.path().join(format!("log-{i}"))).unwrap());
    }
    fault.sync_dir(dir.path()).unwrap();
    let progress: Arc<Vec<AtomicUsize>> =
        Arc::new((0..THREADS).map(|_| AtomicUsize::new(0)).collect());
    let workers: Vec<_> = files
        .into_iter()
        .enumerate()
        .map(|(i, mut f)| {
            let progress = Arc::clone(&progress);
            std::thread::spawn(move || {
                let mut acked = 0usize;
                loop {
                    if f.append(&[7u8; 8]).is_err() || f.sync_data().is_err() {
                        return acked;
                    }
                    acked += 1;
                    progress[i].store(acked, Ordering::Relaxed);
                }
            })
        })
        .collect();
    // Cut the power mid-flight, once every thread has had at least one write acknowledged.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while progress.iter().any(|p| p.load(Ordering::Relaxed) == 0) {
        assert!(
            std::time::Instant::now() < deadline,
            "workers made no progress"
        );
        std::thread::yield_now();
    }
    // Recover while the workers are still mid-flight: it must wait out their in-flight I/O, and
    // none of it may report success unless it is in the recovered state.
    let recovered = fault.recover();
    let acked: Vec<usize> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    for (i, acked) in acked.into_iter().enumerate() {
        assert!(acked > 0, "thread {i} never ran");
        assert_eq!(
            read_all(&*recovered, &dir.path().join(format!("log-{i}"))).len(),
            acked * 8,
            "thread {i}"
        );
    }
}

/// What one thread of the test below did, as it saw it.
#[derive(Default)]
struct Did {
    /// Appended to its log, and of that synced.
    written: Vec<u8>,
    synced: usize,
    /// Its directory's entries now, and as of its last directory sync.
    names: BTreeSet<String>,
    durable_names: BTreeSet<String>,
    /// Its creates in the shared directory: when each began and returned.
    creates: Vec<(usize, usize, String)>,
}

/// Threads each create, rename, append, read and sync in a directory of their own, open and read
/// one file none of them made, and create in a directory they share while another thread syncs
/// it, until the power is cut mid-flight: namespace operations run in parallel, a directory's sync
/// waiting only for those in that directory (thoth-ng-5eyq.42), and the cut keeps exactly what
/// each thread synced, and in the shared directory every entry created before a sync of it began,
/// none created after the last one returned.
#[test]
fn concurrent_operations_in_and_across_directories_keep_exactly_what_was_synced() {
    const THREADS: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let shared = root.join("shared");
    let mut pre = RealFs.create(&root.join("pre")).unwrap();
    pre.append(b"on disk before the FaultFs").unwrap();
    let fault = FaultFs::new(Arc::new(RealFs));
    fault.create_dir_all(&shared).unwrap();
    let clock = AtomicUsize::new(0);
    let tick = || clock.fetch_add(1, Ordering::SeqCst);
    let progress: Vec<AtomicUsize> = (0..THREADS).map(|_| AtomicUsize::new(0)).collect();
    let crashed = |e: FsError| match e {
        FsError::Crashed => {}
        e => panic!("{e}"),
    };
    let (did, shared_syncs, recovered) = std::thread::scope(|s| {
        let (fault, shared, tick) = (&fault, &shared, &tick);
        let syncer = s.spawn(move || {
            let mut synced = Vec::new();
            loop {
                let began = tick();
                match fault.sync_dir(shared) {
                    Ok(()) => synced.push((began, tick())),
                    Err(e) => {
                        crashed(e);
                        return synced;
                    }
                }
            }
        });
        let workers: Vec<_> = (0..THREADS)
            .map(|t| {
                let progress = &progress[t];
                s.spawn(move || {
                    let mut did = Did::default();
                    let own = root.join(format!("t{t}"));
                    let run = |did: &mut Did| -> Result<(), FsError> {
                        fault.create_dir_all(&own)?;
                        let mut log = fault.create(&own.join("log"))?;
                        did.names.insert("log".to_owned());
                        let pre = fault.open(&root.join("pre"))?;
                        for i in 0.. {
                            let bytes = [t as u8, i as u8].repeat(1 + i % 7);
                            log.append(&bytes)?;
                            did.written.extend_from_slice(&bytes);
                            let mut read = vec![0; 26];
                            pre.read_at(0, &mut read)?;
                            assert_eq!(read, b"on disk before the FaultFs");
                            let name = format!("n{i}");
                            fault.create(&own.join(&name))?;
                            did.names.insert(name.clone());
                            if i % 3 == 0 {
                                fault.rename(&own.join(&name), &own.join(format!("m{i}")))?;
                                did.names.remove(&name);
                                did.names.insert(format!("m{i}"));
                            }
                            let name = format!("t{t}-{i}");
                            let began = tick();
                            fault.create(&shared.join(&name))?;
                            did.creates.push((began, tick(), name));
                            if i % 4 == 3 {
                                log.sync_data()?;
                                did.synced = did.written.len();
                                fault.sync_dir(&own)?;
                                did.durable_names = did.names.clone();
                            }
                            progress.store(i + 1, Ordering::SeqCst);
                        }
                        unreachable!()
                    };
                    if let Err(e) = run(&mut did) {
                        crashed(e);
                    }
                    did
                })
            })
            .collect();
        // Cut the power mid-flight, once every thread has synced a few times.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while progress.iter().any(|p| p.load(Ordering::SeqCst) < 12) {
            assert!(std::time::Instant::now() < deadline, "no progress");
            std::thread::yield_now();
        }
        let recovered = fault.recover();
        let did: Vec<Did> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        (did, syncer.join().unwrap(), recovered)
    });
    assert!(!shared_syncs.is_empty(), "the shared directory was synced");
    let present: BTreeSet<String> = recovered.list(&shared).unwrap().into_iter().collect();
    for (t, did) in did.iter().enumerate() {
        let own = root.join(format!("t{t}"));
        assert_eq!(
            read_all(&*recovered, &own.join("log")),
            did.written[..did.synced],
            "thread {t}'s log keeps what it synced"
        );
        let names: BTreeSet<String> = recovered.list(&own).unwrap().into_iter().collect();
        assert_eq!(names, did.durable_names, "thread {t}'s directory");
        for (began, returned, name) in &did.creates {
            if shared_syncs.iter().any(|(b, _)| b > returned) {
                assert!(present.contains(name), "{name} was synced");
            }
            if shared_syncs.iter().all(|(_, r)| r < began) {
                assert!(!present.contains(name), "{name} was never synced");
            }
        }
    }
    assert_eq!(
        read_all(&*recovered, &root.join("pre")),
        b"on disk before the FaultFs"
    );
}

/// RealFs, but the first `create` of `at` stops just after its real create, or with `on_open`
/// its first `open` (the read a FaultFs import makes) just before it, until released. Once only:
/// `recover` creates the path again.
struct Pausing {
    at: PathBuf,
    on_open: bool,
    paused: Barrier,
    release: Barrier,
    fired: AtomicBool,
}

impl Pausing {
    fn new(at: PathBuf, on_open: bool) -> Arc<Self> {
        Arc::new(Self {
            at,
            on_open,
            paused: Barrier::new(2),
            release: Barrier::new(2),
            fired: AtomicBool::new(false),
        })
    }

    fn pause(&self, path: &Path) {
        if path == self.at && !self.fired.swap(true, Ordering::SeqCst) {
            self.paused.wait();
            self.release.wait();
        }
    }
}

impl Fs for Pausing {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let file = RealFs.create(path)?;
        if !self.on_open {
            self.pause(path);
        }
        Ok(file)
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        if self.on_open {
            self.pause(path);
        }
        RealFs.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        RealFs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        RealFs.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(dir)
    }
}

/// An entry a `list` showed before a `sync_dir` of its directory began is durable once the sync
/// returns, though the create that made it had not reached the model yet: the sync waits for it
/// (thoth-ng-5eyq.42).
#[test]
fn an_entry_listed_before_a_dir_sync_began_is_durable_once_it_returns() {
    let dir = tempfile::tempdir().unwrap();
    let x = dir.path().join("x");
    let inner = Pausing::new(x.clone(), false);
    let fault = FaultFs::new(inner.clone());
    std::thread::scope(|s| {
        let creating = s.spawn(|| fault.create(&x).map(drop));
        inner.paused.wait();
        assert!(fault.list(dir.path()).unwrap().contains(&"x".to_owned()));
        let syncing = s.spawn(|| fault.sync_dir(dir.path()));
        // Time for the sync to reach its model update, were it not held back.
        std::thread::sleep(Duration::from_millis(200));
        inner.release.wait();
        creating.join().unwrap().unwrap();
        syncing.join().unwrap().unwrap();
    });
    let recovered = fault.recover();
    assert!(recovered
        .list(dir.path())
        .unwrap()
        .contains(&"x".to_owned()));
}

/// Two opens of a path the model has never seen bring it in once: the first claims the path
/// through its import, so the other finds its inode, and bytes synced through either handle
/// survive a power cut (thoth-ng-5eyq.42).
#[test]
fn two_opens_of_a_path_never_seen_share_one_inode() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("p");
    RealFs.create(&p).unwrap().append(b"before ").unwrap();
    let inner = Pausing::new(p.clone(), true);
    let fault = FaultFs::new(inner.clone());
    let mut later = std::thread::scope(|s| {
        // Stopped in its import's read, before it adds an inode for `p`.
        let earlier = s.spawn(|| fault.open_append(&p).map(drop));
        inner.paused.wait();
        let later = s.spawn(|| fault.open_append(&p));
        // Time for this open to import `p` and look up its inode, were it not held back.
        std::thread::sleep(Duration::from_millis(200));
        inner.release.wait();
        earlier.join().unwrap().unwrap();
        later.join().unwrap().unwrap()
    });
    later.append(b"after").unwrap();
    later.sync_data().unwrap();
    let recovered = fault.recover();
    assert_eq!(read_all(&*recovered, &p), b"before after");
}

/// A rename out of a directory is durable whole once that directory is synced, as the seal
/// renames the sealing log into `segments`: a power cut never leaves neither name.
#[test]
fn a_rename_out_of_a_synced_directory_survives_a_power_cut() {
    let root = tempfile::tempdir().unwrap();
    let docs = root.path().join("docs");
    let segments = docs.join("segments");
    let fault = FaultFs::new(Arc::new(RealFs));
    fault.create_dir_all(&segments).unwrap();
    let (from, to) = (docs.join("sealing.log"), segments.join("doc-1.pack"));
    let mut log = fault.create(&from).unwrap();
    log.append(b"sealed").unwrap();
    log.sync_data().unwrap();
    fault.sync_dir(&docs).unwrap();
    fault.rename(&from, &to).unwrap();
    fault.sync_dir(&docs).unwrap();
    let recovered = fault.recover();
    assert_eq!(read_all(&*recovered, &to), b"sealed");
    assert!(!recovered
        .list(&docs)
        .unwrap()
        .contains(&"sealing.log".to_owned()));
}

#[test]
fn crash_at_k_performs_nothing_and_cuts_power() {
    for kind in OpKind::ALL {
        let mut rig = rig();
        let nth = rig.fault.op_count(kind) + 1;
        rig.fault.crash_at(kind, nth);
        assert!(
            matches!(perform(&mut rig, kind, 0), Err(FsError::Crashed)),
            "{kind:?}"
        );
        assert!(rig.fault.crashed());
    }
}

#[test]
fn after_a_crash_every_operation_is_refused_including_on_open_handles() {
    let mut rig = rig();
    rig.fault.arm_crash_point("before_current_swap");
    assert!(matches!(
        rig.fault.crash_point("before_current_swap"),
        Err(FsError::Crashed)
    ));
    for (i, kind) in OpKind::ALL.into_iter().enumerate() {
        assert!(
            matches!(perform(&mut rig, kind, i), Err(FsError::Crashed)),
            "{kind:?}"
        );
    }
    assert!(matches!(
        rig.fault.crash_point("anything_else"),
        Err(FsError::Crashed)
    ));
}

#[test]
fn unarmed_crash_points_pass_and_are_recorded_in_first_hit_order() {
    let rig = rig();
    for name in ["staged", "synced", "staged", "renamed"] {
        rig.fault.crash_point(name).unwrap();
    }
    assert_eq!(
        rig.fault.crash_points_seen(),
        ["staged", "synced", "renamed"]
    );
    assert!(!rig.fault.crashed());
}

#[test]
fn recover_yields_what_was_synced_before_the_crash() {
    let mut rig = rig();
    rig.file.append(b"-acked").unwrap();
    rig.file.sync_data().unwrap();
    rig.fault.arm_crash_point("mid_batch");
    assert!(rig.fault.crash_point("mid_batch").is_err());
    assert!(rig.file.append(b"-lost").is_err());
    let recovered = rig.fault.recover();
    assert_eq!(read_all(&*recovered, &rig.root.join("f")), b"seed-acked");
    recovered
        .open_append(&rig.root.join("f"))
        .unwrap()
        .append(b"-after")
        .unwrap();
    assert_eq!(
        read_all(&*recovered, &rig.root.join("f")),
        b"seed-acked-after"
    );
}

#[test]
/// A torn append models a device that flushed the file in order and lost power mid-write:
/// everything before the tear reaches the disk, synced or not, and nothing after it.
fn a_torn_append_leaves_exactly_the_prefix_and_is_reproducible() {
    let run = || {
        let mut rig = rig();
        rig.fault.tear_append(2, 3);
        rig.file.append(b"-one").unwrap();
        assert!(matches!(
            rig.file.append(b"-two-torn"),
            Err(FsError::Crashed)
        ));
        assert!(rig.fault.crashed(), "a torn write is a power cut mid-write");
        read_all(&*rig.fault.recover(), &rig.root.join("f"))
    };
    let first = run();
    assert_eq!(first, b"seed-one-tw");
    assert_eq!(run(), first);
}

#[test]
fn a_recovered_fs_can_itself_be_fault_injected() {
    let rig = rig();
    rig.fault.crash_at(OpKind::SyncAll, 1);
    assert!(rig.file.sync_all().is_err());
    let second = FaultFs::new(rig.fault.recover());
    second.fail_at(OpKind::Open, 1);
    assert!(matches!(
        second.open(&rig.root.join("f")),
        Err(FsError::Injected { .. })
    ));
    assert!(second.open(&rig.root.join("f")).is_ok());
}

#[test]
fn a_crash_point_can_be_armed_at_its_nth_occurrence() {
    let fault = FaultFs::new(Arc::new(RealFs));
    fault.arm_crash_point_at("step", 3);
    assert!(fault.crash_point("step").is_ok());
    assert!(fault.crash_point("other").is_ok());
    assert!(fault.crash_point("step").is_ok());
    assert_eq!(fault.crash_point_hits("step"), 2);
    assert!(matches!(fault.crash_point("step"), Err(FsError::Crashed)));
    assert!(fault.crashed());
    assert_eq!(fault.crash_point_hits("step"), 3);
}

//! FaultFs power cuts keep only durable state: file bytes reach the disk on sync_data/sync_all,
//! directory entries (create, rename, remove) on sync_dir of the parent.
use proptest::prelude::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, Fs, FsError, RealFs};

struct Disk {
    _dir: tempfile::TempDir,
    root: PathBuf,
    fault: FaultFs,
}

fn disk() -> Disk {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    Disk {
        _dir: dir,
        root,
        fault: FaultFs::new(Arc::new(RealFs)),
    }
}

impl Disk {
    fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    /// Creates `name` with `content`, data synced, entry durable.
    fn durable_file(&self, name: &str, content: &[u8]) {
        let mut f = self.fault.create(&self.path(name)).unwrap();
        f.append(content).unwrap();
        f.sync_data().unwrap();
        self.fault.sync_dir(&self.root).unwrap();
    }
}

/// Content of `path` on `fs`, or None if absent.
fn content(fs: &dyn Fs, path: &Path) -> Option<Vec<u8>> {
    match fs.open(path) {
        Ok(f) => {
            let mut buf = vec![0; f.len() as usize];
            f.read_at(0, &mut buf).unwrap();
            Some(buf)
        }
        Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn a_missing_fsync_loses_appended_data() {
    let d = disk();
    d.durable_file("active.log", b"batch-1");
    let mut f = d.fault.open_append(&d.path("active.log")).unwrap();
    f.append(b"batch-2").unwrap(); // acknowledged without sync: the bug this must expose
    let recovered = d.fault.recover();
    assert_eq!(
        content(&*recovered, &d.path("active.log")).unwrap(),
        b"batch-1"
    );
}

#[test]
fn sync_all_is_as_durable_as_sync_data() {
    let d = disk();
    d.durable_file("f", b"a");
    let mut f = d.fault.open_append(&d.path("f")).unwrap();
    f.append(b"b").unwrap();
    f.sync_all().unwrap();
    assert_eq!(content(&*d.fault.recover(), &d.path("f")).unwrap(), b"ab");
}

#[test]
fn a_synced_file_whose_directory_was_never_synced_disappears() {
    let d = disk();
    let mut f = d.fault.create(&d.path("doc-1.pack")).unwrap();
    f.append(b"sealed").unwrap();
    f.sync_all().unwrap();
    assert_eq!(content(&*d.fault.recover(), &d.path("doc-1.pack")), None);
}

#[test]
fn a_synced_entry_whose_data_was_never_synced_is_empty() {
    let d = disk();
    let mut f = d.fault.create(&d.path("doc-1.pack")).unwrap();
    f.append(b"sealed").unwrap();
    d.fault.sync_dir(&d.root).unwrap();
    assert_eq!(
        content(&*d.fault.recover(), &d.path("doc-1.pack")).unwrap(),
        b""
    );
}

#[test]
fn a_missing_dir_sync_loses_the_rename() {
    let d = disk();
    d.durable_file("doc-1.tmp", b"pack");
    d.fault
        .rename(&d.path("doc-1.tmp"), &d.path("doc-1.pack"))
        .unwrap();
    let recovered = d.fault.recover();
    assert_eq!(content(&*recovered, &d.path("doc-1.tmp")).unwrap(), b"pack");
    assert_eq!(content(&*recovered, &d.path("doc-1.pack")), None);
}

#[test]
fn rename_then_sync_dir_survives() {
    let d = disk();
    d.durable_file("doc-1.tmp", b"pack");
    d.fault
        .rename(&d.path("doc-1.tmp"), &d.path("doc-1.pack"))
        .unwrap();
    d.fault.sync_dir(&d.root).unwrap();
    let recovered = d.fault.recover();
    assert_eq!(content(&*recovered, &d.path("doc-1.tmp")), None);
    assert_eq!(
        content(&*recovered, &d.path("doc-1.pack")).unwrap(),
        b"pack"
    );
}

#[test]
fn a_current_swap_is_old_or_new_never_torn() {
    // Manifest publication: write CURRENT.tmp, sync it, rename over CURRENT, sync the directory.
    for sync_dir_after_rename in [false, true] {
        let d = disk();
        d.durable_file("CURRENT", b"MANIFEST-000001");
        let mut tmp = d.fault.create(&d.path("CURRENT.tmp")).unwrap();
        tmp.append(b"MANIFEST-000002").unwrap();
        tmp.sync_data().unwrap();
        d.fault
            .rename(&d.path("CURRENT.tmp"), &d.path("CURRENT"))
            .unwrap();
        if sync_dir_after_rename {
            d.fault.sync_dir(&d.root).unwrap();
        }
        let current = content(&*d.fault.recover(), &d.path("CURRENT")).unwrap();
        let expected: &[u8] = if sync_dir_after_rename {
            b"MANIFEST-000002"
        } else {
            b"MANIFEST-000001"
        };
        assert_eq!(current, expected);
    }
}

#[test]
fn a_remove_without_dir_sync_comes_back() {
    let d = disk();
    d.durable_file("doc-1.pack", b"old");
    d.fault.remove(&d.path("doc-1.pack")).unwrap();
    assert_eq!(
        content(&*d.fault.recover(), &d.path("doc-1.pack")).unwrap(),
        b"old"
    );

    let d = disk();
    d.durable_file("doc-1.pack", b"old");
    d.fault.remove(&d.path("doc-1.pack")).unwrap();
    d.fault.sync_dir(&d.root).unwrap();
    assert_eq!(content(&*d.fault.recover(), &d.path("doc-1.pack")), None);
}

#[test]
fn unsynced_truncations_are_undone() {
    let d = disk();
    d.durable_file("f", b"abcdef");
    let mut f = d.fault.open_append(&d.path("f")).unwrap();
    f.set_len(4).unwrap();
    f.append(b"XY").unwrap(); // rewrites bytes 4..6 after the cut: all-or-nothing
    assert_eq!(
        content(&*d.fault.recover(), &d.path("f")).unwrap(),
        b"abcdef"
    );
}

#[test]
fn a_dir_sync_covers_only_its_own_directory() {
    let d = disk();
    d.fault.create_dir_all(&d.path("docs/segments")).unwrap();
    d.fault
        .create(&d.path("docs/segments/doc-1.pack"))
        .unwrap()
        .sync_data()
        .unwrap();
    d.fault
        .create(&d.path("docs/active.log"))
        .unwrap()
        .sync_data()
        .unwrap();
    d.fault.sync_dir(&d.path("docs")).unwrap();
    let recovered = d.fault.recover();
    assert!(content(&*recovered, &d.path("docs/active.log")).is_some());
    assert!(content(&*recovered, &d.path("docs/segments/doc-1.pack")).is_none());
}

#[test]
fn files_that_existed_before_the_fault_fs_are_durable() {
    let d = disk();
    let mut f = RealFs.create(&d.path("pre")).unwrap();
    f.append(b"on disk").unwrap();
    drop(f);
    d.fault
        .open_append(&d.path("pre"))
        .unwrap()
        .append(b" + unsynced")
        .unwrap();
    RealFs
        .create(&d.path("untouched"))
        .unwrap()
        .append(b"x")
        .unwrap();
    let recovered = d.fault.recover();
    assert_eq!(content(&*recovered, &d.path("pre")).unwrap(), b"on disk");
    assert_eq!(
        content(&*recovered, &d.path("untouched")).unwrap(),
        b"x",
        "paths never touched are left alone"
    );
}

#[test]
fn recover_cuts_the_power_and_is_idempotent() {
    let d = disk();
    d.durable_file("f", b"a");
    let first = d.fault.recover();
    assert!(d.fault.crashed());
    assert!(matches!(d.fault.open(&d.path("f")), Err(FsError::Crashed)));
    first
        .open_append(&d.path("f"))
        .unwrap()
        .append(b"-after")
        .unwrap();
    let second = d.fault.recover();
    assert_eq!(
        content(&*second, &d.path("f")).unwrap(),
        b"a-after",
        "a second recover must not rewind"
    );
}

/// With partial writes on, a crash keeps a seeded random prefix of the unsynced appended bytes.
fn partial_run(seed: u64) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let fault = FaultFs::with_partial_writes(Arc::new(RealFs), seed);
    let path = dir.path().join("active.log");
    let mut f = fault.create(&path).unwrap();
    f.append(b"synced|").unwrap();
    f.sync_data().unwrap();
    fault.sync_dir(dir.path()).unwrap();
    f.append(b"0123456789").unwrap();
    content(&*fault.recover(), &path).unwrap()
}

#[test]
fn partial_writes_keep_a_seeded_prefix_of_unsynced_bytes() {
    let mut lengths = std::collections::BTreeSet::new();
    for seed in 0..64 {
        let got = partial_run(seed);
        assert_eq!(got, partial_run(seed), "seed {seed} must be reproducible");
        assert!(got.starts_with(b"synced|"), "synced bytes are never lost");
        assert!(
            b"synced|0123456789".starts_with(&got),
            "only a prefix survives"
        );
        lengths.insert(got.len());
    }
    assert!(
        lengths.len() > 3,
        "seeds should explore different tear points: {lengths:?}"
    );
}

#[test]
fn partial_writes_never_resurrect_bytes_after_a_truncation() {
    for seed in 0..32 {
        let dir = tempfile::tempdir().unwrap();
        let fault = FaultFs::with_partial_writes(Arc::new(RealFs), seed);
        let path = dir.path().join("f");
        let mut f = fault.create(&path).unwrap();
        f.append(b"abcdef").unwrap();
        f.sync_data().unwrap();
        fault.sync_dir(dir.path()).unwrap();
        f.set_len(2).unwrap();
        f.append(b"ZZ").unwrap();
        assert_eq!(
            content(&*fault.recover(), &path).unwrap(),
            b"abcdef",
            "seed {seed}"
        );
    }
}

// ---- property: recovery is a prefix-consistent subset ----

#[derive(Debug, Clone)]
enum Op {
    Create(usize),
    Append(usize, Vec<u8>),
    Sync(usize),
    SyncDir,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0..3usize).prop_map(Op::Create),
        (0..3usize, prop::collection::vec(any::<u8>(), 1..16)).prop_map(|(i, b)| Op::Append(i, b)),
        (0..3usize).prop_map(Op::Sync),
        Just(Op::SyncDir),
    ]
}

proptest! {
    // Every sync is a real F_FULLFSYNC on macOS, so cases are kept few.
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn recovery_is_a_prefix_consistent_subset(
        ops in prop::collection::vec(op(), 0..40),
        partial in any::<bool>(),
        seed in any::<u64>(),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let fault = if partial { FaultFs::with_partial_writes(Arc::new(RealFs), seed) } else { FaultFs::new(Arc::new(RealFs)) };
        let names = ["a", "b", "c"].map(|n| dir.path().join(n));
        let mut files: [Option<Box<dyn thoth_engine::fs::FsFile>>; 3] = [None, None, None];
        // Facts recorded as the ops run, stated independently of how FaultFs keeps them.
        let mut written: [Vec<u8>; 3] = Default::default();
        let mut synced_len = [0usize; 3];
        let mut created_at = [None::<usize>; 3];
        let mut last_dir_sync = None::<usize>;
        for (step, op) in ops.iter().enumerate() {
            match op {
                Op::Create(i) if files[*i].is_none() => {
                    files[*i] = Some(fault.create(&names[*i]).unwrap());
                    created_at[*i] = Some(step);
                }
                Op::Append(i, bytes) => if let Some(f) = files[*i].as_mut() {
                    f.append(bytes).unwrap();
                    written[*i].extend_from_slice(bytes);
                },
                Op::Sync(i) => if let Some(f) = files[*i].as_ref() {
                    f.sync_data().unwrap();
                    synced_len[*i] = written[*i].len();
                },
                Op::SyncDir => {
                    fault.sync_dir(dir.path()).unwrap();
                    last_dir_sync = Some(step);
                }
                Op::Create(_) => {}
            }
        }
        let recovered = fault.recover();
        for i in 0..3 {
            let entry_durable = matches!((created_at[i], last_dir_sync), (Some(c), Some(s)) if c < s);
            let got = content(&*recovered, &names[i]);
            prop_assert_eq!(got.is_some(), entry_durable, "file {} exists iff a dir sync followed its create", i);
            if let Some(got) = got {
                prop_assert!(written[i].starts_with(&got), "file {}: recovered bytes are a prefix of what was written", i);
                prop_assert!(got.len() >= synced_len[i], "file {}: synced bytes survive", i);
                if !partial {
                    prop_assert_eq!(got.len(), synced_len[i], "file {}: without partial writes nothing unsynced survives", i);
                }
            }
        }
    }
}

/// With partial directory entries on, a crash keeps a seeded subset of the unsynced namespace
/// operations, each whole: a rename is never half applied.
fn entry_run(seed: u64) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let fault = FaultFs::with_partial_dir_entries(Arc::new(RealFs), seed);
    let at = |n: &str| dir.path().join(n);
    let mut a = fault.create(&at("a")).unwrap();
    a.append(b"A").unwrap();
    a.sync_data().unwrap();
    fault.sync_dir(dir.path()).unwrap();
    let mut b = fault.create(&at("b")).unwrap();
    b.append(b"B").unwrap();
    b.sync_data().unwrap();
    fault.rename(&at("a"), &at("c")).unwrap();
    let disk = fault.recover();
    let mut names = disk.list(dir.path()).unwrap();
    names.sort();
    for n in &names {
        let want: &[u8] = if n == "b" { b"B" } else { b"A" };
        assert_eq!(content(&*disk, &at(n)).unwrap(), want, "seed {seed}: {n}");
    }
    names
}

#[test]
fn partial_dir_entries_keep_a_seeded_subset_of_whole_namespace_operations() {
    let mut outcomes = std::collections::BTreeSet::new();
    for seed in 0..64 {
        let got = entry_run(seed);
        assert_eq!(got, entry_run(seed), "seed {seed} must be reproducible");
        outcomes.insert(got.join(","));
    }
    let all: std::collections::BTreeSet<String> = ["a", "a,b", "c", "b,c"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(outcomes, all, "each op survives on its own, renames whole");
}

//! The Collection's field dictionary, a Node's local copy of the Catalog's: append-only names to
//! `u16` ids, taken as given and never assigned, durable before an extension returns, never
//! renumbered, and old-or-new after a power cut at any step.
mod common;
use common::unsynced_fs;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fields::{FieldDictionaryStore, FieldsError};
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_format::limits::{MAX_FIELD_IDS, MAX_FIELD_NAME_BYTES};

const TENANT: u64 = 7;
const COLLECTION: u128 = 0xC011;

fn open(fs: Arc<dyn Fs>, dir: &Path) -> Result<FieldDictionaryStore, FieldsError> {
    FieldDictionaryStore::open(fs, dir, TENANT, COLLECTION)
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

#[test]
fn a_name_s_id_is_its_position_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    assert_eq!(d.names(), Vec::<String>::new());
    d.extend(&names(&["title", "body"])).unwrap();
    d.extend(&names(&["title", "body", "embedding", "new"]))
        .unwrap();
    assert_eq!((d.id("title"), d.id("embedding")), (Some(0), Some(2)));
    let v = d.version();
    d.extend(&names(&["title", "body", "embedding", "new"]))
        .unwrap();
    assert_eq!(d.version(), v, "the names held write nothing");
    drop(d);
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    assert_eq!(d.names(), ["title", "body", "embedding", "new"]);
    assert_eq!(d.name(3).as_deref(), Some("new"));
    assert_eq!(d.version(), v);
    d.extend(&names(&["title", "body", "embedding", "new", "later"]))
        .unwrap();
    assert_eq!(d.id("later"), Some(4));
    let files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(
        files.len() <= 2,
        "old versions are removed, the previous kept: {files:?}"
    );
}

#[test]
fn names_that_would_renumber_an_id_are_refused_and_write_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    d.extend(&names(&["a", "b"])).unwrap();
    let v = d.version();
    for other in [&["b", "a", "c"][..], &["a"], &["a", "c", "b"], &[]] {
        assert!(
            matches!(d.extend(&names(other)), Err(FieldsError::Refused(_))),
            "{other:?} accepted"
        );
    }
    assert_eq!((d.version(), d.names()), (v, names(&["a", "b"])));
    d.extend(&names(&["a", "b", "c"])).unwrap();
}

#[test]
fn the_u16_id_space_and_name_limits_are_refused_and_write_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    for bad in ["", &"x".repeat(MAX_FIELD_NAME_BYTES + 1), "a"] {
        let refused = d.extend(&names(&["a", bad]));
        assert!(matches!(refused, Err(FieldsError::Refused(_))), "{bad:?}");
    }
    assert_eq!(d.version(), 0);
    let mut all: Vec<String> = (0..MAX_FIELD_IDS).map(|i| format!("f{i}")).collect();
    d.extend(&all).unwrap();
    let v = d.version();
    all.push("one-too-many".into());
    assert!(matches!(d.extend(&all), Err(FieldsError::Refused(_))));
    assert_eq!(d.version(), v);
    assert_eq!(d.id("f65535"), Some(65535));
    all.pop();
    d.extend(&all).unwrap();
}

#[test]
fn a_corrupt_newest_version_refuses_to_open_rather_than_lose_names() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    d.extend(&names(&["a"])).unwrap();
    d.extend(&names(&["a", "b"])).unwrap();
    drop(d);
    let newest = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .max()
        .unwrap();
    let mut bytes = std::fs::read(&newest).unwrap();
    let n = bytes.len();
    bytes[n - 6] ^= 1;
    std::fs::write(&newest, bytes).unwrap();
    assert!(matches!(
        open(Arc::new(RealFs), dir.path()),
        Err(FieldsError::Corrupt { .. })
    ));
}

#[test]
fn a_failed_sync_fails_the_store_until_it_is_reopened() {
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let d = open(fault.clone(), dir.path()).unwrap();
    fault.fail_at(OpKind::SyncData, fault.op_count(OpKind::SyncData) + 1);
    assert!(matches!(d.extend(&names(&["a"])), Err(FieldsError::Fs(_))));
    assert!(
        matches!(d.extend(&names(&["a"])), Err(FieldsError::Failed(_))),
        "the store stays failed"
    );
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    d.extend(&names(&["b", "a"])).unwrap();
    assert_eq!((d.id("b"), d.id("a")), (Some(0), Some(1)));
}

/// The three extensions of [`run`].
const EXTENSIONS: [&[&str]; 3] = [&["a", "b"], &["a", "b", "c"], &["a", "b", "c", "d", "e"]];

/// Three extensions; returns the names durable before the power went.
fn run(fs: Arc<dyn Fs>, dir: &Path) -> Vec<String> {
    let mut durable = Vec::new();
    let Ok(d) = open(fs, dir) else {
        return durable;
    };
    for extension in EXTENSIONS {
        match d.extend(&names(extension)) {
            Ok(()) => durable = names(extension),
            Err(_) => return durable,
        }
    }
    durable
}

fn check(fs: Arc<dyn Fs>, dir: &Path, durable: &[String], what: &str) {
    let d = open(fs, dir).unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
    let held = d.names();
    // The old version or the new one: the durable names as a prefix, at most the extension
    // in flight after them.
    assert!(
        held.starts_with(durable),
        "{what}: {held:?} lost {durable:?}"
    );
    assert!(
        held.is_empty() || EXTENSIONS.iter().any(|e| held == names(e)),
        "{what}: {held:?}"
    );
    // The last extension again completes it: nothing was renumbered.
    let all = names(EXTENSIONS[2]);
    d.extend(&all)
        .unwrap_or_else(|e| panic!("{what}: extend: {e}"));
    drop(d);
    let d = open(Arc::new(RealFs), dir).unwrap();
    assert_eq!(d.names(), all, "{what}");
}

#[test]
fn a_crash_at_every_step_of_every_extension_keeps_the_old_or_the_new_version() {
    let (points, counts) = {
        let dir = tempfile::tempdir().unwrap();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        run(fault.clone(), dir.path());
        let points: Vec<(String, u64)> = fault
            .crash_points_seen()
            .into_iter()
            .map(|p| {
                let n = fault.crash_point_hits(&p);
                (p, n)
            })
            .collect();
        let counts: Vec<(OpKind, u64)> = OpKind::ALL
            .iter()
            .map(|&k| (k, fault.op_count(k)))
            .collect();
        (points, counts)
    };
    for p in ["fields.synced", "fields.renamed", "fields.dir_synced"] {
        assert!(
            points.iter().any(|(q, n)| q == p && *n == 3),
            "{p}: {points:?}"
        );
    }
    for seed in 0..3u64 {
        let fault_fs = || Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), seed));
        for (point, n) in &points {
            for nth in 1..=*n {
                let dir = tempfile::tempdir().unwrap();
                let fault = fault_fs();
                fault.arm_crash_point_at(point, nth);
                let durable = run(fault.clone(), dir.path());
                assert!(fault.crashed());
                check(
                    fault.recover(),
                    dir.path(),
                    &durable,
                    &format!("{point} #{nth} seed {seed}"),
                );
            }
        }
        for (op, n) in &counts {
            for nth in 1..=*n {
                let dir = tempfile::tempdir().unwrap();
                let fault = fault_fs();
                fault.crash_at(*op, nth);
                let durable = run(fault.clone(), dir.path());
                check(
                    fault.recover(),
                    dir.path(),
                    &durable,
                    &format!("{op:?} #{nth} seed {seed}"),
                );
            }
        }
    }
}

#[test]
fn a_failed_cleanup_after_the_version_is_durable_neither_fails_nor_poisons() {
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let d = open(fault.clone(), dir.path()).unwrap();
    d.extend(&names(&["a"])).unwrap();
    // The list that finds old versions to remove runs after fields.dir_synced.
    fault.fail_at(OpKind::List, fault.op_count(OpKind::List) + 1);
    d.extend(&names(&["a", "b"]))
        .expect("the new version is durable");
    d.extend(&names(&["a", "b", "c"]))
        .expect("and the store keeps working");
    assert_eq!(d.id("c"), Some(2));
}

#[test]
fn a_dictionary_of_another_collection_refuses_to_open() {
    let dir = tempfile::tempdir().unwrap();
    open(Arc::new(RealFs), dir.path())
        .unwrap()
        .extend(&names(&["a"]))
        .unwrap();
    assert!(matches!(
        FieldDictionaryStore::open(Arc::new(RealFs), dir.path(), TENANT, COLLECTION + 1),
        Err(FieldsError::Corrupt { .. })
    ));
}

#[test]
fn only_the_newest_two_versions_stay_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    for n in 1..=4 {
        d.extend(&names(&["a", "b", "c", "d"][..n])).unwrap();
    }
    let mut files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files, vec!["fields-000003.dict", "fields-000004.dict"]);
}

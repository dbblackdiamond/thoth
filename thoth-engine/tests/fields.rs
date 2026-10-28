//! The Collection's field dictionary: append-only names to `u16` ids, durable before an id is
//! handed out, never renumbered, and old-or-new after a power cut at any step.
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

#[test]
fn names_get_dense_ids_in_order_and_keep_them_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    assert_eq!(d.resolve(&["title", "body"]).unwrap(), vec![0, 1]);
    assert_eq!(
        d.resolve(&["body", "embedding", "title"]).unwrap(),
        vec![1, 2, 0]
    );
    assert_eq!(d.resolve(&["new", "new"]).unwrap(), vec![3, 3]);
    let v = d.version();
    assert_eq!(d.resolve(&["title"]).unwrap(), vec![0]);
    assert_eq!(d.version(), v, "resolving known names writes nothing");
    drop(d);
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    assert_eq!(d.id("embedding"), Some(2));
    assert_eq!(d.name(3).as_deref(), Some("new"));
    assert_eq!(d.version(), v);
    assert_eq!(d.resolve(&["later"]).unwrap(), vec![4]);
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
fn the_u16_id_space_and_name_limits_are_refused_and_write_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    let names: Vec<String> = (0..MAX_FIELD_IDS).map(|i| format!("f{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    d.resolve(&refs).unwrap();
    let v = d.version();
    for bad in [
        "one-too-many".to_string(),
        String::new(),
        "x".repeat(MAX_FIELD_NAME_BYTES + 1),
    ] {
        assert!(
            matches!(d.resolve(&[&bad]), Err(FieldsError::Refused(_))),
            "{bad:?} accepted"
        );
    }
    assert_eq!(d.version(), v);
    assert_eq!(d.id("f65535"), Some(65535));
}

#[test]
fn a_corrupt_newest_version_refuses_to_open_rather_than_lose_names() {
    let dir = tempfile::tempdir().unwrap();
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    d.resolve(&["a"]).unwrap();
    d.resolve(&["b"]).unwrap();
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
    assert!(matches!(d.resolve(&["a"]), Err(FieldsError::Fs(_))));
    assert!(
        matches!(d.resolve(&["a"]), Err(FieldsError::Failed(_))),
        "the store stays failed"
    );
    let d = open(Arc::new(RealFs), dir.path()).unwrap();
    assert_eq!(d.resolve(&["b", "a"]).unwrap(), vec![0, 1]);
}

/// Three appends; returns every `(name, id)` handed out before the power went.
fn run(fs: Arc<dyn Fs>, dir: &Path) -> Vec<(String, u16)> {
    let mut handed = Vec::new();
    let Ok(d) = open(fs, dir) else { return handed };
    for names in [&["a", "b"][..], &["c"], &["b", "d", "e"]] {
        match d.resolve(names) {
            Ok(ids) => handed.extend(names.iter().map(|n| n.to_string()).zip(ids)),
            Err(_) => return handed,
        }
    }
    handed
}

fn check(fs: Arc<dyn Fs>, dir: &Path, handed: &[(String, u16)], what: &str) {
    let d = open(fs, dir).unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
    for (name, id) in handed {
        assert_eq!(d.id(name), Some(*id), "{what}: {name} lost or renumbered");
    }
    // A complete rerun assigns the same ids: nothing was renumbered.
    drop(d);
    let all = run(Arc::new(RealFs), dir);
    let expected: Vec<(String, u16)> = [("a", 0), ("b", 1), ("c", 2), ("b", 1), ("d", 3), ("e", 4)]
        .into_iter()
        .map(|(n, i)| (n.to_string(), i))
        .collect();
    assert_eq!(all, expected, "{what}");
}

#[test]
fn a_crash_at_every_step_of_every_append_keeps_the_old_or_the_new_version() {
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
                let handed = run(fault.clone(), dir.path());
                assert!(fault.crashed());
                check(
                    fault.recover(),
                    dir.path(),
                    &handed,
                    &format!("{point} #{nth} seed {seed}"),
                );
            }
        }
        for (op, n) in &counts {
            for nth in 1..=*n {
                let dir = tempfile::tempdir().unwrap();
                let fault = fault_fs();
                fault.crash_at(*op, nth);
                let handed = run(fault.clone(), dir.path());
                check(
                    fault.recover(),
                    dir.path(),
                    &handed,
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
    d.resolve(&["a"]).unwrap();
    // The list that finds old versions to remove runs after fields.dir_synced.
    fault.fail_at(OpKind::List, fault.op_count(OpKind::List) + 1);
    assert_eq!(d.resolve(&["b"]).unwrap(), vec![1], "the new id is durable");
    assert_eq!(
        d.resolve(&["c"]).unwrap(),
        vec![2],
        "and the store keeps working"
    );
}

#[test]
fn a_dictionary_of_another_collection_refuses_to_open() {
    let dir = tempfile::tempdir().unwrap();
    open(Arc::new(RealFs), dir.path())
        .unwrap()
        .resolve(&["a"])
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
    for n in ["a", "b", "c", "d"] {
        d.resolve(&[n]).unwrap();
    }
    let mut files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files, vec!["fields-000003.dict", "fields-000004.dict"]);
}

//! Power cuts while the catalog changes. The store keeps the old or the new version at every
//! filesystem operation of a commit, of its open and of the conversion of a data directory of
//! before, and a Server restarted after a cut at each step of a create reaches the committed
//! state through its reconcile.
mod common;
use common::*;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_server::catalog::{
    shard_ranges, Catalog, CatalogStore, Change, Collection, CollectionState, FieldDecl,
};
use thoth_server::coordinator::{CollectionDecl, CollectionInfo, Coordinator};
use uuid::Uuid;

fn collection(i: usize) -> Collection {
    Collection {
        tenant_id: 1,
        name: format!("c{i}"),
        id: Uuid::from_u128(i as u128),
        state: CollectionState::Active,
        shards: shard_ranges(2),
        fields: BTreeMap::from([("title".to_string(), FieldDecl::default())]),
        dropped_fields: Default::default(),
        version: i as u64 + 1,
    }
}

fn open(fs: Arc<dyn Fs>, dir: &Path) -> Option<CatalogStore> {
    CatalogStore::open(fs, dir, Default::default()).ok()
}

/// Commits creates until the catalog holds three Collections; returns how many it held when
/// the last acknowledged commit returned.
fn commits(fs: Arc<dyn Fs>, dir: &Path) -> usize {
    let Some(store) = open(fs, dir) else {
        return 0;
    };
    let mut held = store.snapshot().collections.len();
    while held < 3 {
        if store.commit(Change::Create(collection(held))).is_err() {
            break;
        }
        held += 1;
    }
    held
}

fn check_store(fs: Arc<dyn Fs>, dir: &Path, acknowledged: usize, what: &str) {
    let store = open(Arc::clone(&fs), dir).unwrap_or_else(|| panic!("{what}: reopen"));
    let catalog = store.snapshot();
    let held = catalog.collections.len();
    // Old or new: every acknowledged commit, and at most the one in flight after it.
    assert!(
        held == acknowledged || held == acknowledged + 1,
        "{what}: {acknowledged} acknowledged, {held} held"
    );
    let expected: Vec<Collection> = (0..held).map(collection).collect();
    assert_eq!(
        (catalog.version, &catalog.collections),
        (held as u64, &expected),
        "{what}"
    );
    drop(store);
    assert_eq!(commits(fs, dir), 3, "{what}: the rerun completes");
}

#[test]
fn a_crash_at_every_step_of_every_commit_keeps_the_old_or_the_new_version() {
    let (points, counts) = {
        let dir = tempfile::tempdir().unwrap();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        assert_eq!(commits(fault.clone(), dir.path()), 3);
        let points: Vec<(String, u64)> = (fault.crash_points_seen().into_iter())
            .map(|p| {
                let n = fault.crash_point_hits(&p);
                (p, n)
            })
            .collect();
        let counts: Vec<(OpKind, u64)> = (OpKind::ALL.iter())
            .map(|&k| (k, fault.op_count(k)))
            .collect();
        (points, counts)
    };
    // The Node's id, then the Raft log: its first writes at the open, then one per commit.
    let names: Vec<&str> = points.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(
        names,
        [
            "node.synced",
            "node.renamed",
            "node.dir_synced",
            "catalog.synced",
            "catalog.renamed",
            "catalog.dir_synced"
        ]
    );
    let hits: Vec<u64> = points.iter().map(|(_, n)| *n).collect();
    assert!(hits[..3] == [1; 3] && hits[3..].iter().all(|n| *n == hits[3]) && hits[3] > 3);
    for seed in 0..3u64 {
        let fault_fs = || Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), seed));
        for (point, n) in &points {
            for nth in 1..=*n {
                let dir = tempfile::tempdir().unwrap();
                let fault = fault_fs();
                fault.arm_crash_point_at(point, nth);
                let acknowledged = commits(fault.clone(), dir.path());
                assert!(fault.crashed());
                let what = format!("{point} #{nth} seed {seed}");
                check_store(fault.recover(), dir.path(), acknowledged, &what);
            }
        }
        for (op, n) in &counts {
            for nth in 1..=*n {
                let dir = tempfile::tempdir().unwrap();
                let fault = fault_fs();
                fault.crash_at(*op, nth);
                let acknowledged = commits(fault.clone(), dir.path());
                let what = format!("{op:?} #{nth} seed {seed}");
                check_store(fault.recover(), dir.path(), acknowledged, &what);
            }
        }
    }
}

fn decl() -> CollectionDecl {
    serde_json::from_value(articles(2)).unwrap()
}

/// Starts a Server's coordinator and creates the Collection, the power cut at the `nth` hit of
/// the crash point `cut` after the start; `None` if the power went.
fn create(fs: Arc<FaultFs>, dir: &Path, cut: Option<(&str, u64)>) -> Option<CollectionInfo> {
    let coordinator = Arc::new(Coordinator::open(fs.clone(), &config(dir)).unwrap());
    if let Some((point, nth)) = cut {
        fs.arm_crash_point_at(point, fs.crash_point_hits(point) + nth);
    }
    runtime()
        .block_on(coordinator.create_collection("default", decl()))
        .ok()
}

/// A create cut at the crash point `point`, hit `nth` after the start, then a restart on what
/// the cut left: the reconcile at start reaches the committed state, with or without the
/// Collection.
fn cut_then_restart(point: &str, nth: u64, committed: bool) {
    let what = format!("{point} #{nth}");
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    assert_eq!(
        create(fault.clone(), dir.path(), Some((point, nth))),
        None,
        "{what}"
    );
    assert!(fault.crashed(), "{what}");
    let fs = fault.recover();

    let coordinator = Coordinator::open(Arc::clone(&fs), &config(dir.path()))
        .unwrap_or_else(|e| panic!("{what}: restart: {e}"));
    assert_eq!(coordinator.not_open(), [], "{what}");
    let held = runtime()
        .block_on(coordinator.list_collections("default"))
        .unwrap();
    assert_eq!(held.len(), usize::from(committed), "{what}");
    for c in &held {
        // Both Shards are open with every declared definition registered.
        assert_eq!((c.name.as_str(), c.shards), ("articles", 2), "{what}");
        let states: Vec<_> = c.fields.values().filter_map(|f| f.index_state).collect();
        assert_eq!(states, ["active"; 5], "{what}");
    }
    drop(coordinator);
    // The same create again returns the committed Collection, or creates it.
    let fs = Arc::new(FaultFs::new(fs));
    let again = create(fs, dir.path(), None).unwrap_or_else(|| panic!("{what}: create again"));
    assert!(held.is_empty() || held[0] == again, "{what}");
}

#[test]
fn a_create_cut_at_each_write_point_is_finished_by_the_reconcile_at_the_next_start() {
    // The points of one create, in order: the catalog write, then the reconcile's field
    // dictionary write and its two Shards' first files.
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let coordinator = Arc::new(Coordinator::open(fault.clone(), &config(dir.path())).unwrap());
    let started = fault.crash_points_seen();
    let before = fault.crash_point_hits("catalog.dir_synced");
    let created = coordinator.create_collection("default", decl());
    runtime().block_on(created).unwrap();
    drop(coordinator);
    assert_eq!(
        fault.crash_point_hits("catalog.dir_synced"),
        before + 1,
        "one catalog write"
    );
    let seen = fault.crash_points_seen()[started.len()..].to_vec();
    let cuts = [
        ("catalog.synced", 1, false),
        ("catalog.renamed", 1, false),
        ("catalog.dir_synced", 1, true),
        ("fields.synced", 1, true),
        ("fields.renamed", 1, true),
        ("fields.dir_synced", 1, true),
        // The first Shard half created; the first created and the second half created.
        ("active.renamed", 1, true),
        ("active.renamed", 2, true),
    ];
    let first: Vec<&str> = cuts[3..6].iter().map(|c| c.0).collect();
    assert_eq!(seen[..3], first, "the field dictionary is written first");
    assert_eq!(fault.crash_point_hits("active.renamed"), 2, "one per Shard");
    // Creating a Shard syncs its fjall keyspaces for real, about two seconds each: in parallel.
    std::thread::scope(|s| {
        for (point, nth, committed) in cuts {
            s.spawn(move || cut_then_restart(point, nth, committed));
        }
    });
}

/// `catalog` as a Server of before wrote it, as `catalog-{version:06}` in `dir`: its CRC-32C on
/// a line, then its JSON.
fn write_file_of_before(dir: &Path, catalog: &Catalog) {
    let mut json = serde_json::to_value(catalog).unwrap();
    json.as_object_mut().unwrap().remove("nodes");
    let json = serde_json::to_vec(&json).unwrap();
    let mut bytes = format!("{:08x}\n", crc32c::crc32c(&json)).into_bytes();
    bytes.extend_from_slice(&json);
    let name = format!("catalog-{:06}", catalog.version);
    std::fs::write(dir.join(name), bytes).unwrap();
}

/// The catalog files of a data directory of before: versions 1 and 2, the second holding two
/// Collections.
fn directory_of_before(dir: &Path) -> Catalog {
    let mut catalog = Catalog::default();
    for i in 0..2 {
        catalog.version += 1;
        catalog.collections.push(collection(i));
        write_file_of_before(dir, &catalog);
    }
    catalog
}

#[test]
fn a_cut_at_every_step_of_a_conversion_reopens_unconverted_or_converted() {
    let counts: Vec<(OpKind, u64)> = {
        let dir = tempfile::tempdir().unwrap();
        directory_of_before(dir.path());
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        drop(open(fault.clone(), dir.path()).unwrap());
        (OpKind::ALL.iter())
            .map(|&k| (k, fault.op_count(k)))
            .collect()
    };
    for seed in 0..3u64 {
        for (op, n) in &counts {
            for nth in 1..=*n {
                let what = format!("{op:?} #{nth} seed {seed}");
                let dir = tempfile::tempdir().unwrap();
                let before = directory_of_before(dir.path());
                let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), seed));
                fault.crash_at(*op, nth);
                drop(open(fault.clone(), dir.path()));
                let fs = fault.recover();
                // Converted at the cut, or now: from the newest file, once.
                let store =
                    open(Arc::clone(&fs), dir.path()).unwrap_or_else(|| panic!("{what}: reopen"));
                let catalog = store.snapshot();
                assert_eq!(
                    (catalog.version, &catalog.collections),
                    (2, &before.collections),
                    "{what}"
                );
                assert_eq!(catalog.nodes.len(), 1, "{what}");
                let names = fs.list(dir.path()).unwrap();
                let left = names.iter().filter(|n| n.starts_with("catalog-"));
                assert_eq!(left.count(), 0, "{what}: {names:?}");
                let created = store.commit(Change::Create(collection(2)));
                assert_eq!(created.unwrap(), 3, "{what}");
                drop(store);
                let store = open(fs, dir.path()).unwrap();
                assert_eq!(store.snapshot().version, 3, "{what}");
            }
        }
    }
}

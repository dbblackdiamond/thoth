//! Power cuts while the catalog changes. The store keeps the old or the new version at every
//! filesystem operation of a commit, and a Server restarted after a cut at each step of a
//! create reaches the committed state through its reconcile.
mod common;
use common::*;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_server::catalog::{
    shard_ranges, Catalog, CatalogStore, Collection, CollectionState, FieldDecl,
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

/// Commits versions until the catalog holds three Collections; returns how many it held when
/// the last acknowledged commit returned.
fn commits(fs: Arc<dyn Fs>, dir: &Path) -> usize {
    let Ok(store) = CatalogStore::open(fs, dir) else {
        return 0;
    };
    let mut held = store.snapshot().collections.len();
    while held < 3 {
        let mut next = Catalog::clone(&store.snapshot());
        next.version += 1;
        next.collections.push(collection(held));
        if store.commit(next).is_err() {
            break;
        }
        held += 1;
    }
    held
}

fn check_store(fs: Arc<dyn Fs>, dir: &Path, acknowledged: usize, what: &str) {
    let store =
        CatalogStore::open(Arc::clone(&fs), dir).unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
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
    let names: Vec<&str> = points.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(
        names,
        ["catalog.synced", "catalog.renamed", "catalog.dir_synced"]
    );
    assert!(points.iter().all(|(_, n)| *n == 3), "{points:?}");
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

/// Starts a Server's coordinator and creates the Collection; `None` if the power went first.
fn create(fs: Arc<dyn Fs>, dir: &Path) -> Option<CollectionInfo> {
    let coordinator = Arc::new(Coordinator::open(fs, &config(dir)).ok()?);
    runtime()
        .block_on(coordinator.create_collection("default", decl()))
        .ok()
}

/// A create cut at the crash point `point`, hit `nth`, then a restart on what the cut left:
/// the reconcile at start reaches the committed state, with or without the Collection.
fn cut_then_restart(point: &str, nth: u64, committed: bool) {
    let what = format!("{point} #{nth}");
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    fault.arm_crash_point_at(point, nth);
    assert_eq!(create(fault.clone(), dir.path()), None, "{what}");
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
    let again = create(fs, dir.path()).unwrap_or_else(|| panic!("{what}: create again"));
    assert!(held.is_empty() || held[0] == again, "{what}");
}

#[test]
fn a_create_cut_at_each_write_point_is_finished_by_the_reconcile_at_the_next_start() {
    // The points of one create, in order: the catalog write, then the reconcile's field
    // dictionary write and its two Shards' first files.
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    assert!(create(fault.clone(), dir.path()).is_some());
    let seen = fault.crash_points_seen();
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
    let first: Vec<&str> = cuts[..6].iter().map(|c| c.0).collect();
    assert_eq!(
        seen[..6],
        first,
        "the catalog is written before anything else"
    );
    assert_eq!(fault.crash_point_hits("active.renamed"), 2, "one per Shard");
    // Creating a Shard syncs its fjall keyspaces for real, about two seconds each: in parallel.
    std::thread::scope(|s| {
        for (point, nth, committed) in cuts {
            s.spawn(move || cut_then_restart(point, nth, committed));
        }
    });
}

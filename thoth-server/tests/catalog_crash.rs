//! Power cuts while the catalog changes. The store keeps the old or the new version at every
//! filesystem operation of a commit, of its open and of the conversion of a data directory of
//! before, whose Collections are placed on its one Node, and a Server restarted after a cut at
//! each step of a create reaches the committed state through its reconcile. A field's id is the one the Catalog change that declared it
//! assigned, in the Catalog and in its Node's local copy, after a cut between the two writes;
//! a Collection of before keeps the ids its local copy gave, whatever cut its first start meets.
mod common;
use common::*;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fields::FieldDictionaryStore;
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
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
        replicas: 1,
        min_in_sync: 1,
        fields: BTreeMap::from([("title".to_string(), FieldDecl::default())]),
        dropped_fields: Default::default(),
        field_ids: None,
        active: Vec::new(),
        reported: Default::default(),
        codebooks: Default::default(),
        version: i as u64 + 1,
    }
}

fn creating(collection: Collection) -> Change {
    Change::Create {
        collection,
        max_collections: u32::MAX,
    }
}

/// `c` as the Catalog of one Node, `node`, records it: every Shard placed there.
fn placed(mut c: Collection, node: Uuid) -> Collection {
    c.shards.iter_mut().for_each(|s| s.place(node));
    c
}

fn open(fs: Arc<dyn Fs>, dir: &Path) -> Option<CatalogStore> {
    CatalogStore::open(fs, dir, Default::default(), Default::default()).ok()
}

/// Commits creates until the catalog holds three Collections; returns how many it held when
/// the last acknowledged commit returned.
fn commits(fs: Arc<dyn Fs>, dir: &Path) -> usize {
    let Some(store) = open(fs, dir) else {
        return 0;
    };
    let mut held = store.snapshot().collections.len();
    while held < 3 {
        if store.commit(creating(collection(held))).is_err() {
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
    let node = *catalog.nodes.keys().next().unwrap();
    let expected: Vec<Collection> = (0..held).map(|i| placed(collection(i), node)).collect();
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
    // The Node's id, then the Raft log: its first writes at the open, then one per commit; then
    // the entry the Catalog read is applied through, at the first read of each (RG5).
    let names: Vec<&str> = points.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(
        names,
        [
            "node.synced",
            "node.renamed",
            "node.dir_synced",
            "catalog.synced",
            "catalog.renamed",
            "catalog.dir_synced",
            "committed.synced",
            "committed.renamed",
            "committed.dir_synced"
        ]
    );
    let hits: Vec<u64> = points.iter().map(|(_, n)| *n).collect();
    let same = |h: &[u64]| h.iter().all(|n| *n == h[0]);
    assert!(
        hits[..3] == [1; 3] && same(&hits[3..6]) && hits[3] > 3,
        "{points:?}"
    );
    assert!(same(&hits[6..]) && hits[6] > 0, "{points:?}");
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
    for c in json["collections"].as_array_mut().unwrap() {
        c.as_object_mut().unwrap().remove("field_ids");
    }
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
                assert_eq!(catalog.nodes.len(), 1, "{what}");
                // Placed on its one Node.
                let node = *catalog.nodes.keys().next().unwrap();
                let converted: Vec<Collection> = (before.collections.iter())
                    .map(|c| placed(c.clone(), node))
                    .collect();
                assert_eq!(
                    (catalog.version, &catalog.collections),
                    (2, &converted),
                    "{what}"
                );
                let names = fs.list(dir.path()).unwrap();
                let left = names.iter().filter(|n| n.starts_with("catalog-"));
                assert_eq!(left.count(), 0, "{what}: {names:?}");
                let created = store.commit(creating(collection(2)));
                assert_eq!(created.unwrap(), 3, "{what}");
                drop(store);
                let store = open(fs, dir.path()).unwrap();
                assert_eq!(store.snapshot().version, 3, "{what}");
            }
        }
    }
}

/// The local copy of `c`'s field dictionary, as its Node's disk holds it.
fn local_names(fs: Arc<dyn Fs>, dir: &Path, c: &Collection) -> Vec<String> {
    let fields = dir
        .join("collections")
        .join(c.id.to_string())
        .join("fields");
    let local = FieldDictionaryStore::open(fs, &fields, c.tenant_id, c.id.as_u128());
    local.unwrap().names()
}

/// A restart after a cut: every Shard opens, and each Collection's local copy of its field
/// dictionary is the Catalog's. Returns the Catalog.
fn restart(fs: Arc<dyn Fs>, dir: &Path, what: &str) -> Arc<Catalog> {
    let coordinator = Coordinator::open(Arc::clone(&fs), &config(dir))
        .unwrap_or_else(|e| panic!("{what}: restart: {e}"));
    assert_eq!(coordinator.not_open(), [], "{what}");
    let catalog = coordinator.catalog();
    drop(coordinator);
    for c in &catalog.collections {
        assert_eq!(
            local_names(Arc::clone(&fs), dir, c),
            c.field_names(),
            "{what}"
        );
    }
    catalog
}

/// An alter declaring `abstract`, cut at the crash point `point` hit `nth` after the create,
/// then a restart on what the cut left: the field holds the id the committed change assigned,
/// in the Catalog and in the local copy, or is not declared.
fn alter_cut_then_restart(point: &str, nth: u64, committed: bool) {
    let what = format!("{point} #{nth}");
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let coordinator = Arc::new(Coordinator::open(fault.clone(), &config(dir.path())).unwrap());
    let decl = serde_json::from_value(articles(1)).unwrap();
    runtime()
        .block_on(coordinator.create_collection("default", decl))
        .unwrap();
    fault.arm_crash_point_at(point, fault.crash_point_hits(point) + nth);
    let alter = json!({ "put_fields": { "abstract": { "text": {} } } });
    let alter = serde_json::from_value(alter).unwrap();
    let altered = coordinator.alter_collection("default", "articles", alter);
    assert!(runtime().block_on(altered).is_err(), "{what}");
    assert!(fault.crashed(), "{what}");
    drop(coordinator);
    let catalog = restart(fault.recover(), dir.path(), &what);
    let ids = catalog.collections[0].field_ids.as_ref().unwrap();
    // The create's six fields took 0 to 5, in name order; the alter's the next.
    assert_eq!(ids.len(), 6 + usize::from(committed), "{what}");
    assert_eq!(
        ids.get("abstract").copied(),
        committed.then_some(6),
        "{what}"
    );
}

#[test]
fn a_cut_between_an_alter_s_catalog_change_and_its_local_dictionary_write_is_repaired_at_restart() {
    let cuts = [
        ("catalog.synced", 1, false),
        ("catalog.renamed", 1, false),
        ("catalog.dir_synced", 1, true),
        ("fields.synced", 1, true),
        ("fields.renamed", 1, true),
        ("fields.dir_synced", 1, true),
    ];
    std::thread::scope(|s| {
        for (point, nth, committed) in cuts {
            s.spawn(move || alter_cut_then_restart(point, nth, committed));
        }
    });
}

/// A data directory of before holding `articles`, which declares `title`, `body` and `author`
/// and dropped `subtitle`. Its local field dictionary gave `title`, `subtitle` and `body` their
/// ids in the order they were declared, not in name order, and lacks `author`: the Server of
/// before was cut between the catalog write that declared it and its reconcile.
fn articles_of_before(dir: &Path) {
    let fields = ["title", "body", "author"].map(|n| (n.to_string(), FieldDecl::default()));
    let articles = Collection {
        tenant_id: 1,
        name: "articles".into(),
        id: Uuid::from_u128(0xA27),
        state: CollectionState::Active,
        shards: shard_ranges(1),
        replicas: 1,
        min_in_sync: 1,
        fields: BTreeMap::from(fields),
        dropped_fields: BTreeSet::from(["subtitle".to_string()]),
        field_ids: None,
        active: Vec::new(),
        reported: Default::default(),
        codebooks: Default::default(),
        version: 1,
    };
    let fields = dir.join("collections").join(articles.id.to_string());
    let local = FieldDictionaryStore::open(
        Arc::new(RealFs),
        &fields.join("fields"),
        1,
        articles.id.as_u128(),
    );
    let names = ["title", "subtitle", "body"].map(String::from);
    local.unwrap().extend(&names).unwrap();
    let catalog = Catalog {
        version: 1,
        collections: vec![articles],
        ..Default::default()
    };
    write_file_of_before(dir, &catalog);
}

#[test]
fn a_collection_of_before_keeps_its_field_ids_whatever_cut_its_first_start_meets() {
    // The local copy's ids, and the next for `author`.
    let kept = ["title", "subtitle", "body", "author"].map(String::from);
    // The writes of the first start, after the conversion: the Raft log's first, the raise of
    // the cluster level, which is version 2 of a Catalog converted at version 1, the change
    // that records the local copy in the Catalog, version 3, then the local write of `author`.
    let points = {
        let dir = tempfile::tempdir().unwrap();
        articles_of_before(dir.path());
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let coordinator = Coordinator::open(fault.clone(), &config(dir.path())).unwrap();
        assert_eq!(coordinator.not_open(), []);
        let articles = &coordinator.catalog().collections[0];
        assert_eq!(
            (articles.field_names(), articles.version),
            (kept.to_vec(), 3)
        );
        assert!(coordinator.catalog().level.is_some());
        drop(coordinator);
        let catalog = ["catalog.synced", "catalog.renamed", "catalog.dir_synced"];
        let fields = ["fields.synced", "fields.renamed", "fields.dir_synced"];
        let points = catalog.into_iter().chain(fields);
        points
            .map(|p| (p, fault.crash_point_hits(p)))
            .collect::<Vec<_>>()
    };
    assert!(points.iter().all(|(_, n)| *n > 0), "{points:?}");
    std::thread::scope(|s| {
        for &(point, hits) in &points {
            for nth in 1..=hits {
                let kept = kept.clone();
                s.spawn(move || {
                    let what = format!("{point} #{nth}");
                    let dir = tempfile::tempdir().unwrap();
                    articles_of_before(dir.path());
                    let fault = Arc::new(FaultFs::new(unsynced_fs()));
                    fault.arm_crash_point_at(point, nth);
                    drop(Coordinator::open(fault.clone(), &config(dir.path())));
                    assert!(fault.crashed(), "{what}");
                    let catalog = restart(fault.recover(), dir.path(), &what);
                    assert_eq!(catalog.collections[0].field_names(), kept, "{what}");
                });
            }
        }
    });
}

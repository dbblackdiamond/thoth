//! Drop Collection: through the API router, and cut by a power cut at each step of its task,
//! after which the reconcile at the next start leaves nothing of the Collection behind.
mod common;
use axum::http::StatusCode;
use common::*;
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::fs::{FaultFs, OpKind, RealFs};
use thoth_engine::log::ShardIdentity;
use thoth_server::coordinator::Coordinator;
use thoth_server::http;
use uuid::Uuid;

const ARTICLES: &str = "/v1/tenants/default/collections/articles";

/// Nothing of the Collection `id`, of `shards` Shards, is left: no files, no keyspaces in the
/// Engine's Database. The Engine must be closed.
fn nothing_left(dir: &Path, id: Uuid, shards: u32, what: &str) {
    let files = dir.join("collections").join(id.to_string());
    assert!(!files.exists(), "{what}: {} is left", files.display());
    let db = fjall::Database::builder(dir.join("directories"))
        .open()
        .unwrap();
    for shard_id in 1..=shards {
        let identity = ShardIdentity {
            tenant_id: 1,
            collection_id: id.as_u128(),
            shard_id,
        };
        for directory in ["ops", "pk", "vis"] {
            let name = identity.keyspace_name(directory);
            assert!(
                !db.keyspace_exists(&name),
                "{what}: keyspace {name} is left"
            );
        }
    }
}

#[test]
fn a_dropped_collection_answers_dropping_then_not_found_and_its_name_is_created_anew() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime();
    let telemetry = global_telemetry();
    let coordinator = Arc::new(Coordinator::open(Arc::new(RealFs), &config(dir.path())).unwrap());
    let router = http::router(Arc::clone(&coordinator));
    let id = rt.block_on(async {
        let collections = "/v1/tenants/default/collections";
        let (status, created) = call(&router, "POST", collections, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        let created_id = created["id"].as_str().unwrap();
        let open = |shard_id| shard_open(telemetry, created_id, shard_id);
        assert_eq!((open(1), open(2)), (Some(1.0), Some(1.0)));
        let document = json!({ "fields": { "title": "a title" } }).to_string();
        let doc = format!("{ARTICLES}/documents/doc-1");
        assert_eq!(
            call(&router, "PUT", &doc, &document).await.0,
            StatusCode::OK
        );

        let (status, dropping) = call(&router, "DELETE", ARTICLES, "").await;
        assert_eq!(status, StatusCode::ACCEPTED, "{dropping}");
        assert_eq!(
            (&dropping["id"], &dropping["state"]),
            (&created["id"], &json!("dropping"))
        );
        let (status, _) = call(&router, "GET", &doc, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        // A client waits for the drop by getting the Collection until it is not found.
        let started = Instant::now();
        loop {
            let (status, got) = call(&router, "GET", ARTICLES, "").await;
            if status == StatusCode::NOT_FOUND {
                break;
            }
            assert_eq!(got["state"], "dropping");
            assert!(started.elapsed() < Duration::from_secs(60), "the drop ends");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // The series stay until the Server restarts, at 0: the Shards are closed.
        assert_eq!((open(1), open(2)), (Some(0.0), Some(0.0)));
        let (status, _) = call(&router, "DELETE", ARTICLES, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, again) = call(&router, "POST", collections, &articles(2).to_string()).await;
        assert_eq!(status, StatusCode::CREATED, "{again}");
        assert_ne!(again["id"], created["id"]);
        assert_eq!(
            call(&router, "GET", &doc, "").await.0,
            StatusCode::NOT_FOUND
        );
        created["id"].as_str().unwrap().parse::<Uuid>().unwrap()
    });
    drop((router, coordinator, rt));
    nothing_left(dir.path(), id, 2, "after the drop");
}

/// Waits for the drop task to end: the Collection is gone, or `crashed` says the cut crashed
/// it. Dropping the runtime is not enough: a blocking task that has not started by then never
/// runs (tokio cancels a queued blocking task whose idle worker wakes after the shutdown).
fn wait_for_drop(coordinator: &Coordinator, crashed: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !(crashed() || coordinator.catalog().collections.is_empty()) {
        assert!(Instant::now() < deadline, "the drop task did not end");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Where a drop is cut, counted from the end of the create: the `nth` hit of a crash point or
/// the `nth` filesystem operation of a kind.
#[derive(Debug, Clone, Copy)]
enum Cut {
    Point(&'static str, u64),
    Op(OpKind, u64),
}

/// Creates the Collection, cuts the power at `cut` while it is dropped, then restarts on what
/// the cut left. With the drop `committed` the reconcile at start finishes it; without, the
/// Collection is active and a drop again finishes. Either way nothing of it is left.
fn drop_cut_then_restart(cut: Cut, committed: bool) {
    let what = format!("{cut:?}");
    let dir = tempfile::tempdir().unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let rt = runtime();
    let coordinator = Arc::new(Coordinator::open(fault.clone(), &config(dir.path())).unwrap());
    let decl = serde_json::from_value(articles(2)).unwrap();
    let created = rt
        .block_on(coordinator.create_collection("default", decl))
        .unwrap();
    match cut {
        Cut::Point(point, nth) => {
            fault.arm_crash_point_at(point, fault.crash_point_hits(point) + nth)
        }
        Cut::Op(op, nth) => fault.crash_at(op, fault.op_count(op) + nth),
    }
    let _ = rt.block_on(coordinator.drop_collection("default", "articles"));
    wait_for_drop(&coordinator, || fault.crashed());
    // Dropping the runtime waits for the drop task, which has started, to return.
    drop((coordinator, rt));
    assert!(fault.crashed(), "{what}");
    let fs = fault.recover();

    let coordinator = Coordinator::open(Arc::clone(&fs), &config(dir.path()))
        .unwrap_or_else(|e| panic!("{what}: restart: {e}"));
    assert_eq!(coordinator.not_open(), [], "{what}");
    let held = coordinator.catalog().collections.clone();
    assert_eq!(held.len(), usize::from(!committed), "{what}: {held:?}");
    let coordinator = Arc::new(coordinator);
    if !committed {
        let rt = runtime();
        let dropping = rt.block_on(coordinator.drop_collection("default", "articles"));
        assert!(dropping.is_ok(), "{what}: drop again: {dropping:?}");
        wait_for_drop(&coordinator, || false);
        drop(rt);
    }
    assert_eq!(coordinator.catalog().collections, [], "{what}");
    drop(coordinator);
    nothing_left(dir.path(), created.id, 2, &what);
}

#[test]
fn a_drop_cut_at_each_step_leaves_nothing_once_reconciled_at_the_next_start() {
    // The removals of one drop: its files, then the catalog's oldest version at the last commit.
    let removals = {
        let dir = tempfile::tempdir().unwrap();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let rt = runtime();
        let coordinator = Arc::new(Coordinator::open(fault.clone(), &config(dir.path())).unwrap());
        let decl = serde_json::from_value(articles(2)).unwrap();
        rt.block_on(coordinator.create_collection("default", decl))
            .unwrap();
        let (before, points) = (fault.op_count(OpKind::Remove), fault.crash_points_seen());
        rt.block_on(coordinator.drop_collection("default", "articles"))
            .unwrap();
        wait_for_drop(&coordinator, || fault.crashed());
        drop((coordinator, rt));
        let seen = fault.crash_points_seen();
        assert_eq!(seen[points.len()..], ["drop.keyspaces_removed"]);
        assert_eq!(
            fault.crash_point_hits("drop.keyspaces_removed"),
            2,
            "one per Shard"
        );
        fault.op_count(OpKind::Remove) - before
    };
    assert!(removals > 2, "{removals}");
    let cuts = [
        // The commit of `dropping`.
        (Cut::Point("catalog.synced", 1), false),
        (Cut::Point("catalog.renamed", 1), false),
        (Cut::Point("catalog.dir_synced", 1), true),
        // Each Shard's keyspaces removed.
        (Cut::Point("drop.keyspaces_removed", 1), true),
        (Cut::Point("drop.keyspaces_removed", 2), true),
        // The first file deleted, and the last.
        (Cut::Op(OpKind::Remove, 1), true),
        (Cut::Op(OpKind::Remove, removals - 1), true),
        // The commit without the Collection.
        (Cut::Point("catalog.synced", 2), true),
        (Cut::Point("catalog.renamed", 2), true),
        (Cut::Point("catalog.dir_synced", 2), true),
    ];
    // Creating a Shard syncs its fjall keyspaces for real, about two seconds each: in parallel.
    std::thread::scope(|s| {
        for (cut, committed) in cuts {
            s.spawn(move || drop_cut_then_restart(cut, committed));
        }
    });
}

//! Derived state in the manifest: Projection chunks, Rowsets and Segments rebase like Packs,
//! stay gapless over sealed Seqs, obey the shared-rowset rule, and their files are GC'd by
//! reachability like Packs.
mod common;
use common::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::log::PackInfo;
use thoth_engine::manifest::{
    ManifestDelta, ManifestError, ManifestStore, ProjectionChunk, RowsetInfo, SegmentIndex,
    SegmentInfo,
};

struct Dir {
    _tmp: tempfile::TempDir,
    root: PathBuf,
}

fn dir() -> Dir {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("shard");
    RealFs.create_dir_all(&root.join("docs/segments")).unwrap();
    Dir { _tmp: tmp, root }
}

fn pack(id: u64, first_seq: u64, last_seq: u64) -> PackInfo {
    PackInfo {
        pack_id: id,
        first_seq,
        last_seq,
        min_put_seq: first_seq + 1,
        max_put_seq: last_seq - 1,
        record_count: last_seq - first_seq + 1,
        block_count: 1,
        bytes: 100,
        max_committed_at_ms: 0,
    }
}

/// A store whose manifest lists Packs 1..=3 over Seqs 1..=30.
fn sealed(d: &Dir, fs: Arc<dyn Fs>) -> ManifestStore {
    let s = ManifestStore::open(fs, &d.root, IDENTITY).unwrap();
    s.publish(ManifestDelta {
        active_pack_id: Some(4),
        add_packs: vec![pack(1, 1, 10), pack(2, 11, 20), pack(3, 21, 30)],
        ..Default::default()
    })
    .unwrap();
    s
}

fn chunk(first_seq: u64, last_seq: u64, fields: &[u16]) -> ProjectionChunk {
    ProjectionChunk {
        first_seq,
        last_seq,
        first_put_seq: first_seq + 1,
        fields: fields.to_vec(),
        generation: 0,
    }
}

fn segment(id: u64, first_seq: u64, last_seq: u64, tier: u32) -> (RowsetInfo, SegmentInfo) {
    (
        RowsetInfo {
            rowset_id: id,
            first_seq,
            last_seq,
            doc_keys: 3,
        },
        SegmentInfo {
            segment_id: id,
            rowset_id: id,
            first_seq,
            last_seq,
            tier,
            indexes: vec![SegmentIndex {
                definition_id: 77,
                rowset_id: id,
                files: vec![format!("indexes/def77-seg{id}.idx")],
            }],
        },
    )
}

fn add(segments: &[(RowsetInfo, SegmentInfo)]) -> ManifestDelta {
    ManifestDelta {
        add_rowsets: segments.iter().map(|s| s.0.clone()).collect(),
        add_segments: segments.iter().map(|s| s.1.clone()).collect(),
        ..Default::default()
    }
}

fn conflict(r: Result<impl std::fmt::Debug, ManifestError>, what: &str) -> String {
    match r {
        Err(ManifestError::Conflict(reason)) => reason,
        other => panic!("{what}: expected a conflict, got {other:?}"),
    }
}

#[test]
fn projection_chunks_publish_gapless_over_sealed_seqs_and_coverage_only_advances() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    let m = s
        .publish(ManifestDelta {
            add_projections: vec![chunk(1, 10, &[0, 2])],
            projection_seq: vec![(0, 10), (2, 10)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(m.projection_coverage(2), 10);
    assert_eq!(
        m.projection_coverage(1),
        10,
        "a field never seen is absent, so covered"
    );
    let id = m.manifest_id;
    // A worker re-proposing what is already there, a gap, or the active log's Seqs: refused.
    for (what, c) in [
        ("a duplicate", chunk(1, 10, &[0])),
        ("a gap", chunk(12, 20, &[0])),
        ("past the sealed Seqs", chunk(11, 31, &[0])),
    ] {
        conflict(
            s.publish(ManifestDelta {
                add_projections: vec![c],
                ..Default::default()
            }),
            what,
        );
    }
    assert_eq!(
        s.current().unwrap().manifest_id,
        id,
        "a conflict publishes nothing"
    );
    let m = s
        .publish(ManifestDelta {
            add_projections: vec![chunk(11, 20, &[0])],
            projection_seq: vec![(0, 20), (2, 5)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(m.projection_coverage(0), 20);
    assert_eq!(
        m.projection_coverage(2),
        10,
        "a stale proposal never regresses"
    );
    // A compacted chunk replaces its input over the same Seqs (CC9); the input must be listed,
    // and a replacement over other Seqs leaves a gap.
    let compacted = ProjectionChunk {
        fields: vec![],
        generation: 9,
        ..chunk(1, 10, &[0, 2])
    };
    let m = s
        .publish(ManifestDelta {
            remove_projections: vec![chunk(1, 10, &[0, 2])],
            add_projections: vec![compacted.clone()],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(m.projections, vec![compacted.clone(), chunk(11, 20, &[0])]);
    assert_eq!(m.projection_coverage(0), 20, "coverage stays");
    for (what, removed, added) in [
        (
            "an input already replaced",
            chunk(1, 10, &[0, 2]),
            chunk(1, 10, &[]),
        ),
        ("other Seqs", compacted.clone(), chunk(1, 9, &[])),
    ] {
        conflict(
            s.publish(ManifestDelta {
                remove_projections: vec![removed],
                add_projections: vec![added],
                ..Default::default()
            }),
            what,
        );
    }
}

#[test]
fn segments_replace_their_inputs_by_merge_and_stay_gapless() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    s.publish(add(&[segment(1, 1, 10, 0), segment(2, 11, 20, 0)]))
        .unwrap();
    let merged = segment(3, 1, 20, 1);
    let m = s
        .publish(ManifestDelta {
            remove_segments: vec![1, 2],
            ..add(std::slice::from_ref(&merged))
        })
        .unwrap();
    assert_eq!(m.segments, vec![merged.1.clone()]);
    assert_eq!(
        m.rowsets,
        vec![merged.0.clone()],
        "inputs' Rowsets leave with them"
    );
    for (what, delta) in [
        (
            "removing a Segment already merged",
            ManifestDelta {
                remove_segments: vec![1],
                ..add(&[segment(4, 1, 10, 0)])
            },
        ),
        ("a gap", add(&[segment(5, 22, 30, 0)])),
        ("an overlap", add(&[segment(6, 15, 30, 0)])),
        ("the active log's Seqs", add(&[segment(7, 21, 31, 0)])),
        (
            "a Segment without its Rowset",
            ManifestDelta {
                add_segments: vec![segment(8, 21, 30, 0).1],
                ..Default::default()
            },
        ),
    ] {
        conflict(s.publish(delta), what);
    }
}

#[test]
fn every_index_definition_on_a_segment_must_use_the_segments_rowset() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    let (rowset, mut seg) = segment(1, 1, 10, 0);
    seg.indexes.push(SegmentIndex {
        definition_id: 78,
        rowset_id: 99,
        files: vec![],
    });
    let reason = conflict(s.publish(add(&[(rowset, seg)])), "a mixed-rowset Segment");
    assert!(reason.contains("shared-rowset"), "{reason}");
    assert!(s.current().unwrap().segments.is_empty());
}

fn touch(fs: &dyn Fs, root: &Path, rel: &str) {
    let path = root.join(rel);
    fs.create_dir_all(path.parent().unwrap()).unwrap();
    let mut f = fs.create(&path).unwrap();
    f.append(b"x").unwrap();
    f.sync_data().unwrap();
    fs.sync_dir(path.parent().unwrap()).unwrap();
}

fn exists(root: &Path, rel: &str) -> bool {
    root.join(rel).exists()
}

#[test]
fn gc_deletes_derived_files_no_live_root_reaches_and_keeps_pinned_staged_and_tmp_ones() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    let c = chunk(1, 10, &[0]);
    let (first, second) = (segment(1, 1, 10, 0), segment(2, 11, 20, 0));
    let files = [
        c.field_path(0),
        first.0.path(),
        first.1.indexes[0].files[0].clone(),
        second.0.path(),
        second.1.indexes[0].files[0].clone(),
    ];
    for f in &files {
        touch(&RealFs, &d.root, f);
    }
    s.publish(ManifestDelta {
        add_projections: vec![c.clone()],
        ..add(&[first.clone(), second.clone()])
    })
    .unwrap();
    let pinned = s.pin().unwrap();
    let merged = segment(3, 1, 20, 1);
    touch(&RealFs, &d.root, &merged.0.path());
    touch(&RealFs, &d.root, &merged.1.indexes[0].files[0]);
    s.publish(ManifestDelta {
        remove_segments: vec![1, 2],
        ..add(std::slice::from_ref(&merged))
    })
    .unwrap();
    // Two more publishes, so the merge's inputs are reachable only through the pin.
    s.publish(ManifestDelta::default()).unwrap();
    s.publish(ManifestDelta::default()).unwrap();
    let orphan = "derived/rowsets/rowset-000042.map";
    let staged_file = "derived/rowsets/rowset-000043.map";
    let tmp = "derived/rowsets/rowset-000044.map.tmp";
    for f in [orphan, staged_file, tmp] {
        touch(&RealFs, &d.root, f);
    }
    let staged = s.stage_files(&[staged_file.to_owned()]);
    s.gc().unwrap();
    for f in &files {
        assert!(exists(&d.root, f), "pinned: {f}");
    }
    assert!(!exists(&d.root, orphan), "unreachable");
    assert!(exists(&d.root, staged_file) && exists(&d.root, tmp));

    drop(pinned);
    drop(staged);
    s.gc().unwrap();
    for f in &files[1..] {
        assert!(!exists(&d.root, f), "merged away: {f}");
    }
    for kept in [
        &c.field_path(0),
        &merged.0.path(),
        &merged.1.indexes[0].files[0],
        tmp,
    ] {
        assert!(exists(&d.root, kept), "{kept}");
    }
    assert!(!exists(&d.root, staged_file), "unstaged and unreachable");
}

#[test]
fn a_crash_at_every_derived_gc_step_never_deletes_a_referenced_file() {
    let setup = |fs: Arc<dyn Fs>| {
        let d = dir();
        let s = sealed(&d, fs.clone());
        let (a, b) = (segment(1, 1, 10, 0), segment(2, 11, 20, 0));
        let merged = segment(3, 1, 20, 1);
        for f in [a.0.path(), b.0.path(), merged.0.path()] {
            touch(&*fs, &d.root, &f);
        }
        s.publish(add(&[a, b])).unwrap();
        s.publish(ManifestDelta {
            remove_segments: vec![1, 2],
            ..add(std::slice::from_ref(&merged))
        })
        .unwrap();
        s.publish(ManifestDelta::default()).unwrap();
        s.publish(ManifestDelta::default()).unwrap();
        (d, s, merged.0.path())
    };
    let (removes, syncs) = {
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let (_d, s, _) = setup(fault.clone());
        let before = (
            fault.op_count(OpKind::Remove),
            fault.op_count(OpKind::SyncDir),
        );
        s.gc().unwrap();
        assert!(fault
            .crash_points_seen()
            .iter()
            .any(|p| p == "gc.derived_removed"));
        (
            fault.op_count(OpKind::Remove) - before.0,
            fault.op_count(OpKind::SyncDir) - before.1,
        )
    };
    assert!(removes >= 2, "both inputs' Rowsets are garbage");
    for (op, n) in [(OpKind::Remove, removes), (OpKind::SyncDir, syncs)] {
        for nth in 1..=n {
            for seed in 0..2 {
                let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), seed));
                let (d, s, live) = setup(fault.clone());
                fault.crash_at(op, fault.op_count(op) + nth);
                assert!(s.gc().is_err());
                drop(s);
                let fs = fault.recover();
                assert!(
                    exists(&d.root, &live),
                    "{op:?} #{nth}: the live Rowset survives"
                );
                let s = ManifestStore::open(fs, &d.root, IDENTITY).unwrap();
                s.gc().unwrap();
                assert!(exists(&d.root, &live));
                assert!(!exists(&d.root, "derived/rowsets/rowset-000001.map"));
            }
        }
    }
}

#[test]
fn a_derived_rollback_drops_everything_past_a_segment_boundary_and_clamps_coverage() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    s.publish(ManifestDelta {
        add_projections: vec![chunk(1, 10, &[0]), chunk(11, 20, &[0, 1])],
        projection_seq: vec![(0, 20), (1, 20)],
        ..add(&[segment(1, 1, 10, 0), segment(2, 11, 20, 0)])
    })
    .unwrap();
    for (what, at) in [("inside a Segment", 5), ("inside the other", 15)] {
        let reason = conflict(
            s.publish(ManifestDelta {
                derived_rollback: Some(at),
                ..Default::default()
            }),
            what,
        );
        assert!(reason.contains("boundary"), "{reason}");
    }
    let m = s
        .publish(ManifestDelta {
            derived_rollback: Some(10),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(m.segments, vec![segment(1, 1, 10, 0).1]);
    assert_eq!(m.rowsets, vec![segment(1, 1, 10, 0).0]);
    assert_eq!(m.projections, vec![chunk(1, 10, &[0])]);
    assert_eq!(m.projection_coverage(0), 10);
    assert_eq!(
        m.projection_coverage(1),
        10,
        "rolled back, not only advanced"
    );
    let m = s
        .publish(ManifestDelta {
            derived_rollback: Some(0),
            ..Default::default()
        })
        .unwrap();
    assert!(m.segments.is_empty() && m.rowsets.is_empty() && m.projections.is_empty());
    assert_eq!(m.projection_coverage(0), 0);
}

#[test]
fn a_rowset_without_its_segment_is_refused() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    let reason = conflict(
        s.publish(ManifestDelta {
            add_rowsets: vec![segment(1, 1, 10, 0).0],
            ..Default::default()
        }),
        "an orphan Rowset",
    );
    assert!(reason.contains("exactly one Segment"), "{reason}");
}

fn cb(version: u64) -> thoth_engine::manifest::CodebookInfo {
    thoth_engine::manifest::CodebookInfo {
        definition_id: 77,
        field_id: 100,
        version,
        crc32c: version as u32,
        lost: false,
    }
}

#[test]
fn losing_a_codebook_never_drops_a_newer_install() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    s.publish(ManifestDelta {
        add_codebooks: vec![cb(1)],
        ..Default::default()
    })
    .unwrap();
    // A Deriver pinned v1 and found its file missing; an install of v2 lands first.
    s.publish(ManifestDelta {
        add_codebooks: vec![cb(2)],
        ..Default::default()
    })
    .unwrap();
    let m = s
        .publish(ManifestDelta {
            lose_codebooks: vec![(77, 1)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        m.codebooks,
        vec![cb(2)],
        "the newer Codebook stays, not lost"
    );
    assert_eq!(m.codebook(77), Some(&cb(2)));
}

/// thoth-ng-8jg: an older Codebook stays listed while some Segment's lists were built against
/// it, and leaves with the last of them, whatever removes them.
#[test]
fn an_older_codebook_stays_listed_while_lists_name_it() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    let lists = |id: u64, v: u64| SegmentIndex {
        definition_id: 77,
        rowset_id: id,
        files: vec![format!("indexes/d77-s{id:06}-ivf-v{v:06}.lists")],
    };
    let segs: Vec<_> = [(1, 1, 10), (2, 11, 20), (3, 21, 30)]
        .map(|(id, first, last)| {
            let (r, mut seg) = segment(id, first, last, 0);
            seg.indexes = vec![lists(id, 1)];
            (r, seg)
        })
        .to_vec();
    s.publish(ManifestDelta {
        add_codebooks: vec![cb(1)],
        ..add(&segs)
    })
    .unwrap();
    let versions = |m: &thoth_engine::manifest::Manifest| -> Vec<u64> {
        m.codebooks.iter().map(|c| c.version).collect()
    };
    let m = s
        .publish(ManifestDelta {
            add_codebooks: vec![cb(2)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(versions(&m), [1, 2]);
    assert_eq!(m.codebook(77), Some(&cb(2)), "v2 is the installed one");
    assert_eq!(m.codebook_of(&segs[0].1.indexes[0]), Some(&cb(1)));
    conflict(
        s.publish(ManifestDelta {
            add_codebooks: vec![cb(2)],
            ..Default::default()
        }),
        "a version that does not advance the newest",
    );
    let m = s
        .publish(ManifestDelta {
            replace_indexes: vec![(1, lists(1, 2)), (2, lists(2, 2))],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(versions(&m), [1, 2], "Segment 3 still needs v1");
    assert_eq!(m.codebook_of(&lists(1, 2)), Some(&cb(2)));
    // A rollback past Segment 3 drops its lists, and v1 with them.
    let m = s
        .publish(ManifestDelta {
            derived_rollback: Some(20),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(versions(&m), [2]);
    assert!(m.derived_files().all(|f| f != cb(1).path()));
}

#[test]
fn a_lost_codebook_keeps_its_version_as_the_floor() {
    let d = dir();
    let s = sealed(&d, Arc::new(RealFs));
    s.publish(ManifestDelta {
        add_codebooks: vec![cb(3)],
        ..Default::default()
    })
    .unwrap();
    let m = s
        .publish(ManifestDelta {
            lose_codebooks: vec![(77, 3)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        m.codebook(77),
        None,
        "a lost Codebook is none to builds and searches"
    );
    assert_eq!(m.codebook_version_floor(77), 3);
    for v in [1, 3] {
        conflict(
            s.publish(ManifestDelta {
                add_codebooks: vec![cb(v)],
                ..Default::default()
            }),
            "a version at or below the lost one",
        );
    }
    let m = s
        .publish(ManifestDelta {
            add_codebooks: vec![cb(4)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(m.codebook(77), Some(&cb(4)));
}

//! The manifest store: CBOR manifests under a CRC, published by swapping `CURRENT`, rebased
//! deltas, pins, and reachability GC. Every publish and GC step survives a power cut.
mod common;
use common::*;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, OpKind, RealFs};
use thoth_engine::log::PackInfo;
use thoth_engine::manifest::{
    read_committed, Manifest, ManifestDelta, ManifestError, ManifestStore, RetentionPin,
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

fn store(fs: Arc<dyn Fs>, root: &Path) -> ManifestStore {
    ManifestStore::open(fs, root, IDENTITY).expect("manifest store opens")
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
        bytes: 100 * id,
        max_committed_at_ms: 1_000 * id,
    }
}

/// Stand-in Pack files: GC decides by name, never by content.
fn touch_pack(fs: &dyn Fs, root: &Path, id: u64) {
    for ext in ["pack", "dir"] {
        let mut f = fs
            .create(&root.join(format!("docs/segments/doc-{id:06}.{ext}")))
            .unwrap();
        f.append(b"x").unwrap();
        f.sync_data().unwrap();
    }
    fs.sync_dir(&root.join("docs/segments")).unwrap();
}

fn names(root: &Path, sub: &str) -> Vec<String> {
    RealFs.list(&root.join(sub)).unwrap()
}

fn genesis() -> ManifestDelta {
    ManifestDelta {
        active_pack_id: Some(1),
        ..Default::default()
    }
}

fn seal(p: PackInfo) -> ManifestDelta {
    ManifestDelta {
        active_pack_id: Some(p.pack_id + 1),
        committed_seq: Some(p.last_seq),
        add_packs: vec![p],
        ..Default::default()
    }
}

/// The sums of the files of a Shard with a Replication group follow the files through publishes
/// that add some and remove others, and a file no delta summed has none; a manifest whose sums
/// are not one for each file it names is refused as it decodes, by name, never read as one that
/// holds none.
#[test]
fn a_manifest_s_sums_follow_its_files_and_one_without_a_sum_for_each_file_is_refused() {
    let d = dir();
    let s = store(Arc::new(RealFs), &d.root);
    s.publish(ManifestDelta {
        replicated: true,
        ..genesis()
    })
    .unwrap();
    let path = |id: u64, ext| format!("docs/segments/doc-{id:06}.{ext}");
    let sealed = |id, first, last| ManifestDelta {
        sums: vec![(path(id, "dir"), (10 * id, 7)), (path(id, "pack"), (id, 9))],
        ..seal(pack(id, first, last))
    };
    s.publish(sealed(1, 1, 10)).unwrap();
    s.publish(seal(pack(2, 11, 20))).unwrap();
    s.publish(sealed(3, 21, 30)).unwrap();
    let merged = ManifestDelta {
        remove_packs: vec![1],
        ..sealed(4, 1, 10)
    };
    let merged = ManifestDelta {
        active_pack_id: Some(5),
        committed_seq: None,
        ..merged
    };
    let m = s.publish(merged).unwrap();
    let sums: Vec<_> = m.file_sums().collect();
    let want = [
        (path(4, "pack"), Some((4, 9))),
        (path(4, "dir"), Some((40, 7))),
        (path(2, "pack"), None),
        (path(2, "dir"), None),
        (path(3, "pack"), Some((3, 9))),
        (path(3, "dir"), Some((30, 7))),
    ];
    assert_eq!(sums, want);
    assert_eq!(Manifest::decode(&m.encode()).as_ref(), Ok(&*m));
    let mut short = (*m).clone();
    short.sums.pop();
    let refused = Manifest::decode(&short.encode()).unwrap_err();
    assert!(
        refused.contains("the sums of 5 files, where it names 6"),
        "{refused}"
    );
}

#[test]
fn a_published_manifest_is_current_after_reopen() {
    let d = dir();
    let fs: Arc<dyn Fs> = Arc::new(RealFs);
    let s = store(fs.clone(), &d.root);
    assert!(s.current().is_none(), "a new Shard has no manifest");
    let first = s.publish(genesis()).unwrap();
    assert_eq!(first.manifest_id, 1);
    assert_eq!(first.tenant_id, IDENTITY.tenant_id);
    assert_eq!(first.collection_id, IDENTITY.collection_id);
    assert_eq!(first.shard_id, IDENTITY.shard_id);
    touch_pack(&*fs, &d.root, 1);
    let second = s.publish(seal(pack(1, 1, 10))).unwrap();
    assert_eq!(second.manifest_id, 2);
    assert_eq!(second.packs, vec![pack(1, 1, 10)]);
    assert_eq!(second.active_pack_id, 2);
    assert_eq!(second.derived_checkpoints.committed_seq, 10);
    drop(s);

    let s = store(fs, &d.root);
    assert_eq!(*s.current().unwrap(), *second);
    assert_eq!(
        std::fs::read_to_string(d.root.join("CURRENT")).unwrap(),
        "MANIFEST-000002\n"
    );
}

#[test]
fn deltas_rebase_onto_the_latest_manifest_and_checkpoints_never_regress() {
    let d = dir();
    let s = store(Arc::new(RealFs), &d.root);
    s.publish(genesis()).unwrap();
    s.publish(seal(pack(1, 1, 10))).unwrap();
    let ahead = ManifestDelta {
        committed_seq: Some(30),
        pk_directory_seq: Some(25),
        ..Default::default()
    };
    s.publish(ahead).unwrap();
    // A worker that read an older manifest proposes older checkpoints: they never regress.
    let stale = ManifestDelta {
        committed_seq: Some(12),
        pk_directory_seq: Some(9),
        ..Default::default()
    };
    let m = s.publish(stale).unwrap();
    assert_eq!(m.derived_checkpoints.committed_seq, 30);
    assert_eq!(m.derived_checkpoints.pk_directory_seq, 25);
    assert_eq!(
        m.packs,
        vec![pack(1, 1, 10)],
        "an unrelated delta keeps the Packs"
    );

    let before = s.current().unwrap();
    for (what, delta) in [
        (
            "removing an unknown Pack",
            ManifestDelta {
                remove_packs: vec![7],
                ..Default::default()
            },
        ),
        ("a Seq gap", seal(pack(2, 12, 20))),
        ("a duplicate Pack id", seal(pack(1, 11, 20))),
        (
            "an active Pack id going back",
            ManifestDelta {
                active_pack_id: Some(1),
                ..Default::default()
            },
        ),
    ] {
        let err = s.publish(delta).unwrap_err();
        assert!(matches!(err, ManifestError::Conflict(_)), "{what}: {err}");
        assert_eq!(s.current().unwrap(), before, "{what}: nothing published");
    }
}

#[test]
fn a_crash_at_every_publish_step_leaves_the_old_or_the_new_manifest() {
    let points = {
        let d = dir();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let s = store(fault.clone(), &d.root);
        s.publish(genesis()).unwrap();
        fault.crash_points_seen()
    };
    for expected in [
        "manifest.synced",
        "manifest.dir_synced",
        "current.synced",
        "current.renamed",
        "current.dir_synced",
    ] {
        assert!(
            points.iter().any(|p| p == expected),
            "{expected}: {points:?}"
        );
    }
    type Arm = Box<dyn Fn(&FaultFs)>;
    let mut faults: Vec<(String, Arm)> = Vec::new();
    for p in points {
        let name = p.clone();
        faults.push((p, Box::new(move |f: &FaultFs| f.arm_crash_point(&name))));
    }
    for op in [
        OpKind::Create,
        OpKind::SyncData,
        OpKind::Rename,
        OpKind::SyncDir,
        OpKind::Append,
    ] {
        for nth in 1..=5 {
            faults.push((
                format!("{op:?} #{nth}"),
                Box::new(move |f: &FaultFs| f.crash_at(op, nth)),
            ));
        }
    }
    // Seed `None` drops every unsynced directory entry; a seed keeps a random subset of them.
    for (what, arm) in &faults {
        for seed in [None, Some(1), Some(2), Some(3), Some(4)] {
            let what = format!("{what}, entry seed {seed:?}");
            let d = dir();
            let old = {
                let s = store(Arc::new(RealFs), &d.root);
                s.publish(genesis()).unwrap();
                s.publish(seal(pack(1, 1, 10))).unwrap()
            };
            touch_pack(&RealFs, &d.root, 2);
            let fault = Arc::new(match seed {
                None => FaultFs::new(unsynced_fs()),
                Some(seed) => FaultFs::with_partial_dir_entries(unsynced_fs(), seed),
            });
            let s = store(fault.clone(), &d.root);
            arm(&fault);
            let new = s.publish(seal(pack(2, 11, 20)));
            drop(s);
            let disk = fault.recover();
            // The manifest is durable before CURRENT can name it: no fallback is ever needed.
            let named = std::fs::read_to_string(d.root.join("CURRENT")).unwrap();
            assert!(
                d.root.join(named.trim_end()).exists(),
                "{what}: CURRENT names a missing {named}"
            );
            let s = store(disk, &d.root);
            let got = s.current().unwrap();
            assert!(
                *got == *old || new.as_ref().is_ok_and(|n| **n == *got) || got.manifest_id == 3,
                "{what}: recovered manifest {} is neither old nor new",
                got.manifest_id
            );
            if got.manifest_id == 3 {
                assert_eq!(got.packs, vec![pack(1, 1, 10), pack(2, 11, 20)], "{what}");
            }
            // The store keeps working: the next id never clobbers a leftover file.
            let next = s.publish(ManifestDelta::default()).unwrap();
            assert!(next.manifest_id > got.manifest_id, "{what}");
        }
    }
}

fn three_manifests(d: &Dir) {
    let s = store(Arc::new(RealFs), &d.root);
    s.publish(genesis()).unwrap();
    touch_pack(&RealFs, &d.root, 1);
    s.publish(seal(pack(1, 1, 10))).unwrap();
    touch_pack(&RealFs, &d.root, 2);
    s.publish(seal(pack(2, 11, 20))).unwrap();
}

fn reopen_id(d: &Dir) -> Result<u64, ManifestError> {
    ManifestStore::open(Arc::new(RealFs), &d.root, IDENTITY)
        .map(|s| s.current().expect("a manifest").manifest_id)
}

fn flip_byte(path: &Path, at: usize) {
    let mut b = std::fs::read(path).unwrap();
    b[at] ^= 0x40;
    std::fs::write(path, b).unwrap();
}

#[test]
fn a_corrupt_current_falls_back_to_the_newest_valid_manifest() {
    // CURRENT itself is garbage: the newest valid manifest wins.
    let d = dir();
    three_manifests(&d);
    std::fs::write(d.root.join("CURRENT"), b"\x00\x01garbage").unwrap();
    assert_eq!(reopen_id(&d).unwrap(), 3);
    assert_eq!(
        std::fs::read_to_string(d.root.join("CURRENT")).unwrap(),
        "MANIFEST-000003\n",
        "CURRENT is repaired"
    );

    // CURRENT names a manifest with a flipped byte: the one before it wins.
    let d = dir();
    three_manifests(&d);
    flip_byte(&d.root.join("MANIFEST-000003"), 20);
    assert_eq!(reopen_id(&d).unwrap(), 2);

    // A flipped header byte, a truncated manifest, and a missing one all fall back too.
    for damage in ["header", "truncate", "missing"] {
        let d = dir();
        three_manifests(&d);
        let m3 = d.root.join("MANIFEST-000003");
        match damage {
            "header" => flip_byte(&m3, 2),
            "truncate" => {
                let b = std::fs::read(&m3).unwrap();
                std::fs::write(&m3, &b[..b.len() - 3]).unwrap();
            }
            _ => std::fs::remove_file(&m3).unwrap(),
        }
        assert_eq!(reopen_id(&d).unwrap(), 2, "{damage}");
    }

    // A fallback candidate referencing a missing Pack is skipped.
    let d = dir();
    three_manifests(&d);
    std::fs::remove_file(d.root.join("MANIFEST-000003")).unwrap();
    std::fs::remove_file(d.root.join("docs/segments/doc-000001.pack")).unwrap();
    assert_eq!(reopen_id(&d).unwrap(), 1);

    // Nothing valid left: refuse rather than guess.
    let d = dir();
    three_manifests(&d);
    for id in 1..=3 {
        flip_byte(&d.root.join(format!("MANIFEST-{id:06}")), 30);
    }
    assert!(matches!(reopen_id(&d), Err(ManifestError::Corrupt { .. })));
}

/// Read alone, beside a publish under way: its staged `CURRENT.tmp` stays, and nothing is repaired.
#[test]
fn the_committed_manifest_is_read_with_nothing_written() {
    let d = dir();
    let read = || read_committed(Arc::new(RealFs), &d.root, IDENTITY);
    assert!(read().unwrap().is_none());
    three_manifests(&d);
    std::fs::write(d.root.join("CURRENT.tmp"), b"MANIFEST-000004\n").unwrap();
    assert_eq!(read().unwrap().unwrap().manifest_id, 3);
    assert!(names(&d.root, "").contains(&"CURRENT.tmp".to_owned()));
    flip_byte(&d.root.join("MANIFEST-000003"), 20);
    assert!(matches!(read(), Err(ManifestError::Corrupt { .. })));
    let named = std::fs::read_to_string(d.root.join("CURRENT")).unwrap();
    assert_eq!(named, "MANIFEST-000003\n");
}

#[test]
fn a_manifest_of_another_shard_is_refused() {
    let d = dir();
    three_manifests(&d);
    let other = thoth_engine::log::ShardIdentity {
        shard_id: IDENTITY.shard_id + 1,
        ..IDENTITY
    };
    let Err(err) = ManifestStore::open(Arc::new(RealFs), &d.root, other) else {
        panic!("opened another Shard's manifest");
    };
    assert!(matches!(err, ManifestError::Corrupt { .. }), "{err}");
}

/// Packs 1 and 2 are replaced by 3 (as compaction will), 4 is staged, 9 is the active log's id.
fn replaced(d: &Dir, fs: Arc<dyn Fs>) -> ManifestStore {
    for id in [1, 2, 3, 4, 9] {
        touch_pack(&*fs, &d.root, id);
    }
    let s = store(fs, &d.root);
    s.publish(ManifestDelta {
        active_pack_id: Some(9),
        add_packs: vec![pack(1, 1, 10), pack(2, 11, 20)],
        ..Default::default()
    })
    .unwrap();
    s
}

/// Replaces Packs 1 and 2 by 3, then publishes once more, so neither the committed manifest
/// nor its predecessor (a GC root) lists 1 or 2.
fn replace(s: &ManifestStore) {
    s.publish(ManifestDelta {
        remove_packs: vec![1, 2],
        add_packs: vec![pack(3, 1, 20)],
        ..Default::default()
    })
    .unwrap();
    s.publish(ManifestDelta::default()).unwrap();
}

#[test]
fn a_pinned_manifest_keeps_its_files_through_gc_and_a_released_pin_lets_gc_delete_them() {
    let d = dir();
    let s = replaced(&d, Arc::new(RealFs));
    let staged = s.stage(&[4]);
    let pinned = s.pin().unwrap();
    assert_eq!(pinned.manifest().manifest_id, 1);
    replace(&s);
    std::fs::write(d.root.join("docs/segments/doc-000005.pack.tmp"), b"staging").unwrap();

    let report = s.gc().unwrap();
    assert_eq!(report.packs_removed, 0, "pinned: {report:?}");
    let seg = names(&d.root, "docs/segments");
    for f in [
        "doc-000001.pack",
        "doc-000002.dir",
        "doc-000004.pack",
        "doc-000009.pack",
    ] {
        assert!(seg.iter().any(|n| n == f), "{f} kept: {seg:?}");
    }
    assert!(names(&d.root, "").contains(&"MANIFEST-000001".to_owned()));

    drop(pinned);
    s.gc().unwrap();
    let seg = names(&d.root, "docs/segments");
    for gone in [
        "doc-000001.pack",
        "doc-000001.dir",
        "doc-000002.pack",
        "doc-000002.dir",
    ] {
        assert!(!seg.iter().any(|n| n == gone), "{gone} deleted: {seg:?}");
    }
    for kept in [
        "doc-000003.pack",
        "doc-000004.dir",
        "doc-000005.pack.tmp",
        "doc-000009.dir",
    ] {
        assert!(seg.iter().any(|n| n == kept), "{kept} kept: {seg:?}");
    }
    let root = names(&d.root, "");
    assert!(!root.contains(&"MANIFEST-000001".to_owned()), "{root:?}");
    for kept in ["MANIFEST-000002", "MANIFEST-000003"] {
        assert!(
            root.contains(&kept.to_owned()),
            "predecessor and current: {root:?}"
        );
    }

    drop(staged);
    let report = s.gc().unwrap();
    assert_eq!(
        report.packs_removed, 1,
        "the unstaged Pack goes: {report:?}"
    );
    assert!(!names(&d.root, "docs/segments")
        .iter()
        .any(|n| n.starts_with("doc-000004")));
}

fn take(holder: &str) -> ManifestDelta {
    ManifestDelta {
        take_retention_pin: Some((holder.into(), 7)),
        ..Default::default()
    }
}

fn release(holder: &str) -> ManifestDelta {
    ManifestDelta {
        release_retention_pins: vec![holder.into()],
        ..Default::default()
    }
}

#[test]
fn a_retention_pin_keeps_its_manifest_and_packs_through_gc_and_a_reopen_until_released() {
    let d = dir();
    let s = replaced(&d, Arc::new(RealFs));
    let taken = s.publish(take("move-1")).unwrap();
    // Manifest 1's Packs end at Seq 20: compaction keeps the log past it whole (CL9).
    let pin = RetentionPin {
        holder: "move-1".into(),
        manifest_id: 1,
        seq: 20,
        taken_at_ms: 7,
    };
    assert_eq!(taken.retention_pins, vec![pin.clone()]);
    // One pin per holder, and only a held pin is released: neither publishes.
    for delta in [take("move-1"), release("move-2")] {
        assert!(matches!(s.publish(delta), Err(ManifestError::Conflict(_))));
    }
    replace(&s);
    drop(s);

    let s = store(Arc::new(RealFs), &d.root);
    assert_eq!(s.current().unwrap().retention_pins, vec![pin]);
    let pinned = [
        "docs/segments/doc-000001.pack",
        "docs/segments/doc-000001.dir",
        "docs/segments/doc-000002.pack",
        "docs/segments/doc-000002.dir",
        "MANIFEST-000001",
    ];
    let present = |f: &str| d.root.join(f).exists();
    s.gc().unwrap();
    for f in pinned {
        assert!(present(f), "{f} kept while pinned");
    }

    // A pinned manifest that cannot be read refuses the GC, which then deletes nothing.
    let manifest = std::fs::read(d.root.join("MANIFEST-000001")).unwrap();
    flip_byte(&d.root.join("MANIFEST-000001"), 20);
    touch_pack(&RealFs, &d.root, 5);
    assert!(matches!(s.gc(), Err(ManifestError::Corrupt { .. })));
    assert!(present("docs/segments/doc-000005.pack"));
    std::fs::write(d.root.join("MANIFEST-000001"), manifest).unwrap();

    s.publish(release("move-1")).unwrap();
    s.gc().unwrap();
    for f in pinned {
        assert!(present(f), "{f} kept while the predecessor holds the pin");
    }
    s.publish(ManifestDelta::default()).unwrap();
    s.gc().unwrap();
    for f in pinned {
        assert!(!present(f), "{f} reclaimed once released");
    }
}

#[test]
fn a_crash_at_every_gc_step_never_deletes_a_referenced_file_and_a_rerun_finishes() {
    let points = {
        let d = dir();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let s = replaced(&d, fault.clone());
        replace(&s);
        let seen = fault.crash_points_seen().len();
        s.gc().unwrap();
        fault.crash_points_seen()[seen..].to_vec()
    };
    for expected in [
        "gc.pack_removed",
        "gc.dir_removed",
        "gc.segments_synced",
        "gc.manifest_removed",
        "gc.root_synced",
    ] {
        assert!(
            points.iter().any(|p| p == expected),
            "{expected}: {points:?}"
        );
    }
    type Arm = Box<dyn Fn(&FaultFs)>;
    let mut faults: Vec<(String, Arm)> = Vec::new();
    for p in points {
        let name = p.clone();
        faults.push((p, Box::new(move |f: &FaultFs| f.arm_crash_point(&name))));
    }
    // Counted from the start of GC: the setup runs on the same FaultFs.
    for op in [
        OpKind::Remove,
        OpKind::SyncDir,
        OpKind::Rename,
        OpKind::Create,
    ] {
        for nth in 1..=8 {
            faults.push((
                format!("{op:?} #{nth}"),
                Box::new(move |f: &FaultFs| f.crash_at(op, f.op_count(op) + nth)),
            ));
        }
    }
    let mut crashes = 0;
    for (what, arm) in &faults {
        for seed in [None, Some(1), Some(2), Some(3)] {
            let point = format!("{what}, entry seed {seed:?}");
            let d = dir();
            let fault = Arc::new(match seed {
                None => FaultFs::new(unsynced_fs()),
                Some(seed) => FaultFs::with_partial_dir_entries(unsynced_fs(), seed),
            });
            let s = replaced(&d, fault.clone());
            replace(&s);
            arm(&fault);
            if s.gc().is_ok() {
                // GC does fewer ops of this kind (it never renames or creates).
                assert!(!fault.crashed(), "{point}");
                continue;
            }
            crashes += 1;
            drop(s);
            let s = store(fault.recover(), &d.root);
            let m = s.current().unwrap();
            assert_eq!(m.manifest_id, 3, "{point}");
            let check = |when: &str| {
                let seg = names(&d.root, "docs/segments");
                for f in ["doc-000003.pack", "doc-000003.dir", "doc-000009.pack"] {
                    assert!(seg.iter().any(|n| n == f), "{point} {when}: lost {f}");
                }
                let root = names(&d.root, "");
                for f in ["MANIFEST-000002", "MANIFEST-000003", "CURRENT"] {
                    assert!(root.iter().any(|n| n == f), "{point} {when}: lost {f}");
                }
            };
            check("after the crash");
            s.gc().unwrap();
            check("after the rerun");
            let seg = names(&d.root, "docs/segments");
            assert!(
                !seg.iter()
                    .any(|n| n.starts_with("doc-000001") || n.starts_with("doc-000002")),
                "{point}: rerun finishes: {seg:?}"
            );
        }
    }
    // 5 named points, 7 removes (Packs 1, 2 and the unreferenced 4, and manifest 1) and 3
    // directory syncs (segments after the Packs, after the .dirs, then the root), 4 seeds each.
    assert_eq!(crashes, 4 * (5 + 7 + 3), "every GC step was crashed");
}

#[test]
fn gc_keeps_the_predecessor_so_a_corrupt_current_manifest_falls_back_in_steady_state() {
    let d = dir();
    three_manifests(&d);
    let s = store(Arc::new(RealFs), &d.root);
    s.gc().unwrap();
    let kept: Vec<String> = names(&d.root, "")
        .into_iter()
        .filter(|n| n.starts_with("MANIFEST-"))
        .collect();
    assert_eq!(
        kept,
        vec!["MANIFEST-000002", "MANIFEST-000003"],
        "current and predecessor"
    );
    drop(s);
    flip_byte(&d.root.join("MANIFEST-000003"), 20);
    assert_eq!(reopen_id(&d).unwrap(), 2);
    // The predecessor's Packs survived GC with it.
    let s = store(Arc::new(RealFs), &d.root);
    let seg = names(&d.root, "docs/segments");
    for p in &s.current().unwrap().packs {
        assert!(
            seg.contains(&format!("doc-{:06}.pack", p.pack_id)),
            "{seg:?}"
        );
    }
}

#[test]
fn a_publish_that_failed_after_staging_current_can_be_retried() {
    let d = dir();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let s = store(fault.clone(), &d.root);
    s.publish(genesis()).unwrap();
    // The CURRENT swap fails, leaving CURRENT.tmp behind.
    fault.fail_at(OpKind::Rename, fault.op_count(OpKind::Rename) + 1);
    touch_pack(&RealFs, &d.root, 1);
    assert!(s.publish(seal(pack(1, 1, 10))).is_err());
    assert!(names(&d.root, "").contains(&"CURRENT.tmp".to_owned()));
    let m = s
        .publish(seal(pack(1, 1, 10)))
        .expect("the retry publishes");
    assert_eq!(m.packs, vec![pack(1, 1, 10)]);
    drop(s);
    assert_eq!(store(fault, &d.root).current().unwrap(), m);
}

#[test]
fn gc_skips_a_staged_pack_id_below_the_active_one_until_the_guard_drops() {
    // ds2.4's compaction outputs are staged Packs with ids below active_pack_id.
    let d = dir();
    let s = replaced(&d, Arc::new(RealFs));
    let staged = s.stage(&[4]);
    s.gc().unwrap();
    assert!(names(&d.root, "docs/segments").contains(&"doc-000004.pack".to_owned()));
    drop(staged);
    s.gc().unwrap();
    assert!(!names(&d.root, "docs/segments").contains(&"doc-000004.pack".to_owned()));
}

#[test]
fn a_manifest_written_before_packs_had_a_commit_time_still_decodes() {
    let d = dir();
    {
        let s = store(Arc::new(RealFs), &d.root);
        s.publish(genesis()).unwrap();
        touch_pack(&RealFs, &d.root, 1);
        s.publish(seal(pack(1, 1, 10))).unwrap();
    }
    // Rewrite MANIFEST-000002 without `max_committed_at_ms`, as ds2.3 before ds2.15 wrote it.
    let path = d.root.join("MANIFEST-000002");
    let file = std::fs::read(&path).unwrap();
    let mut body: ciborium::Value = ciborium::from_reader(&file[16..]).unwrap();
    let packs = body
        .as_map_mut()
        .unwrap()
        .iter_mut()
        .find(|(k, _)| k.as_text() == Some("packs"))
        .unwrap()
        .1
        .as_array_mut()
        .unwrap();
    for p in packs.iter_mut() {
        p.as_map_mut()
            .unwrap()
            .retain(|(k, _)| k.as_text() != Some("max_committed_at_ms"));
    }
    let mut encoded = Vec::new();
    ciborium::into_writer(&body, &mut encoded).unwrap();
    let len = (encoded.len() as u32).to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len), &encoded);
    let mut out = file[..8].to_vec();
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&encoded);
    std::fs::write(&path, out).unwrap();

    let m = store(Arc::new(RealFs), &d.root).current().unwrap();
    assert_eq!(m.manifest_id, 2, "no fallback: the old manifest is valid");
    assert_eq!(
        m.packs,
        vec![PackInfo {
            max_committed_at_ms: 0,
            ..pack(1, 1, 10)
        }]
    );
}

/// RealFs that parks each publish at `manifest.synced`, under the publisher lock, until
/// released.
struct Parked {
    entered: mpsc::SyncSender<()>,
    release: Mutex<mpsc::Receiver<()>>,
}

impl Fs for Parked {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open(p)
    }
    fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        RealFs.open_append(p)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        RealFs.rename(from, to)
    }
    fn remove(&self, p: &Path) -> Result<(), FsError> {
        RealFs.remove(p)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        RealFs.list(dir)
    }
    fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
        RealFs.create_dir_all(p)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        RealFs.sync_dir(dir)
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        if name == "manifest.synced" {
            self.entered.send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
        }
        Ok(())
    }
}

/// thoth-ng-e5h: every `get` pins the manifest, so pins that waited out a publish's syncs
/// stalled reads behind each visibility step. While a publish is in flight, pins and `current`
/// return the committed manifest; once it returns, the new one.
#[test]
fn pins_and_reads_never_wait_for_a_publish_in_flight() {
    let d = dir();
    let (entered, parked) = mpsc::sync_channel(1);
    let (release, rx) = mpsc::sync_channel(1);
    let fs = Arc::new(Parked {
        entered,
        release: Mutex::new(rx),
    });
    let s = Arc::new(store(fs, &d.root));
    release.send(()).unwrap();
    s.publish(genesis()).unwrap();
    parked.recv().unwrap();
    let publisher = {
        let s = Arc::clone(&s);
        std::thread::spawn(move || s.publish(ManifestDelta::default()).unwrap().manifest_id)
    };
    parked.recv().unwrap();
    let (done, read) = mpsc::channel();
    let reader = {
        let s = Arc::clone(&s);
        std::thread::spawn(move || {
            let pinned = s.pin().unwrap().manifest().manifest_id;
            done.send((pinned, s.current().unwrap().manifest_id))
                .unwrap();
        })
    };
    let during = read.recv_timeout(std::time::Duration::from_secs(5));
    release.send(()).unwrap();
    assert_eq!(during, Ok((1, 1)), "a pin waited for the publish in flight");
    reader.join().unwrap();
    assert_eq!(publisher.join().unwrap(), 2);
    assert_eq!(s.pin().unwrap().manifest().manifest_id, 2);
}

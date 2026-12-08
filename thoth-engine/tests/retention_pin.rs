//! Retention pins: a durable hold on a manifest, named by its holder, that GC honours through
//! compaction, Segment merges and restarts until the Shard releases it (M5). A power cut at each
//! step of taking or releasing one leaves it taken or not, and every file it names whole.
mod common;
use common::derived::*;
use common::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thoth_engine::clock::Clock;
use thoth_engine::derived::{Deriver, SegmentIndexBuilder, Step};
use thoth_engine::fs::{FaultFs, Fs};
use thoth_engine::log::{metric_names, Shard};
use thoth_engine::manifest::{Manifest, ManifestDelta, RetentionPin};
use thoth_engine::telemetry::Telemetry;

/// Every file `m` names, relative to the Shard directory, its own included.
fn files(m: &Manifest) -> BTreeSet<String> {
    let mut f: BTreeSet<String> = m.derived_files().collect();
    for p in &m.packs {
        for ext in ["pack", "dir"] {
            f.insert(format!("docs/segments/doc-{:06}.{ext}", p.pack_id));
        }
    }
    f.insert(format!("MANIFEST-{:06}", m.manifest_id));
    f
}

fn missing(h: &Harness, files: &BTreeSet<String>) -> Vec<String> {
    let gone = files.iter().filter(|f| !h.root.join(f).exists());
    gone.cloned().collect()
}

/// Rewrites twelve keys four times over, then seals and lets the PK directory and the
/// visibility worker catch up, so compaction may take every Pack.
fn ingest(h: &Harness, shard: &Shard, round: u32) {
    for i in 0..48 {
        let payload = format!("round {round} write {i} ").repeat(20);
        let mutation = put(&format!("pk-{}", i % 12), payload.as_bytes());
        append(shard, &format!("r{round}-{i}"), vec![mutation]).unwrap();
    }
    seal_now(h, shard);
    flush_for_compaction(shard, &h.config);
}

/// Every key's Current revision: its payload and put_seq.
fn gets(shard: &Shard) -> Vec<Option<(Vec<u8>, u64)>> {
    let get = |k| shard.get(format!("pk-{k}").as_bytes()).unwrap();
    (0..12)
        .map(|k| get(k).map(|r| (r.payload, r.doc_key.put_seq)))
        .collect()
}

/// Steps the Deriver until idle; returns how many Segment merges it ran.
fn derive(d: &mut Deriver) -> usize {
    let mut merges = 0;
    loop {
        match d.step().unwrap() {
            Step::Idle => return merges,
            Step::BackedOff => panic!("unexpected backoff"),
            Step::Merged { .. } => merges += 1,
            _ => {}
        }
    }
}

/// Compacts every Pack the retention pins let compaction take (CL9) and publishes twice, so
/// neither the committed manifest nor its predecessor lists the old Packs, then GCs.
fn compact_all(shard: &Shard) {
    let retained = shard.pin().manifest().retained_seq();
    let packs = shard.packs().into_iter().filter(|p| p.last_seq <= retained);
    let ids: Vec<u64> = packs.map(|p| p.pack_id).collect();
    shard.compact_packs(&ids).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
}

#[test]
fn a_retention_pin_keeps_every_file_through_compaction_merges_and_a_restart_until_released() {
    let h = harness_with(derived_config(2));
    let shard = h.open_real();
    let builders: Vec<Arc<dyn SegmentIndexBuilder>> =
        vec![Arc::new(Shared(RecordingBuilder::new(1)))];
    let mut d = Deriver::new(&shard, shard.index_build_pool(), builders, h.config.clone()).unwrap();
    ingest(&h, &shard, 0);
    derive(&mut d);
    let before = shard.pin();
    let pin = shard.take_retention_pin("move-1").unwrap();
    let want = RetentionPin {
        holder: "move-1".into(),
        manifest_id: before.manifest().manifest_id,
        seq: before.manifest().canonical_checkpoint(),
        taken_at_ms: h.clock.now_ms(),
    };
    assert_eq!(pin, want);
    let pinned = files(before.manifest());
    // From here on only the retention pin holds that manifest.
    drop(before);

    ingest(&h, &shard, 1);
    assert!(derive(&mut d) > 0, "the new Segments merge");
    compact_all(&shard);
    let current = files(shard.pin().manifest());
    let only_pinned: BTreeSet<String> = pinned.difference(&current).cloned().collect();
    for kind in [
        "docs/segments/",
        "derived/rowsets/",
        "indexes/",
        "MANIFEST-",
    ] {
        assert!(
            only_pinned.iter().any(|f| f.starts_with(kind)),
            "compaction and merges left some {kind} to the pin alone: {only_pinned:?}"
        );
    }
    assert_eq!(
        missing(&h, &pinned),
        Vec::<String>::new(),
        "kept while pinned"
    );

    drop(d);
    drop(shard);
    // GC runs on open.
    let shard = h.open_real();
    assert_eq!(shard.retention_pins(), vec![want]);
    shard.gc().unwrap();
    assert_eq!(
        missing(&h, &pinned),
        Vec::<String>::new(),
        "kept after a restart"
    );

    // Its holder is gone: the Shard releases it, and the next GC past the predecessor reclaims.
    shard.release_retention_pin("move-1").unwrap();
    assert!(shard.retention_pins().is_empty());
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    assert_eq!(
        missing(&h, &only_pinned),
        only_pinned.into_iter().collect::<Vec<_>>()
    );
    let current = files(shard.pin().manifest());
    assert_eq!(missing(&h, &current), Vec::<String>::new());
}

#[test]
fn each_shard_reports_its_oldest_retention_pin_s_age_and_the_seqs_compaction_is_held_back_from() {
    let telemetry = Telemetry::new();
    let h = harness_with(derived_config(2));
    let shard = telemetry.in_scope(|| h.open_real());
    let label = IDENTITY.label();
    let gauges = || {
        let snapshot = telemetry.snapshot();
        let gauge = |name| snapshot.gauge(name, &[("shard", &label)]).unwrap_or(-1.0);
        let names = [
            metric_names::RETENTION_PIN_AGE,
            metric_names::RETENTION_PIN_HELD_BACK,
        ];
        names.map(gauge)
    };
    ingest(&h, &shard, 0);
    eventually("0 without a pin", || gauges() == [0.0, 0.0]);
    let pin = shard.take_retention_pin("move-1").unwrap();
    assert_eq!(pin.taken_at_ms, h.clock.now_ms());
    // The writer's maintenance tick reports them: the clock's time since, and the Seqs of the
    // Packs sealed since.
    h.clock.advance(Duration::from_secs(7));
    ingest(&h, &shard, 1);
    let age = (h.clock.now_ms() - pin.taken_at_ms) as f64 / 1000.0;
    let held_back = (shard.packs().last().unwrap().last_seq - pin.seq) as f64;
    assert!(age >= 7.0 && held_back > 0.0);
    eventually("the pin's age and the Seqs past it", || {
        gauges() == [age, held_back]
    });
    shard.release_retention_pin("move-1").unwrap();
    eventually("0 once released", || gauges() == [0.0, 0.0]);
}

#[test]
fn a_crash_at_each_step_of_taking_or_releasing_a_retention_pin_leaves_it_taken_or_not() {
    let mut cases = Vec::new();
    for take in [true, false] {
        for point in [
            "manifest.synced",
            "manifest.dir_synced",
            "current.synced",
            "current.renamed",
            "current.dir_synced",
        ] {
            cases.extend([None, Some(1), Some(2)].map(|seed| (take, point, seed)));
        }
    }
    // (take, held after recovery) -> cases.
    let outcomes = Mutex::new(BTreeMap::<(bool, bool), usize>::new());
    let next = AtomicUsize::new(0);
    // Each case mostly waits on fjall's real syncs.
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                while let Some(&(take, point, seed)) = cases.get(next.fetch_add(1, Relaxed)) {
                    let held = crash_case(take, point, seed);
                    *outcomes.lock().unwrap().entry((take, held)).or_default() += 1;
                }
            });
        }
    });
    let outcomes = outcomes.into_inner().unwrap();
    assert_eq!(
        outcomes.len(),
        4,
        "both outcomes of both steps: {outcomes:?}"
    );
}

/// Takes or releases a pin with a power cut at `point`, then checks the recovered Shard: the
/// pin is taken or not, every file it names is whole, and releasing it reclaims them. Returns
/// whether it was held after recovery.
fn crash_case(take: bool, point: &str, seed: Option<u64>) -> bool {
    let step = if take { "take" } else { "release" };
    let what = format!("{step} at {point}, entry seed {seed:?}");
    let h = harness_with(derived_config(2));
    let fault = Arc::new(match seed {
        None => FaultFs::new(unsynced_fs()),
        Some(seed) => FaultFs::with_partial_dir_entries(unsynced_fs(), seed),
    });
    let shard = h.open(fault.clone());
    ingest(&h, &shard, 0);
    let pinned_manifest = Arc::clone(shard.pin().manifest());
    let pinned = files(&pinned_manifest);
    if !take {
        shard.take_retention_pin("move-1").unwrap();
        compact_all(&shard);
    }
    let before = gets(&shard);
    fault.arm_crash_point(point);
    let crashed = match take {
        true => shard.take_retention_pin("move-1").is_err(),
        false => shard.release_retention_pin("move-1").is_err(),
    };
    assert!(crashed && fault.crashed(), "{what}");
    drop(shard);

    let shard = h.open(fault.recover() as Arc<dyn Fs>);
    assert_eq!(gets(&shard), before, "{what}: every get is unchanged");
    let held = match shard.retention_pins().as_slice() {
        [] => false,
        [p] => {
            assert_eq!(p.holder, "move-1", "{what}");
            assert_eq!(p.manifest_id, pinned_manifest.manifest_id, "{what}");
            true
        }
        pins => panic!("{what}: {pins:?}"),
    };
    if held {
        compact_all(&shard);
        assert_eq!(missing(&h, &pinned), Vec::<String>::new(), "{what}");
        shard.release_retention_pin("move-1").unwrap();
    }
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    let current = files(shard.pin().manifest());
    let only_pinned: BTreeSet<String> = pinned.difference(&current).cloned().collect();
    assert_eq!(
        missing(&h, &only_pinned),
        only_pinned.into_iter().collect::<Vec<_>>(),
        "{what}: reclaimed once released"
    );
    assert_eq!(missing(&h, &current), Vec::<String>::new(), "{what}");
    held
}

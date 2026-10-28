//! A Shard publishes each sealed Pack in a new manifest, reconciles the manifest with the log on
//! open, and refuses a manifest that disagrees with the log.
mod common;
use common::*;
use thoth_engine::config::EngineConfig;
use thoth_engine::log::LogError;

fn sealing_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

fn fill(h: &Harness, packs: usize) {
    let shard = h.open_real();
    let mut i = 0;
    while shard.packs().len() < packs {
        let payload = format!("payload {i} ").repeat(40);
        append(
            &shard,
            &format!("op-{i}"),
            vec![put(&format!("pk-{i}"), payload.as_bytes())],
        )
        .unwrap();
        i += 1;
    }
}

fn manifests(h: &Harness) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(&h.root)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("MANIFEST-"))
        .collect();
    names.sort();
    names
}

#[test]
fn each_seal_publishes_its_pack_and_gc_drops_superseded_manifests() {
    let h = harness_with(sealing_config());
    let shard = h.open_real();
    let first = shard.pin();
    assert!(first.manifest().packs.is_empty());
    let mut i = 0;
    while shard.packs().len() < 2 {
        let payload = format!("payload {i} ").repeat(40);
        append(
            &shard,
            &format!("op-{i}"),
            vec![put(&format!("pk-{i}"), payload.as_bytes())],
        )
        .unwrap();
        i += 1;
    }
    let now = shard.pin();
    let m = now.manifest();
    assert_eq!(m.packs, shard.packs());
    assert_eq!(m.active_pack_id, 3);
    assert!(m.manifest_id >= first.manifest().manifest_id + 2);
    assert_eq!(m.derived_checkpoints.committed_seq, m.packs[1].last_seq);

    shard.gc().unwrap();
    let kept = manifests(&h);
    let name = |id: u64| format!("MANIFEST-{id:06}");
    assert!(
        kept.contains(&name(first.manifest().manifest_id)),
        "pinned: {kept:?}"
    );
    assert!(kept.contains(&name(m.manifest_id)));
    let first_id = first.manifest().manifest_id;
    drop(first);
    drop(now);
    shard.gc().unwrap();
    let current = shard.pin().manifest().manifest_id;
    assert_eq!(
        manifests(&h),
        vec![name(current - 1), name(current)],
        "the predecessor stays as the fallback"
    );
    assert!(!manifests(&h).contains(&name(first_id)));
}

#[test]
fn a_shard_without_a_manifest_adopts_its_packs() {
    let h = harness_with(sealing_config());
    fill(&h, 2);
    let packs = h.open_real().packs();
    for name in manifests(&h) {
        std::fs::remove_file(h.root.join(name)).unwrap();
    }
    std::fs::remove_file(h.root.join("CURRENT")).unwrap();
    let shard = h.open_real();
    assert_eq!(shard.packs(), packs);
    assert_eq!(shard.pin().manifest().packs, packs);
}

#[test]
fn a_manifest_ahead_of_the_log_is_refused() {
    let long = harness_with(sealing_config());
    fill(&long, 2);
    let short = harness_with(sealing_config());
    fill(&short, 1);
    std::fs::copy(long.root.join("CURRENT"), short.root.join("CURRENT")).unwrap();
    for name in manifests(&long) {
        std::fs::copy(long.root.join(&name), short.root.join(&name)).unwrap();
    }
    match short.try_open(std::sync::Arc::new(thoth_engine::fs::RealFs)) {
        Err(LogError::Inconsistent { reason, .. }) => assert!(reason.contains("ahead"), "{reason}"),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened with a manifest ahead of the log"),
    }
}

#[test]
fn a_manifest_listing_a_missing_pack_is_refused() {
    let h = harness_with(sealing_config());
    fill(&h, 2);
    for ext in ["pack", "dir"] {
        std::fs::remove_file(h.segments().join(format!("doc-000001.{ext}"))).unwrap();
    }
    match h.try_open(std::sync::Arc::new(thoth_engine::fs::RealFs)) {
        Err(LogError::Inconsistent { reason, .. }) => {
            assert!(reason.contains("missing"), "{reason}")
        }
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened without a listed Pack"),
    }
}

#[test]
fn a_shard_without_a_manifest_missing_its_first_pack_is_refused_and_publishes_nothing() {
    let h = harness_with(sealing_config());
    fill(&h, 2);
    for name in manifests(&h) {
        std::fs::remove_file(h.root.join(name)).unwrap();
    }
    std::fs::remove_file(h.root.join("CURRENT")).unwrap();
    for ext in ["pack", "dir"] {
        std::fs::remove_file(h.segments().join(format!("doc-000001.{ext}"))).unwrap();
    }
    match h.try_open(std::sync::Arc::new(thoth_engine::fs::RealFs)) {
        Err(LogError::Inconsistent { reason, .. }) => {
            assert!(reason.contains("but 1 was expected"), "{reason}")
        }
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened with a hole before the first Pack"),
    }
    assert!(manifests(&h).is_empty(), "a refused open publishes nothing");
}

#[test]
fn gc_during_a_replay_never_deletes_a_pack_the_replay_still_reads() {
    use std::sync::mpsc;
    use thoth_engine::manifest::ManifestDelta;
    let h = harness_with(sealing_config());
    fill(&h, 2);
    let shard = h.open_real();
    let last = shard.packs()[1].pack_id;
    let committed = shard.committed_seq();
    let pack_file = h.segments().join(format!("doc-{last:06}.pack"));
    let (entered, entered_rx) = mpsc::channel();
    let (go, go_rx) = mpsc::channel::<()>();
    std::thread::scope(|s| {
        let shard = &shard;
        let replay = s.spawn(move || {
            let mut seqs = Vec::new();
            shard
                .replay(1, |r| {
                    if seqs.is_empty() {
                        entered.send(()).unwrap();
                        go_rx.recv().unwrap();
                    }
                    seqs.push(r.seq);
                })
                .map(|()| seqs)
        });
        entered_rx.recv().unwrap();
        // The replay is inside the first Pack. Drop the last one from the manifest, as compaction
        // drops replaced Packs, and publish again so no committed manifest lists it.
        shard
            .publish(ManifestDelta {
                remove_packs: vec![last],
                ..Default::default()
            })
            .unwrap();
        shard.publish(ManifestDelta::default()).unwrap();
        shard.gc().unwrap();
        let kept = pack_file.exists();
        go.send(()).unwrap();
        assert!(kept, "the replay's pin keeps the Pack it still reads");
        let seqs = replay.join().unwrap().expect("the replay reads every Pack");
        assert_eq!(seqs, (1..=committed).collect::<Vec<_>>());
    });
    shard.gc().unwrap();
    assert!(
        !pack_file.exists(),
        "a released pin lets GC delete the Pack"
    );
}

#[test]
fn a_corrupt_current_manifest_in_steady_state_falls_back_and_loses_nothing() {
    let h = harness_with(sealing_config());
    fill(&h, 3);
    let shard = h.open_real();
    let expected: Vec<_> = (0..20)
        .map(|i| shard.get(format!("pk-{i}").as_bytes()).unwrap())
        .collect();
    let committed = shard.committed_seq();
    shard.gc().unwrap();
    let current = shard.pin().manifest().manifest_id;
    drop(shard);
    let path = h.root.join(format!("MANIFEST-{current:06}"));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[20] ^= 0x40;
    std::fs::write(&path, bytes).unwrap();
    let shard = h.open_real();
    assert_eq!(shard.committed_seq(), committed);
    let got: Vec<_> = (0..20)
        .map(|i| shard.get(format!("pk-{i}").as_bytes()).unwrap())
        .collect();
    assert_eq!(got, expected, "every committed record still reads");
}

#[test]
fn gc_after_a_committed_seal_whose_publish_failed_keeps_the_pack() {
    let h = harness_with(sealing_config());
    let shard = h.open_real();
    let m = shard.pin().manifest().clone();
    // The seal's publish meets a file under its manifest name and fails, after the active log
    // swap committed the Pack. The writer stops; the Pack is unlisted and its staging is gone.
    std::fs::write(
        h.root.join(format!("MANIFEST-{:06}", m.manifest_id + 1)),
        b"in the way",
    )
    .unwrap();
    let mut acked = Vec::new();
    for i in 0..1000 {
        let payload = format!("payload {i} ").repeat(40);
        let pk = format!("pk-{i}");
        if append(
            &shard,
            &format!("op-{i}"),
            vec![put(&pk, payload.as_bytes())],
        )
        .is_err()
        {
            break;
        }
        acked.push((pk, payload));
    }
    assert!(shard.packs().is_empty(), "the publish failed");
    let pack = h
        .segments()
        .join(format!("doc-{:06}.pack", m.active_pack_id));
    assert!(pack.exists(), "the seal wrote its Pack");
    shard.gc().unwrap();
    assert!(
        pack.exists(),
        "GC never deletes a Pack id at or above the manifest's active one"
    );
    drop(shard);
    let shard = h.open_real();
    assert_eq!(shard.packs().len(), 1, "open adopts the Pack");
    for (pk, payload) in &acked {
        let got = shard.get(pk.as_bytes()).unwrap().expect("acknowledged");
        assert_eq!(&got.payload, payload.as_bytes());
    }
}

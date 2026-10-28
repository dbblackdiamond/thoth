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
    let first = shard.snapshot();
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
    let now = shard.snapshot();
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
    assert_eq!(
        manifests(&h),
        vec![name(shard.snapshot().manifest().manifest_id)]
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
    assert_eq!(shard.snapshot().manifest().packs, packs);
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

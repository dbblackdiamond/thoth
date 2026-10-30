//! A latest-exclusions SearchView answers liveness from the PK directory as of when it was taken, whatever
//! commits after it, and through the Packs its pin holds.
mod common;
use common::derived::seal_now;
use common::*;
use thoth_engine::manifest::ManifestDelta;

#[test]
fn a_search_view_keeps_the_liveness_it_was_taken_with() {
    let h = harness();
    let shard = h.open_real();
    append(
        &shard,
        "1",
        vec![put("a", &[0xa0]), put("b", &[0xa0]), put("c", &[0xa0])],
    )
    .unwrap();
    seal_now(&h, &shard);
    let key = |pk: &str| shard.get(pk.as_bytes()).unwrap().unwrap().doc_key;
    let (a, b, c) = (key("a"), key("b"), key("c"));
    let old = shard.search_view_latest();
    append(&shard, "2", vec![delete("a"), put("b", &[0xa1])]).unwrap();
    seal_now(&h, &shard);
    let b2 = key("b");
    assert!(old.is_current(a).unwrap(), "a later delete is not seen");
    assert!(old.is_current(b).unwrap(), "a later upsert is not seen");
    let new = shard.search_view_latest();
    assert!(!new.is_current(a).unwrap());
    assert!(!new.is_current(b).unwrap());
    assert!(new.is_current(b2).unwrap());
    assert!(new.is_current(c).unwrap());
    // A Put after the view, in no Pack it pins, is not current as of it.
    append(&shard, "3", vec![put("d", &[0xa0])]).unwrap();
    assert!(!new.is_current(key("d")).unwrap());
    assert_eq!(
        new.manifest().manifest_id,
        shard.pin().manifest().manifest_id
    );
    // A Revision no listed Pack holds was compacted away: not current, not an error.
    let first = shard.packs()[0].pack_id;
    shard
        .publish(ManifestDelta {
            remove_packs: vec![first],
            ..Default::default()
        })
        .unwrap();
    assert!(!shard.search_view_latest().is_current(c).unwrap());
    // The old view still reads through the Packs it pinned.
    assert!(old.is_current(c).unwrap());
}

/// A view pinned before a compaction reads the inputs it pinned straight from disk, so the
/// read caches never take them back after the final eviction (CC8) and GC leaves no handle on
/// their deleted files.
#[test]
fn an_old_view_reads_compacted_inputs_without_caching_them() {
    use std::sync::Arc;
    use thoth_engine::config::Pool;
    use thoth_engine::telemetry::Telemetry;
    let h = harness();
    let fs = Arc::new(ReadCountingFs::default());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(fs.clone()));
    append(&shard, "1", vec![put("a", &[0xa0]), put("b", &[0xa0])]).unwrap();
    seal_now(&h, &shard);
    append(&shard, "2", vec![put("c", &[0xa0])]).unwrap();
    seal_now(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let a = shard.get(b"a").unwrap().unwrap().doc_key;
    let view = shard.search_view_latest();
    let input = shard.packs()[0].clone();
    shard.compact_packs(&[input.pack_id]).unwrap();
    let pools = || {
        let snap = telemetry.snapshot();
        [Pool::BlockCache, Pool::BlockDirCache].map(|p| snap.pool_bytes(p).unwrap())
    };
    let cached = pools();
    assert!(
        view.is_current(a).unwrap(),
        "the old view reads its pinned input"
    );
    assert_eq!(pools(), cached, "the input was not cached again");
    assert!(
        shard.search_view_latest().is_current(a).unwrap(),
        "and the output holds it too"
    );
    drop(view);
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    let path = h.segments().join(format!("doc-{:06}.pack", input.pack_id));
    assert!(!path.exists(), "GC kept the input");
    assert_eq!(
        fs.open_handles_at(&path),
        0,
        "a handle keeps the deleted input open"
    );
}

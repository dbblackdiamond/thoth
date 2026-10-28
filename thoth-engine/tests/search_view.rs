//! A SearchView answers liveness from the PK directory as of when it was taken, whatever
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
    let old = shard.search_view();
    append(&shard, "2", vec![delete("a"), put("b", &[0xa1])]).unwrap();
    seal_now(&h, &shard);
    let b2 = key("b");
    assert!(old.is_current(a).unwrap(), "a later delete is not seen");
    assert!(old.is_current(b).unwrap(), "a later upsert is not seen");
    let new = shard.search_view();
    assert!(!new.is_current(a).unwrap());
    assert!(!new.is_current(b).unwrap());
    assert!(new.is_current(b2).unwrap());
    assert!(new.is_current(c).unwrap());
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
    assert!(!shard.search_view().is_current(c).unwrap());
    // The old view still reads through the Packs it pinned.
    assert!(old.is_current(c).unwrap());
}

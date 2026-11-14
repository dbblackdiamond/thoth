//! Exact point reads: `get(pk)` through the PK directory (ADR-0004), the manifest's Seq ranges,
//! one block of one Pack, or the active log.
mod common;
use common::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::RealFs;
use thoth_engine::log::{metric_names, LogError, Revision, Shard};
use thoth_engine::telemetry::Telemetry;
use thoth_format::{DocKey, InlineVector, PayloadEncoding, Put, RecordBody};

fn sealing_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

fn put_vec(pk: &str, payload: &[u8], v: f32) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.as_bytes().to_vec(),
        vectors: vec![InlineVector::f32(9, vec![v, -v, 0.5])],
        payload_encoding: PayloadEncoding::Cbor,
        payload: cbor_payload(payload),
    })
}

fn get(shard: &Shard, pk: &str) -> Option<Revision> {
    shard.get(pk.as_bytes()).unwrap()
}

fn doc_key(put_seq: u64) -> DocKey {
    DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq,
    }
}

#[test]
fn an_acknowledged_put_is_immediately_readable() {
    let h = harness();
    let shard = h.open_real();
    assert_eq!(get(&shard, "a"), None, "never written");
    let ack = append(
        &shard,
        "op-1",
        vec![put("z", b"zz"), put_vec("a", b"payload-a", 2.0)],
    )
    .unwrap();
    let rev = get(&shard, "a").expect("acked Put is readable at once");
    assert_eq!(rev.doc_key, doc_key(ack.first_seq + 2));
    assert_eq!(rev.pk, b"a");
    assert_eq!(rev.payload_encoding, PayloadEncoding::Cbor);
    assert_eq!(rev.payload, cbor_payload(b"payload-a"));
    assert_eq!(
        rev.vectors,
        vec![InlineVector::f32(9, vec![2.0, -2.0, 0.5])]
    );
    assert_eq!(get(&shard, "z").unwrap().payload, cbor_payload(b"zz"));
}

#[test]
fn an_upsert_returns_the_newer_revision_and_the_old_doc_key_is_dead() {
    let h = harness();
    let shard = h.open_real();
    let first = append(&shard, "op-1", vec![put("a", b"old")]).unwrap();
    let old = get(&shard, "a").unwrap();
    assert_eq!(old.doc_key, doc_key(first.first_seq + 1));
    let second = append(&shard, "op-2", vec![put("a", b"new")]).unwrap();
    let new = get(&shard, "a").unwrap();
    assert_eq!(new.doc_key, doc_key(second.first_seq + 1));
    assert_eq!(new.payload, cbor_payload(b"new"));
    assert_ne!(
        new.doc_key, old.doc_key,
        "the old Revision is no longer current"
    );

    // Inside one Batch, and across Batches of one group, the last mutation wins.
    append(
        &shard,
        "op-3",
        vec![put("b", b"1"), put("b", b"2"), delete("a"), put("a", b"3")],
    )
    .unwrap();
    assert_eq!(get(&shard, "b").unwrap().payload, cbor_payload(b"2"));
    assert_eq!(get(&shard, "a").unwrap().payload, cbor_payload(b"3"));
}

#[test]
fn delete_by_id_reads_none_and_a_later_put_revives_the_key() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "op-1", vec![put("a", b"x"), put("b", b"y")]).unwrap();
    append(&shard, "op-2", vec![delete("a"), delete("never")]).unwrap();
    assert_eq!(get(&shard, "a"), None);
    assert_eq!(get(&shard, "never"), None);
    assert_eq!(get(&shard, "b").unwrap().payload, cbor_payload(b"y"));
    append(&shard, "op-3", vec![put("a", b"again")]).unwrap();
    assert_eq!(get(&shard, "a").unwrap().payload, cbor_payload(b"again"));
    drop(shard);
    let shard = h.open_real();
    assert_eq!(get(&shard, "a").unwrap().payload, cbor_payload(b"again"));
}

/// Writes Batches until `packs` Packs are sealed, upserting and deleting along the way.
/// Returns the expected current payload per pk.
fn ingest_across_seals(shard: &Shard, packs: usize) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut model = BTreeMap::new();
    let mut i = 0;
    while shard.packs().len() < packs {
        let pk = format!("pk-{}", i % 23);
        let payload = format!("payload {i} ").repeat(1 + i % 7).into_bytes();
        let mut batch = vec![put(&pk, &payload)];
        model.insert(pk, Some(cbor_payload(&payload)));
        if i % 5 == 4 {
            let gone = format!("pk-{}", (i * 7) % 23);
            batch.push(delete(&gone));
            model.insert(gone, None);
        }
        append(shard, &format!("op-{i}"), batch).unwrap();
        i += 1;
    }
    // Some of it stays in the active log.
    for j in 0..3 {
        let pk = format!("tail-{j}");
        append(shard, &format!("tail-op-{j}"), vec![put(&pk, b"tail")]).unwrap();
        model.insert(pk, Some(cbor_payload(b"tail")));
    }
    model
}

fn check(shard: &Shard, model: &BTreeMap<String, Option<Vec<u8>>>, what: &str) {
    for (pk, expected) in model {
        let got = get(shard, pk).map(|r| r.payload);
        assert_eq!(&got, expected, "{what}: {pk}");
    }
}

#[test]
fn get_reads_across_seal_boundaries_and_reopen() {
    for codec in ["none", "lz4", "zstd"] {
        let mut config = sealing_config();
        config.pack.block_codec = serde_yaml_ng::from_str(codec).unwrap();
        let h = harness_with(config);
        let shard = h.open_real();
        let model = ingest_across_seals(&shard, 3);
        check(&shard, &model, codec);
        drop(shard);
        let shard = h.open_real();
        check(&shard, &model, &format!("{codec} after reopen"));
    }
}

#[test]
fn a_pk_directory_rebuilt_from_scratch_equals_the_incremental_one() {
    // Catch-up writes several Batches per fjall batch: the last write per key must win.
    for chunk in [
        1,
        3,
        EngineConfig::default().log.op_directory_catch_up_batches,
    ] {
        let mut config = sealing_config();
        config.log.op_directory_catch_up_batches = chunk;
        let h = harness_with(config);
        let shard = h.open_real();
        let model = ingest_across_seals(&shard, 3);
        let committed = shard.committed_seq();
        let before: Vec<_> = model.keys().map(|pk| get(&shard, pk)).collect();
        drop(shard);
        std::fs::remove_dir_all(h.root.join("derived")).unwrap();
        let shard = h.open_real();
        let after: Vec<_> = model.keys().map(|pk| get(&shard, pk)).collect();
        assert_eq!(after, before, "chunk {chunk}: same DocKeys and Revisions");
        check(&shard, &model, &format!("rebuilt, chunk {chunk}"));
        // The rebuilt directory is current with the log and keeps up with new Batches.
        append(&shard, "after", vec![put("new", b"n")]).unwrap();
        assert_eq!(get(&shard, "new").unwrap().doc_key, doc_key(committed + 2));
    }
}

#[test]
fn a_rebuilt_pk_directory_does_not_inherit_the_old_durable_watermark() {
    let mut config = sealing_config();
    config.memory.memtable_bytes = 2048;
    let mut h = harness_with(config);
    let shard = h.open_real();
    let mut i = 0;
    // Tiny memtables flush constantly, so some seal records a durable checkpoint.
    while shard.pin().manifest().derived_checkpoints.pk_directory_seq == 0 {
        let payload = format!("payload {i} ").repeat(20);
        append(
            &shard,
            &format!("op-{i}"),
            vec![put(&format!("pk-{i}"), payload.as_bytes())],
        )
        .unwrap();
        i += 1;
        assert!(i < 10_000, "no durable checkpoint was ever published");
    }
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    // A large memtable keeps the rebuilt entries in memory: nothing is durable yet.
    h.config.memory.memtable_bytes = EngineConfig::default().memory.memtable_bytes;
    let shard = h.open_real();
    assert!(shard.pin().manifest().derived_checkpoints.pk_directory_seq > 0);
    assert_eq!(shard.pk_directory_seq(), 0);
    assert!(get(&shard, "pk-0").is_some());
}

#[test]
fn a_pk_directory_ahead_of_the_log_refuses_to_open() {
    let long = harness();
    let shard = long.open_real();
    for i in 0..5 {
        append(&shard, &format!("op-{i}"), vec![put("a", b"x")]).unwrap();
    }
    drop(shard);
    let short = harness();
    let shard = short.open_real();
    append(&shard, "op-0", vec![put("a", b"x")]).unwrap();
    drop(shard);
    std::fs::remove_dir_all(short.root.join("derived")).unwrap();
    copy_dir(&long.root.join("derived"), &short.root.join("derived"));
    match short.try_open(Arc::new(RealFs)) {
        Err(LogError::Inconsistent { reason, .. }) => {
            // Open reads the applied Seq before recovery (L4), so this is caught before catch-up.
            assert!(
                reason.contains("acknowledged") || reason.contains("beyond the committed Seq"),
                "{reason}"
            )
        }
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened with a directory ahead of the log"),
    }
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

#[test]
fn a_corrupt_block_fails_the_read_instead_of_returning_wrong_data() {
    let mut config = sealing_config();
    config.pack.block_codec = serde_yaml_ng::from_str("none").unwrap();
    let h = harness_with(config);
    let shard = h.open_real();
    append(&shard, "op", vec![put("victim", &b"V".repeat(300))]).unwrap();
    ingest_across_seals(&shard, 1);
    let pack = shard.packs()[0].clone();
    drop(shard);
    let path = h.segments().join(format!("doc-{:06}.pack", pack.pack_id));
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.windows(3).position(|w| w == b"VVV").unwrap();
    bytes[at] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let shard = h.open_real();
    match shard.get(b"victim") {
        Err(LogError::Corrupt { .. }) => {}
        other => panic!("expected a corrupt block error, got {other:?}"),
    }
}

#[test]
fn a_sealed_frame_that_passes_both_crcs_but_fails_to_decode_fails_the_replay() {
    let h = harness_with(sealing_config());
    let shard = h.open_real();
    append(&shard, "op", vec![put("victim", &b"V".repeat(300))]).unwrap();
    ingest_across_seals(&shard, 1);
    let pack = shard.packs()[0].clone();
    drop(shard);
    let path = h.segments().join(format!("doc-{:06}.pack", pack.pack_id));
    let mut bytes = std::fs::read(&path).unwrap();
    // The victim's Put frame (header, tag, Seq, pk_len, pk) gets tag 0 and a recomputed body
    // CRC: both CRCs pass and the frame fails to decode (ds2.31).
    let at = bytes.windows(6).position(|w| w == b"victim").unwrap() - 12 - 1 - 8 - 2;
    let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    bytes[at + 12] = 0;
    let crc = crc32c::crc32c(&bytes[at + 12..at + 12 + len]);
    bytes[at + 8..at + 12].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&path, bytes).unwrap();
    let shard = h.open_real();
    match shard.replay(1, |_| {}) {
        Err(LogError::Corrupt { .. }) => {}
        other => panic!("expected a corrupt Pack error, got {other:?}"),
    }
}

#[test]
fn sustained_ingest_at_a_small_memtable_budget_never_stalls_and_reports_its_pools() {
    let mut config = sealing_config();
    config.memory.memtable_bytes = 64 * 1024;
    config.validate().unwrap();
    let h = harness_with(config.clone());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(unsynced_fs()));
    let mut pks = Vec::new();
    for i in 0..400 {
        let batch: Vec<_> = (0..20)
            .map(|j| put(&format!("pk-{i}-{j}-{}", "k".repeat(64)), &[7u8; 64]))
            .collect();
        append(&shard, &format!("op-{i}"), batch).unwrap();
        pks.push(format!("pk-{i}-0-{}", "k".repeat(64)));
    }
    for pk in pks.iter().step_by(17) {
        assert_eq!(get(&shard, pk).unwrap().payload, cbor_payload([7u8; 64]));
    }
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.gauge(metric_names::PK_STALL_SECONDS, &[]),
        Some(0.0),
        "{snap}"
    );
    let memtable = snap
        .pool_bytes(Pool::Memtable)
        .expect("memtable pool reported");
    assert!(memtable <= Pool::Memtable.budget_bytes(&config), "{snap}");
    let cache = snap
        .pool_bytes(Pool::BlockCache)
        .expect("block cache pool reported");
    assert!(cache <= config.memory.block_cache_bytes, "{snap}");
    assert!(
        snap.histogram(metric_names::GET_SECONDS, &[])
            .unwrap()
            .count
            >= 1
    );
    // Flushed runs eventually cover almost everything: the durable watermark advances.
    eventually("pk_directory_seq advances", || shard.pk_directory_seq() > 0);
    let lag = shard.committed_seq() - shard.pk_directory_seq();
    assert!(
        lag < shard.committed_seq(),
        "lag {lag} of {}",
        shard.committed_seq()
    );
    drop(shard);
    let shard = h.open_real();
    assert_eq!(
        get(&shard, &pks[0]).unwrap().payload,
        cbor_payload([7u8; 64])
    );
}

/// A Shard quiet for `log.seal_age` flushes its PK memtable and releases its memtable pool
/// bytes; one written to more often never flushes for idleness (thoth-ng-4dk: the last memtable
/// of an ingest stayed resident through the quiet period).
#[test]
fn a_quiet_shard_flushes_its_pk_memtable_and_a_busy_one_does_not() {
    let h = harness();
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(unsynced_fs()));
    let pool = || telemetry.snapshot().pool_bytes(Pool::Memtable).unwrap();
    for i in 0..12 {
        append(
            &shard,
            &format!("op-{i}"),
            vec![put(&format!("k-{i}"), b"x")],
        )
        .unwrap();
        h.clock.advance(h.config.log.seal_age / 4);
        std::thread::sleep(h.config.log.maintenance_interval * 10);
    }
    assert_eq!(
        shard.pk_directory_seq(),
        0,
        "flushed under continuous writes"
    );
    assert!(pool() > 0);
    h.clock.advance(h.config.log.seal_age);
    eventually("the quiet Shard's memtable flushes", || {
        shard.pk_directory_seq() == shard.committed_seq()
    });
    // fjall keeps a flushed memtable's heap until its next rotation of any keyspace, and the
    // pool counts it (P4, thoth-ng-ksji): the quiet Shard rotates its Operation memtable once its
    // flushes land, which releases them (thoth-ng-ua7t).
    eventually("the flushed memtables are released", || pool() == 0);
}

#[test]
fn a_malformed_pk_directory_value_fails_the_read_as_inconsistent() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "op", vec![put("a", b"x")]).unwrap();
    drop(shard);
    {
        // Damage the entry behind the engine's back: 3 bytes where a 12-byte DocKey belongs.
        let db = fjall::Database::builder(h.root.join("derived/directories"))
            .open()
            .unwrap();
        let ks = db
            .keyspace(
                &IDENTITY.keyspace_name("pk"),
                fjall::KeyspaceCreateOptions::default,
            )
            .unwrap();
        ks.insert(b"pa", b"bad").unwrap();
        db.persist(fjall::PersistMode::SyncAll).unwrap();
    }
    let shard = h.open_real();
    match shard.get(b"a") {
        Err(LogError::Inconsistent { reason, .. }) => {
            assert!(reason.contains("DocKey"), "{reason}")
        }
        Err(e) => panic!("wrong error: {e}"),
        Ok(r) => panic!("read a malformed entry: {:?}", r.is_some()),
    }
    // Other keys still read.
    assert!(shard.get(b"other").unwrap().is_none());
}

#[test]
fn a_rebuild_from_scratch_at_a_tiny_memtable_budget_keeps_the_frozen_queue_bounded() {
    let mut h = harness_with(sealing_config());
    let shard = h.open(unsynced_fs());
    for i in 0..300 {
        let batch: Vec<_> = (0..40)
            .map(|j| put(&format!("pk-{i}-{j}-{}", "k".repeat(480)), &[7u8; 64]))
            .collect();
        append(&shard, &format!("op-{i}"), batch).unwrap();
    }
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    h.config.memory.memtable_bytes = 64 * 1024;
    h.config.pk_directory.memtable_queue_depth = 1;
    // Each catch-up fjall batch (4 Batches of 40 long keys) outgrows a memtable on its own.
    h.config.log.op_directory_catch_up_batches = 4;
    h.config.validate().unwrap();
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(unsynced_fs()));
    eventually("the writer reports the PK directory", || {
        telemetry
            .snapshot()
            .gauge(metric_names::PK_FROZEN_MEMTABLES_PEAK, &[])
            .is_some()
    });
    let peak = telemetry
        .snapshot()
        .gauge(metric_names::PK_FROZEN_MEMTABLES_PEAK, &[])
        .unwrap();
    // The valve runs before each fjall batch; that batch may freeze one more memtable.
    assert!(peak <= 2.0, "frozen memtables peaked at {peak}");
    assert_eq!(
        get(&shard, &format!("pk-299-39-{}", "k".repeat(480)))
            .unwrap()
            .payload,
        cbor_payload([7u8; 64])
    );
}

#[test]
fn block_cache_misses_reuse_the_cached_pack_handle() {
    use thoth_engine::fs::{FaultFs, OpKind};
    let h = harness_with(sealing_config());
    let shard = h.open_real();
    let model = ingest_across_seals(&shard, 4);
    let packs = shard.packs();
    let blocks: u64 = packs.iter().map(|p| p.block_count as u64).sum();
    assert!(blocks > packs.len() as u64, "several blocks per Pack");
    drop(shard);
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let shard = h.open(fault.clone());
    let before = fault.op_count(OpKind::Open);
    check(&shard, &model, "every key once");
    // A Pack's .dir and the Pack itself open once, when its directory is cached.
    let opens = fault.op_count(OpKind::Open) - before;
    assert!(
        opens <= 2 * packs.len() as u64,
        "{opens} opens for {blocks} blocks"
    );
}

#[test]
fn reads_stay_correct_when_only_one_pack_may_stay_open() {
    let mut config = sealing_config();
    config.pack.max_open_packs = 1;
    let h = harness_with(config);
    let shard = h.open_real();
    let model = ingest_across_seals(&shard, 3);
    check(&shard, &model, "one open Pack at a time");
}

#[test]
fn a_pk_rebuild_reads_packs_whose_op_ids_are_past_retention() {
    let h = harness_with(sealing_config());
    let shard = h.open_real();
    let model = ingest_across_seals(&shard, 3);
    drop(shard);
    // Every Pack's Op ids are past retention, so the Operation directory alone would skip them.
    h.clock
        .advance(h.config.log.op_id_retention + std::time::Duration::from_secs(60));
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    let shard = h.open_real();
    check(&shard, &model, "rebuilt past retention");
}

/// A get of an unblocked Pack's Put whose block is not cached reads its frame alone (P5,
/// thoth-ng-122): at most two reads (its block's frame table, then the frame; one once the
/// Pack's tables are cached) and about one frame's bytes, where its block is 8-32 KiB; a repeat
/// reads nothing (the frame is cached). Gets answer as block reads do: before and after a
/// reopen, and with every frame table damaged, so each get falls back to its block read. A
/// damaged frame fails as corrupt (`a_corrupt_block_fails_the_read_instead_of_returning_wrong_data`).
#[test]
fn a_cold_get_reads_only_its_frame_and_answers_as_block_reads_do() {
    let mut config = sealing_config();
    (
        config.pack.block_target_min_bytes,
        config.pack.block_target_max_bytes,
    ) = (8 << 10, 32 << 10);
    config.log.seal_size_bytes = 64 << 10;
    config.compaction.small_pack_max_bytes = 64 << 10;
    config.validate().unwrap();
    let mut h = harness_with(config);
    let shard = h.open_real();
    let mut model = Vec::new();
    while shard.packs().len() < 3 || model.len() % 10 != 3 {
        let pk = format!("doc-{}", model.len());
        let payload = [b'a' + (model.len() % 26) as u8; 400];
        append(
            &shard,
            &format!("op-{pk}"),
            vec![put_vec(&pk, &payload, 1.0)],
        )
        .unwrap();
        model.push((pk, cbor_payload(payload)));
    }
    let all = |shard: &Shard| -> Vec<Revision> {
        model
            .iter()
            .map(|(pk, _)| get(shard, pk).unwrap())
            .collect()
    };
    let before: Vec<Revision> = all(&shard);
    for ((_, payload), rev) in model.iter().zip(&before) {
        assert_eq!(&rev.payload, payload);
    }
    let last_sealed = shard.packs().last().unwrap().last_seq;
    let packs = shard.packs().len();
    drop(shard);

    // A pool holding every Pack's tables, then one holding none.
    for pool in [16 << 20, 1] {
        h.config.memory.frame_table_cache_bytes = pool;
        let fs = Arc::new(ReadCountingFs::default());
        let shard = h.open(fs.clone());
        let segments = h.segments();
        let reads = || fs.reads("pack") + fs.reads("dir");
        let (mut loads, mut frames) = (0, 0);
        for ((pk, _), want) in model.iter().zip(&before) {
            let (n, bytes) = (reads(), fs.bytes_read_under(&segments));
            assert_eq!(&get(&shard, pk).unwrap(), want, "{pk}, pool {pool}");
            let (n, bytes) = (reads() - n, fs.bytes_read_under(&segments) - bytes);
            if want.doc_key.put_seq > last_sealed {
                continue;
            }
            // A Pack's first get also loads its `.dir` (and its tables, if they fit).
            if n > 2 {
                loads += 1;
                continue;
            }
            assert!(bytes <= 400 + 1024, "{pk}: {bytes} bytes, pool {pool}");
            assert_eq!(n, if pool > 1 { 1 } else { 2 }, "{pk}, pool {pool}");
            let again = reads();
            get(&shard, pk).unwrap();
            assert_eq!(reads(), again, "{pk}: cached");
            frames += 1;
        }
        assert!(loads <= packs, "{loads} loads, pool {pool}");
        assert!(
            frames > model.len() / 2,
            "{frames} frame reads, pool {pool}"
        );
    }

    // Every block's table fails its CRC: each get reads its block, and answers the same.
    for entry in std::fs::read_dir(h.segments()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|x| x != "dir") {
            continue;
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let dir = thoth_format::BlockDirectory::decode(&bytes).unwrap();
        let mut start = 0;
        for e in &dir.entries {
            if e.frames_end > start {
                bytes[thoth_format::FileHeader::LEN + 12 * start as usize] ^= 1;
            }
            start = e.frames_end;
        }
        std::fs::write(&path, bytes).unwrap();
    }
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    assert_eq!(all(&shard), before, "block reads");
    assert!(
        fs.bytes_read_under(&h.segments()) > 8 << 10,
        "whole blocks were read"
    );
}

/// Compaction stores a block raw unless lz4 saves 1/8 of it, and a raw block has a frame table
/// (F12, thoth-ng-dcg): a cold get of its Put reads the frame alone, as from an unblocked Pack,
/// while a compressed block is read whole. Gets answer as before the compaction, and as block
/// reads do with every table damaged.
#[test]
fn a_cold_get_of_a_compacted_raw_block_reads_only_its_frame() {
    let mut config = sealing_config();
    (
        config.pack.block_target_min_bytes,
        config.pack.block_target_max_bytes,
    ) = (8 << 10, 32 << 10);
    config.log.seal_size_bytes = 64 << 10;
    config.compaction.small_pack_max_bytes = 64 << 10;
    config.validate().unwrap();
    let h = harness_with(config);
    let shard = h.open_real();
    let mut model = Vec::new();
    let mut x = 7u64;
    // Incompressible payloads, then ones lz4 shrinks to almost nothing.
    while shard.packs().len() < 4 {
        let n = model.len();
        let pk = format!("doc-{n}");
        let random = shard.packs().len() < 2;
        let payload: Vec<u8> = match random {
            true => (0..400)
                .map(|_| {
                    x = x
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    (x >> 56) as u8
                })
                .collect(),
            false => vec![b'a'; 400],
        };
        append(
            &shard,
            &format!("op-{pk}"),
            vec![put_vec(&pk, &payload, 1.0)],
        )
        .unwrap();
        model.push((pk, random));
    }
    shard.settle_seals().unwrap();
    let before: Vec<Revision> = model
        .iter()
        .map(|(pk, _)| get(&shard, pk).unwrap())
        .collect();
    flush_for_compaction(&shard, &h.config);
    let inputs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    shard.compact_packs(&inputs).unwrap();
    assert!(shard.packs().iter().all(|p| !inputs.contains(&p.pack_id)));
    let last_sealed = shard.packs().last().unwrap().last_seq;
    drop(shard);

    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let segments = h.segments();
    let (mut frames, mut blocks) = (0, 0);
    for ((pk, random), want) in model.iter().zip(&before) {
        let bytes = fs.bytes_read_under(&segments);
        assert_eq!(&get(&shard, pk).unwrap(), want, "{pk}");
        let bytes = fs.bytes_read_under(&segments) - bytes;
        if want.doc_key.put_seq > last_sealed || bytes == 0 {
            continue;
        }
        // A frame of ~0.5 KiB, a table, or a Pack's first `.dir`; else a whole 8-32 KiB block.
        if *random && bytes < 4 << 10 {
            frames += 1;
        } else if !*random && bytes >= 1 << 10 {
            blocks += 1;
        }
    }
    assert!(
        frames > 10,
        "{frames} raw-block gets read their frame alone"
    );
    assert!(blocks > 0, "{blocks} compressed blocks were read whole");
    drop(shard);

    // Every table fails its CRC: each get reads its block, and answers the same.
    for entry in std::fs::read_dir(h.segments()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|x| x != "dir") {
            continue;
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let dir = thoth_format::BlockDirectory::decode(&bytes).unwrap();
        let mut start = 0;
        for e in &dir.entries {
            if e.frames_end > start {
                bytes[thoth_format::FileHeader::LEN + 12 * start as usize] ^= 1;
            }
            start = e.frames_end;
        }
        std::fs::write(&path, bytes).unwrap();
    }
    let shard = h.open_real();
    for ((pk, _), want) in model.iter().zip(&before) {
        assert_eq!(&get(&shard, pk).unwrap(), want, "{pk}: block reads");
    }
}

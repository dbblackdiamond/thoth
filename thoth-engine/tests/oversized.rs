//! Records over the 256 KiB block target max (F11): each is a block of its own, which the seal,
//! compaction and the open scan check and copy a piece at a time, so every pool that reads
//! blocks needs one block read, not a maximal record (thoth-ng-ds2.13).
mod common;
use common::*;
use thoth_engine::config::{EngineConfig, Pool, BLOCK_READ_BYTES, HELD_RECORD_BYTES};
use thoth_engine::log::{metric_names, CompactionOutcome, CompactionReport, LogError, Shard};
use thoth_engine::telemetry::{MetricsSnapshot, Telemetry};
use thoth_format::limits::{BLOCK_TARGET_MAX_BYTES, MAX_BATCH_BYTES, MAX_RECORD_BYTES};
use thoth_format::{BlockHeader, FileHeader, FileKind, RecordBody, SealFooter, FRAMES_LAYOUT};

/// Every pool that reads blocks at its floor, ingest at one maximal batch.
fn floor_config() -> EngineConfig {
    let mut c = small_config();
    c.memory.ingest_bytes = MAX_BATCH_BYTES as u64;
    c.memory.block_cache_bytes = BLOCK_READ_BYTES;
    c.memory.index_build_worker_bytes = BLOCK_READ_BYTES;
    // The pool holds a share beside an oversized record a build holds (ds2.70).
    c.memory.index_build_workers = 1 + HELD_RECORD_BYTES.div_ceil(BLOCK_READ_BYTES) as u32;
    c.projection.chunk_bytes = BLOCK_READ_BYTES / 2;
    c.memory.compaction_bytes = c.compaction_floor_bytes();
    c.validate().unwrap();
    c
}

/// Every pool's gauge, and the seal's peak, at or below its budget.
fn assert_within_budgets(m: &MetricsSnapshot, config: &EngineConfig, step: &str) {
    for pool in [Pool::Ingest, Pool::BlockCache, Pool::Compaction] {
        let held = m.pool_bytes(pool).unwrap_or(0);
        let budget = pool.budget_bytes(config);
        assert!(held <= budget, "{step}: {pool:?} holds {held} of {budget}");
    }
    let labels = [("shard", &*IDENTITY.label())];
    if let Some(peak) = m.gauge(metric_names::SEAL_PEAK_BYTES, &labels) {
        let budget = config.memory.compaction_bytes as f64;
        assert!(peak <= budget, "{step}: a seal held {peak} of {budget}");
    }
}

fn payload(shard: &Shard, pk: &str) -> Vec<u8> {
    shard.get(pk.as_bytes()).unwrap().unwrap().payload
}

fn compacted(outcome: Result<CompactionOutcome, LogError>) -> CompactionReport {
    match outcome {
        Ok(CompactionOutcome::Compacted(report)) => report,
        other => panic!("expected a compaction, got {other:?}"),
    }
}

/// Seals the active log by age, after a Batch that changes no key.
fn age_seal(h: &Harness, shard: &Shard) {
    let n = shard.packs().len();
    append(shard, &format!("filler-{n}"), vec![delete("never-written")]).unwrap();
    shard.settle_seals().unwrap();
    h.clock.advance(h.config.log.seal_age);
    eventually("an age seal", || shard.packs().len() > n);
}

#[test]
fn a_maximal_record_round_trips_with_every_pool_at_its_floor() {
    let config = floor_config();
    let h = harness_with(config.clone());
    let telemetry = Telemetry::new();
    let open = || telemetry.in_scope(|| h.open_real());
    // Under the record limit by the CBOR map put() wraps the bytes in.
    let big: Vec<u8> = (0..MAX_RECORD_BYTES - 64)
        .map(|i| (i % 251) as u8)
        .collect();
    let dead = vec![0x5au8; 3 << 20];
    let big_payload = cbor_payload(&big);
    let shard = open();
    append(&shard, "a", vec![put("a", b"before")]).unwrap();
    append(&shard, "big", vec![put("big", &big)]).unwrap();
    append(&shard, "dead", vec![put("dead", &dead)]).unwrap();
    append(&shard, "c", vec![put("c", b"after")]).unwrap();
    assert!(
        payload(&shard, "big") == big_payload,
        "get from the active log"
    );
    assert_within_budgets(&telemetry.snapshot(), &config, "ingest");
    drop(shard);

    // The open scan checks the records in pieces instead of buffering them.
    let shard = open();
    let labels = [("shard", &*IDENTITY.label())];
    let recovery = telemetry
        .snapshot()
        .gauge(metric_names::RECOVERY_PEAK_BYTES, &labels)
        .unwrap();
    assert!(
        recovery <= 2.0 * BLOCK_TARGET_MAX_BYTES as f64,
        "the open scan held {recovery} bytes"
    );
    assert!(
        payload(&shard, "big") == big_payload,
        "get after the open scan"
    );

    // The seal (in place) checks them in pieces too.
    age_seal(&h, &shard);
    assert_within_budgets(&telemetry.snapshot(), &config, "seal");
    assert!(payload(&shard, "big") == big_payload, "get from the Pack");
    assert_within_budgets(&telemetry.snapshot(), &config, "get");
    let mut replayed = Vec::new();
    shard
        .replay(1, |r| {
            if let RecordBody::Put(p) = &r.body {
                replayed.push((p.pk.clone(), p.payload == big_payload));
            }
        })
        .unwrap();
    let pks: Vec<_> = replayed.iter().map(|(pk, _)| pk.as_slice()).collect();
    assert_eq!(pks, [&b"a"[..], b"big", b"dead", b"c"]);
    assert!(replayed[1].1, "replay hands back the maximal record");

    // Compaction from the sealed (unblocked) Pack streams the live record into a raw block of
    // its own and only checks the dead one.
    append(&shard, "dead2", vec![put("dead", b"small now")]).unwrap();
    age_seal(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let first = shard.packs()[0].pack_id;
    let report = compacted(shard.compact_packs(&[first]));
    assert_eq!((report.puts_in, report.dead_puts), (4, 1));
    assert!(report.bytes_out > big.len() as u64);
    assert!(report.bytes_out < (big.len() + dead.len()) as u64);
    assert_within_budgets(&telemetry.snapshot(), &config, "compaction");
    assert!(
        payload(&shard, "big") == big_payload,
        "get after compaction"
    );
    assert_eq!(payload(&shard, "dead"), cbor_payload(b"small now"));
    let blocked = shard.packs()[0].pack_id;
    assert!(oversized_frame(&h, blocked).0, "the output is blocked");
    drop(shard);

    // Recovery from the Packs, then a rebuild of the directories from them.
    let shard = open();
    assert!(payload(&shard, "big") == big_payload, "get after reopening");
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    let shard = open();
    assert!(payload(&shard, "big") == big_payload, "get after a rebuild");
    assert_eq!(payload(&shard, "a"), cbor_payload(b"before"));
    assert_eq!(payload(&shard, "c"), cbor_payload(b"after"));
    assert_within_budgets(&telemetry.snapshot(), &config, "rebuild");

    // Compaction from the blocked Pack: the maximal record, now dead, is checked and dropped.
    append(&shard, "big2", vec![put("big", b"no longer big")]).unwrap();
    age_seal(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let report = compacted(shard.compact_packs(&[blocked]));
    assert_eq!(report.dead_puts, 1);
    assert!(
        report.bytes_out < 1 << 20,
        "the dead maximal record is gone"
    );
    assert_within_budgets(&telemetry.snapshot(), &config, "second compaction");
    assert_eq!(payload(&shard, "big"), cbor_payload(b"no longer big"));
    assert_eq!(payload(&shard, "c"), cbor_payload(b"after"));
}

/// Whether Pack `pack` is blocked, and the file offset and length of its oversized frame.
fn oversized_frame(h: &Harness, pack: u64) -> (bool, usize, usize) {
    let bytes = std::fs::read(h.segments().join(format!("doc-{pack:06}.pack"))).unwrap();
    let header = FileHeader::decode(&bytes[..FileHeader::LEN], FileKind::Pack).unwrap();
    let blocked = header.block_codec != FRAMES_LAYOUT;
    let mut pos = FileHeader::LEN;
    while pos < bytes.len() - SealFooter::LEN {
        let (at, len, next) = if blocked {
            let b = BlockHeader::decode(&bytes[pos..]).unwrap();
            let len = b.uncompressed_len as usize;
            (
                pos + BlockHeader::LEN,
                len,
                pos + BlockHeader::LEN + b.compressed_len as usize,
            )
        } else {
            let len = 12 + u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            (pos, len, pos + len)
        };
        if len > BLOCK_TARGET_MAX_BYTES {
            return (blocked, at, len);
        }
        pos = next;
    }
    panic!("no oversized frame");
}

/// A Pack holding a 1 MiB record between small ones, unblocked as sealed or blocked by a
/// compaction, with every pool at its floor; returns the Shard and the Pack's id.
fn oversized_pack(h: &Harness, blocked: bool) -> (Shard, u64) {
    let shard = h.open_real();
    let big = vec![0x42u8; 1 << 20];
    append(&shard, "a", vec![put("a", b"before")]).unwrap();
    append(&shard, "big", vec![put("big", &big)]).unwrap();
    append(&shard, "c", vec![put("c", b"after")]).unwrap();
    age_seal(h, &shard);
    let mut pack = shard.packs()[0].pack_id;
    if blocked {
        flush_for_compaction(&shard, &h.config);
        compacted(shard.compact_packs(&[pack]));
        pack = shard.packs()[0].pack_id;
    }
    assert_eq!(oversized_frame(h, pack).0, blocked);
    (shard, pack)
}

/// Flips byte `at` (clamped to the frame) of the oversized frame of Pack `pack`.
fn damage(h: &Harness, pack: u64, at: usize) {
    let (_, frame, len) = oversized_frame(h, pack);
    let path = h.segments().join(format!("doc-{pack:06}.pack"));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[frame + at.min(len - 1)] ^= 0x01;
    std::fs::write(&path, &bytes).unwrap();
}

#[test]
fn a_damaged_piece_of_an_oversized_block_fails_reads_and_compaction_and_publishes_nothing() {
    let piece = floor_config().pack.block_target_max_bytes as usize;
    // The frame's length, its CRCs, its tag, its Primary key, both ends of a piece, the last.
    for blocked in [false, true] {
        for at in [0, 5, 9, 12, 30, piece - 1, piece, 3 * piece + 7, usize::MAX] {
            let h = harness_with(floor_config());
            let (shard, pack) = oversized_pack(&h, blocked);
            append(&shard, "a2", vec![put("a", b"rewritten")]).unwrap();
            age_seal(&h, &shard);
            flush_for_compaction(&shard, &h.config);
            drop(shard);
            damage(&h, pack, at);

            let shard = h.open_real();
            let before = shard.packs();
            let corrupt = |r: Result<_, LogError>| matches!(r, Err(LogError::Corrupt { .. }));
            let what = format!("blocked {blocked}, byte {at}");
            assert!(corrupt(shard.get(b"big").map(|_| ())), "get, {what}");
            assert!(corrupt(shard.replay(1, |_| {})), "replay, {what}");
            let compaction = shard.compact_packs(&[pack]);
            assert!(corrupt(compaction.map(|_| ())), "compaction, {what}");
            assert_eq!(shard.packs(), before, "nothing published, {what}");
            assert_eq!(payload(&shard, "c"), cbor_payload(b"after"));
        }
    }
}

#[test]
fn a_dead_oversized_record_is_checked_before_compaction_drops_it() {
    for blocked in [false, true] {
        let h = harness_with(floor_config());
        let (shard, pack) = oversized_pack(&h, blocked);
        append(&shard, "big2", vec![put("big", b"small now")]).unwrap();
        age_seal(&h, &shard);
        flush_for_compaction(&shard, &h.config);
        drop(shard);
        damage(&h, pack, usize::MAX);
        let shard = h.open_real();
        let before = shard.packs();
        assert!(
            matches!(shard.compact_packs(&[pack]), Err(LogError::Corrupt { .. })),
            "blocked {blocked}"
        );
        assert_eq!(shard.packs(), before);
    }
}

#[test]
fn a_torn_or_damaged_oversized_frame_in_the_active_log_is_cut_or_refused() {
    let h = harness_with(floor_config());
    let shard = h.open_real();
    append(&shard, "a", vec![put("a", b"before")]).unwrap();
    let committed = std::fs::metadata(h.active_log()).unwrap().len();
    append(&shard, "big", vec![put("big", &vec![0x42u8; 1 << 20])]).unwrap();
    drop(shard);
    let whole = std::fs::read(h.active_log()).unwrap();

    // Torn inside the big frame, past several pieces: cut back to the first Batch. Losing the
    // derived directories makes the cut Batch unacknowledged as far as open can tell.
    std::fs::write(h.active_log(), &whole[..whole.len() - 1000]).unwrap();
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    let shard = h.open_real();
    assert_eq!(payload(&shard, "a"), cbor_payload(b"before"));
    assert!(shard.get(b"big").unwrap().is_none());
    drop(shard);
    assert_eq!(std::fs::metadata(h.active_log()).unwrap().len(), committed);

    // Damaged inside the big frame with valid frames after it: refuse and modify nothing.
    let mut damaged = whole.clone();
    damaged[committed as usize + 300_000] ^= 0x01;
    std::fs::write(h.active_log(), &damaged).unwrap();
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    assert!(matches!(
        h.try_open(std::sync::Arc::new(thoth_engine::fs::RealFs)),
        Err(LogError::Corrupt { .. })
    ));
    assert_eq!(std::fs::read(h.active_log()).unwrap(), damaged);
}

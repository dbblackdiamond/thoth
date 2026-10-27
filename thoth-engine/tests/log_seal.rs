//! Sealing the active log into Packs: triggers, Pack layout, block directory, reopen.
mod common;
use common::*;
use std::path::Path;
use std::time::Duration;
use thoth_engine::config::{BlockCodec, EngineConfig};
use thoth_engine::log::Shard;
use thoth_format::*;

/// Tiny blocks and seals so a few Batches produce several blocks and Packs.
fn seal_config(codec: BlockCodec) -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.pack.block_codec = codec;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

struct DecodedBlock {
    offset: u64,
    header: BlockHeader,
    records: Vec<LogRecord>,
}

/// Decodes a Pack with thoth-format and the codec crates alone, not the engine's reader.
fn decode_pack(path: &Path) -> (FileHeader, Vec<DecodedBlock>, SealFooter) {
    let bytes = std::fs::read(path).unwrap();
    let header = FileHeader::decode(&bytes, FileKind::Pack).unwrap();
    let footer = SealFooter::decode(&bytes).unwrap();
    let mut blocks = Vec::new();
    let mut pos = FileHeader::LEN;
    while pos < bytes.len() - SealFooter::LEN {
        let bh = BlockHeader::decode(&bytes[pos..]).unwrap();
        let start = pos + BlockHeader::LEN;
        let stored = &bytes[start..start + bh.compressed_len as usize];
        bh.verify(stored).unwrap();
        let len = bh.uncompressed_len as usize;
        let raw = if bh.compressed_len == bh.uncompressed_len {
            stored.to_vec()
        } else {
            match header.block_codec {
                1 => lz4_flex::block::decompress(stored, len).unwrap(),
                2 => zstd::bulk::decompress(stored, len).unwrap(),
                other => panic!("compressed block under codec {other}"),
            }
        };
        assert_eq!(raw.len(), len);
        let mut records = Vec::new();
        let scan = scan_frames(&raw, |_, r| records.push(r));
        assert_eq!(scan.tail, Tail::Clean);
        blocks.push(DecodedBlock {
            offset: pos as u64,
            header: bh,
            records,
        });
        pos = start + bh.compressed_len as usize;
    }
    assert_eq!(
        pos,
        bytes.len() - SealFooter::LEN,
        "blocks end at the footer"
    );
    (header, blocks, footer)
}

fn is_put(r: &LogRecord) -> bool {
    matches!(r.body, RecordBody::Put(_))
}

/// Checks one sealed Pack against the format rules and returns its records.
fn check_pack(h: &Harness, pack_id: u64, codec: BlockCodec) -> Vec<LogRecord> {
    let pack = h.segments().join(format!("doc-{pack_id:06}.pack"));
    let (header, blocks, footer) = decode_pack(&pack);
    assert_eq!(header.pack_id, pack_id);
    assert_eq!(header.block_codec, codec.id());
    assert_eq!(header.origin_shard_id, IDENTITY.shard_id);
    let records: Vec<LogRecord> = blocks.iter().flat_map(|b| b.records.clone()).collect();
    assert_eq!(footer.record_count, records.len() as u64);
    assert_eq!(footer.block_count, blocks.len() as u32);
    assert_eq!(header.first_seq, records[0].seq);
    assert_eq!(footer.last_seq, records.last().unwrap().seq);
    let puts: Vec<u64> = records
        .iter()
        .filter(|r| is_put(r))
        .map(|r| r.seq)
        .collect();
    assert_eq!(footer.min_put_seq, puts[0]);
    assert_eq!(footer.max_put_seq, *puts.last().unwrap());
    for b in &blocks {
        let first_put = b
            .records
            .iter()
            .find(|r| is_put(r))
            .map_or(NO_PUT_SEQ, |r| r.seq);
        assert_eq!(b.header.first_put_seq, first_put);
        assert!(
            b.header.uncompressed_len <= 2048 || b.records.len() == 1,
            "only a lone oversized record exceeds the block target"
        );
    }
    if codec != BlockCodec::None {
        assert!(
            blocks
                .iter()
                .any(|b| b.header.compressed_len < b.header.uncompressed_len),
            "compressible blocks are stored compressed"
        );
    }
    let dir = BlockDirectory::decode(
        &std::fs::read(h.segments().join(format!("doc-{pack_id:06}.dir"))).unwrap(),
    )
    .unwrap();
    assert_eq!(dir.header.pack_id, pack_id);
    for seq in puts {
        let entry = dir.locate(seq).expect("every Put is located");
        let block = blocks.iter().find(|b| b.offset == entry.offset).unwrap();
        assert!(
            block.records.iter().any(|r| r.seq == seq),
            "Put {seq} is in its block"
        );
    }
    records
}

fn fill_until_sealed(shard: &Shard, packs: usize) -> usize {
    let mut n = 0;
    while shard.packs().len() < packs {
        let payload = format!("payload {n} ").repeat(20);
        append(
            shard,
            &format!("op-{n}"),
            vec![put(&format!("pk-{n}"), payload.as_bytes()), delete("gone")],
        )
        .unwrap();
        n += 1;
        assert!(n < 1000, "never sealed");
    }
    n
}

#[test]
fn the_active_log_seals_by_size_into_packs_that_decode_and_locate_every_put() {
    for codec in [BlockCodec::None, BlockCodec::Lz4, BlockCodec::Zstd] {
        let h = harness_with(seal_config(codec));
        let shard = h.open_real();
        let batches = fill_until_sealed(&shard, 2);
        let packs = shard.packs();
        let mut sealed = Vec::new();
        for (i, p) in packs.iter().enumerate() {
            assert_eq!(p.pack_id, i as u64 + 1);
            let records = check_pack(&h, p.pack_id, codec);
            assert_eq!(
                (p.first_seq, p.last_seq),
                (records[0].seq, records.last().unwrap().seq)
            );
            sealed.extend(records);
        }
        assert!(
            matches!(sealed.last().unwrap().body, RecordBody::BatchCommit(_)),
            "Packs hold whole Batches"
        );
        // Packs plus the active log replay every Batch exactly once, in order.
        let all = committed(&shard);
        assert_eq!(all.len(), batches);
        assert_eq!(
            regroup(sealed).as_slice(),
            &all[..regroup_len(&all, packs.last().unwrap().last_seq)]
        );
        drop(shard);

        let shard = h.open_real();
        assert_eq!(shard.packs(), packs, "{codec:?}: Packs are listed on open");
        assert_eq!(committed(&shard), all);
        // Replay from a Seq inside the first Pack starts exactly there.
        let from = packs[0].last_seq - 1;
        let mut seqs = Vec::new();
        shard.replay(from, |r| seqs.push(r.seq)).unwrap();
        assert_eq!(
            seqs,
            (from..=all.last().unwrap().last_seq).collect::<Vec<_>>()
        );
        let ack = append(&shard, "after", vec![put("z", b"z")]).unwrap();
        assert_eq!(ack.first_seq, all.last().unwrap().last_seq + 1);
    }
}

fn regroup_len(all: &[Committed], last_sealed_seq: u64) -> usize {
    all.iter()
        .take_while(|b| b.last_seq <= last_sealed_seq)
        .count()
}

#[test]
fn the_active_log_seals_by_age_and_an_empty_log_never_seals() {
    let h = harness();
    let telemetry = thoth_engine::telemetry::Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    h.clock.advance(h.config.log.seal_age * 2);
    std::thread::sleep(Duration::from_millis(20));
    assert!(
        shard.packs().is_empty(),
        "an empty active log is not sealed"
    );

    append(&shard, "op-1", vec![put("a", b"1")]).unwrap();
    std::thread::sleep(Duration::from_millis(20));
    assert!(shard.packs().is_empty(), "too young to seal");
    h.clock.advance(h.config.log.seal_age);
    eventually("an age seal", || shard.packs().len() == 1);
    h.clock.advance(h.config.log.seal_age * 2);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(shard.packs().len(), 1, "the fresh active log is empty");
    let p = &shard.packs()[0];
    assert_eq!(
        (p.first_seq, p.last_seq, p.min_put_seq, p.max_put_seq),
        (1, 3, 2, 2)
    );
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.counter(thoth_engine::log::metric_names::SEALS, &[]),
        Some(1)
    );
    assert_eq!(
        snap.gauge(thoth_engine::log::metric_names::ACTIVE_BYTES, &[]),
        Some(64.0)
    );
    assert_eq!(
        snap.pool_bytes(thoth_engine::config::Pool::Compaction),
        Some(0),
        "seal buffers are released"
    );
}

#[test]
fn an_oversized_record_gets_a_block_of_its_own() {
    let h = harness_with(seal_config(BlockCodec::Lz4));
    let shard = h.open_real();
    let big = vec![7u8; 10_000];
    append(&shard, "small", vec![put("a", b"1")]).unwrap();
    append(&shard, "big", vec![put("b", &big), put("c", b"3")]).unwrap();
    eventually("a size seal", || shard.packs().len() == 1);
    let (_, blocks, _) = decode_pack(&h.segments().join("doc-000001.pack"));
    let lone = blocks
        .iter()
        .find(|b| b.records.iter().any(|r| r.seq == 5))
        .unwrap();
    assert_eq!(lone.records.len(), 1);
    assert!(lone.header.uncompressed_len > 10_000);
    check_pack(&h, 1, BlockCodec::Lz4);
}

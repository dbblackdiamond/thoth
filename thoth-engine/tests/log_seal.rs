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

/// Decodes a blocked Pack (compaction's) with thoth-format and the codec crates alone, not the
/// engine's reader.
fn decode_blocked_pack(path: &Path) -> (FileHeader, Vec<DecodedBlock>, SealFooter) {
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

/// One frame of an unblocked Pack: its file offset, length and record.
struct DecodedFrame {
    offset: u64,
    len: u64,
    record: LogRecord,
}

/// Decodes a sealed Pack, the rotated log sealed in place (F11), with thoth-format alone.
fn decode_pack(path: &Path) -> (FileHeader, Vec<DecodedFrame>, SealFooter) {
    let bytes = std::fs::read(path).unwrap();
    let header = FileHeader::decode(&bytes, FileKind::Pack).unwrap();
    assert_eq!(header.block_codec, FRAMES_LAYOUT, "a seal writes no blocks");
    let footer = SealFooter::decode(&bytes).unwrap();
    let body = &bytes[FileHeader::LEN..bytes.len() - SealFooter::LEN];
    let mut frames = Vec::new();
    let scan = scan_frames(body, |at, record| {
        frames.push(DecodedFrame {
            offset: (FileHeader::LEN + at) as u64,
            len: 0,
            record,
        })
    });
    assert_eq!(scan.tail, Tail::Clean, "frames run up to the footer");
    let ends: Vec<u64> = (frames.iter().skip(1).map(|f| f.offset))
        .chain([(bytes.len() - SealFooter::LEN) as u64])
        .collect();
    for (f, end) in frames.iter_mut().zip(ends) {
        f.len = end - f.offset;
    }
    (header, frames, footer)
}

fn is_put(r: &LogRecord) -> bool {
    matches!(r.body, RecordBody::Put(_))
}

/// Checks the header and footer of a Pack holding `records`.
fn check_footer(header: &FileHeader, footer: &SealFooter, records: &[LogRecord]) -> Vec<u64> {
    assert_eq!(header.origin_shard_id, IDENTITY.shard_id);
    assert_eq!(footer.record_count, records.len() as u64);
    assert_eq!(header.first_seq, records[0].seq);
    assert_eq!(footer.last_seq, records.last().unwrap().seq);
    let puts: Vec<u64> = records
        .iter()
        .filter(|r| is_put(r))
        .map(|r| r.seq)
        .collect();
    assert_eq!(
        footer.min_put_seq,
        puts.first().copied().unwrap_or(NO_PUT_SEQ)
    );
    assert_eq!(
        footer.max_put_seq,
        puts.last().copied().unwrap_or(NO_PUT_SEQ)
    );
    puts
}

fn read_dir(h: &Harness, pack_id: u64) -> BlockDirectory {
    let dir = BlockDirectory::decode(
        &std::fs::read(h.segments().join(format!("doc-{pack_id:06}.dir"))).unwrap(),
    )
    .unwrap();
    assert_eq!(dir.header.pack_id, pack_id);
    dir
}

/// Checks one sealed Pack against the format rules (F11, F12, L8) and returns its records.
/// Block targets are `seal_config`'s: 512 to 2048 bytes.
fn check_pack(h: &Harness, pack_id: u64) -> Vec<LogRecord> {
    let pack = h.segments().join(format!("doc-{pack_id:06}.pack"));
    let (header, frames, footer) = decode_pack(&pack);
    assert_eq!(header.pack_id, pack_id);
    let records: Vec<LogRecord> = frames.iter().map(|f| f.record.clone()).collect();
    check_footer(&header, &footer, &records);
    let dir = read_dir(h, pack_id);
    // Each entry starts a block at a frame, named by the block's first Put.
    for (i, e) in dir.entries.iter().enumerate() {
        assert!(
            frames.iter().any(|f| f.offset == e.offset),
            "entry {i} starts at a frame"
        );
        let next = dir.entries.get(i + 1).map_or(u64::MAX, |n| n.offset);
        let first = frames
            .iter()
            .find(|f| (e.offset..next).contains(&f.offset) && is_put(&f.record))
            .expect("a listed block holds a Put");
        assert_eq!(first.record.seq, e.first_put_seq);
    }
    // Every Put lies within the block target of its entry, or is a lone oversized frame, and
    // its block's frame table names exactly its frame, in Seq order (F12).
    let bytes = std::fs::read(h.segments().join(format!("doc-{pack_id:06}.dir"))).unwrap();
    let mut slots = 0;
    for f in frames.iter().filter(|f| is_put(&f.record)) {
        let e = dir.locate(f.record.seq).expect("every Put is located");
        let reach = f.offset + f.len - e.offset;
        assert!(
            reach <= 2048 || (e.offset == f.offset && f.len > 2048),
            "Put {} ends {reach} bytes past its block's start",
            f.record.seq
        );
        let i = dir.position(f.record.seq).unwrap();
        let (at, n) = dir.frames_at(i);
        let table = FrameSlot::decode_table(&bytes[at as usize..][..n], e.frames_crc).unwrap();
        let slot = FrameSlot {
            seq_delta: (f.record.seq - e.first_put_seq) as u32,
            offset: (f.offset - e.offset) as u32,
            len: f.len as u32,
        };
        assert!(table.contains(&slot), "Put {}: {table:?}", f.record.seq);
        assert!(table.windows(2).all(|w| w[0].seq_delta < w[1].seq_delta));
        slots += 1;
    }
    let tables = dir.entries.last().map_or(0, |e| e.frames_end);
    assert_eq!(tables, slots, "one slot per Put");
    assert!(footer.block_count as usize >= dir.entries.len());
    records
}

/// Checks one blocked Pack, as compaction writes it, and returns its records.
fn check_blocked_pack(h: &Harness, pack_id: u64, codec: BlockCodec) -> Vec<LogRecord> {
    let pack = h.segments().join(format!("doc-{pack_id:06}.pack"));
    let (header, blocks, footer) = decode_blocked_pack(&pack);
    assert_eq!(header.pack_id, pack_id);
    assert_eq!(header.block_codec, codec.id());
    let records: Vec<LogRecord> = blocks.iter().flat_map(|b| b.records.clone()).collect();
    let puts = check_footer(&header, &footer, &records);
    assert_eq!(footer.block_count, blocks.len() as u32);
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
    let dir = read_dir(h, pack_id);
    assert_eq!(
        dir.entries.len(),
        blocks
            .iter()
            .filter(|b| b.header.first_put_seq != NO_PUT_SEQ)
            .count()
    );
    // A compressed block is read whole: no frame table. A raw one's table names exactly its
    // Puts' frames, counted from the block header (F12).
    let bytes = std::fs::read(h.segments().join(format!("doc-{pack_id:06}.dir"))).unwrap();
    for (i, e) in dir.entries.iter().enumerate() {
        let block = blocks.iter().find(|b| b.offset == e.offset).unwrap();
        let (at, n) = dir.frames_at(i);
        let table = FrameSlot::decode_table(&bytes[at as usize..][..n], e.frames_crc).unwrap();
        if block.header.compressed_len < block.header.uncompressed_len {
            assert!(table.is_empty(), "block {i} is compressed: {table:?}");
            continue;
        }
        let mut want = Vec::new();
        let mut offset = BlockHeader::LEN as u32;
        for r in &block.records {
            let mut frame = Vec::new();
            r.encode(&mut frame).unwrap();
            if is_put(r) {
                want.push(FrameSlot {
                    seq_delta: (r.seq - e.first_put_seq) as u32,
                    offset,
                    len: frame.len() as u32,
                });
            }
            offset += frame.len() as u32;
        }
        assert_eq!(table, want, "block {i} is raw");
    }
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
    // A rotation after the last Pack may still be sealing in the background: let it publish,
    // so the Packs are stable.
    shard.settle_seals().unwrap();
    n
}

#[test]
fn the_active_log_seals_by_size_into_packs_that_decode_and_locate_every_put() {
    use std::os::unix::fs::MetadataExt;
    let h = harness_with(seal_config(BlockCodec::Lz4));
    let shard = h.open_real();
    // The seal rewrites no frame: the first Pack is the first active log's inode.
    let first_log = std::fs::metadata(h.active_log()).unwrap().ino();
    let batches = fill_until_sealed(&shard, 2);
    let packs = shard.packs();
    let first_pack = h.segments().join("doc-000001.pack");
    assert_eq!(std::fs::metadata(first_pack).unwrap().ino(), first_log);
    let mut sealed = Vec::new();
    for (i, p) in packs.iter().enumerate() {
        assert_eq!(p.pack_id, i as u64 + 1);
        let records = check_pack(&h, p.pack_id);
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
    assert_eq!(shard.packs(), packs, "Packs are listed on open");
    assert_eq!(committed(&shard), all);
    // Every Put reads back from its Pack through the block directory.
    for n in 0..batches {
        let rev = shard.get(format!("pk-{n}").as_bytes()).unwrap().unwrap();
        assert_eq!(
            rev.payload,
            cbor_payload(format!("payload {n} ").repeat(20))
        );
    }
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

#[test]
fn compaction_writes_blocked_packs_that_decode_with_each_codec() {
    for codec in [BlockCodec::None, BlockCodec::Lz4, BlockCodec::Zstd] {
        let h = harness_with(seal_config(codec));
        let shard = h.open_real();
        let batches = fill_until_sealed(&shard, 2);
        flush_for_compaction(&shard, &h.config);
        let inputs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
        // The merge holds the oldest Pack, so it drops the DeleteByIds (ADR-0005).
        let before: Vec<LogRecord> = (inputs.iter())
            .flat_map(|&id| check_pack(&h, id))
            .filter(|r| !matches!(r.body, RecordBody::DeleteById { .. }))
            .collect();
        let outcome = shard.compact_packs(&inputs).unwrap();
        let thoth_engine::log::CompactionOutcome::Compacted(report) = outcome else {
            panic!("{codec:?}: {outcome:?}")
        };
        let after: Vec<LogRecord> = (report.outputs.iter())
            .flat_map(|p| check_blocked_pack(&h, p.pack_id, codec))
            .collect();
        // No Put is dead: the outputs keep every other record of the unblocked inputs.
        assert_eq!(after, before, "{codec:?}");
        for n in 0..batches {
            let rev = shard.get(format!("pk-{n}").as_bytes()).unwrap().unwrap();
            assert_eq!(
                rev.payload,
                cbor_payload(format!("payload {n} ").repeat(20))
            );
        }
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
    // The seal is counted once the sealing log's removal is durable, after the Pack is listed.
    eventually("the seal counted", || {
        telemetry
            .snapshot()
            .counter(thoth_engine::log::metric_names::SEALS, &[])
            == Some(1)
    });
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.gauge(
            thoth_engine::log::metric_names::ACTIVE_BYTES,
            &[("shard", &IDENTITY.label())]
        ),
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
    let (_, frames, _) = decode_pack(&h.segments().join("doc-000001.pack"));
    let big = frames.iter().find(|f| f.record.seq == 5).unwrap();
    assert!(big.len > 10_000);
    // Its block starts at it, and the next Put starts the next block.
    let dir = read_dir(&h, 1);
    assert_eq!(dir.locate(5).unwrap().offset, big.offset);
    assert_eq!(dir.locate(6).unwrap().offset, big.offset + big.len);
    check_pack(&h, 1);
}

#[test]
fn a_slow_replay_never_holds_up_commits_or_seals() {
    let h = harness_with(seal_config(BlockCodec::Lz4));
    let shard = std::sync::Arc::new(h.open(unsynced_fs()));
    fill_until_sealed(&shard, 1);
    let before = shard.committed_seq();
    // The visitor parks on its first record until the test lets it go.
    let (started_tx, started) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let replayer = {
        let shard = shard.clone();
        std::thread::spawn(move || {
            let mut seqs = Vec::new();
            shard
                .replay(1, |r| {
                    if seqs.is_empty() {
                        started_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                    }
                    seqs.push(r.seq);
                })
                .unwrap();
            seqs
        })
    };
    started.recv().unwrap();
    let appender = {
        let shard = shard.clone();
        std::thread::spawn(move || {
            let packs_before = shard.packs().len();
            let mut n = 0;
            while shard.packs().len() == packs_before {
                let payload = format!("during replay {n} ").repeat(20);
                let op = format!("during-{n}");
                append(&shard, &op, vec![put("p", payload.as_bytes())]).unwrap();
                n += 1;
                assert!(n < 1000, "never sealed");
            }
        })
    };
    join_within(appender, "commits and a seal while a replay is parked");
    release.send(()).unwrap();
    let seqs = replayer.join().unwrap();
    assert_eq!(seqs, (1..=seqs.len() as u64).collect::<Vec<_>>());
    assert!(
        seqs.len() as u64 >= before,
        "the replay saw at least what was committed when it began"
    );
}

#[test]
fn a_seal_that_fails_after_swapping_the_active_log_leaves_replay_consistent() {
    use thoth_engine::fs::{FaultFs, OpKind};
    let h = harness_with(seal_config(BlockCodec::Lz4));
    let fault = std::sync::Arc::new(FaultFs::new(unsynced_fs()));
    let shard = h.open(fault.clone());
    // The first seal syncs segments/, then docs/ after renaming the new active log in: fail that.
    fault.fail_at(OpKind::SyncDir, fault.op_count(OpKind::SyncDir) + 2);
    let mut n = 0;
    while append(&shard, &format!("op-{n}"), vec![put("p", &[n as u8; 300])]).is_ok() {
        n += 1;
        assert!(n < 1000, "the seal never ran");
    }
    // The manifest is published only once the rename is durable, so readers keep the old
    // manifest and the old active log, whose handle still reads every committed record.
    assert!(
        shard.packs().is_empty(),
        "an uncommitted seal publishes nothing"
    );
    let mut seqs = Vec::new();
    shard.replay(1, |r| seqs.push(r.seq)).unwrap();
    assert_eq!(seqs, (1..=shard.committed_seq()).collect::<Vec<_>>());
}

#[test]
fn sealing_an_oversized_record_holds_it_once() {
    let config = seal_config(BlockCodec::Lz4);
    let block_max = config.pack.block_target_max_bytes as f64;
    let h = harness_with(config);
    let telemetry = thoth_engine::telemetry::Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let record = 1 << 20;
    append(&shard, "big", vec![put("b", &vec![9u8; record])]).unwrap();
    eventually("a size seal", || shard.packs().len() == 1);
    let snap = telemetry.snapshot();
    let peak = snap
        .gauge(
            thoth_engine::log::metric_names::SEAL_PEAK_BYTES,
            &[("shard", &IDENTITY.label())],
        )
        .unwrap();
    // One copy of the frame (record plus framing) and at most two block-sized buffers.
    assert!(peak >= record as f64, "the frame itself is counted: {peak}");
    assert!(
        peak <= record as f64 + 64.0 + 2.0 * block_max,
        "held twice: {peak}"
    );
    assert_eq!(
        snap.pool_bytes(thoth_engine::config::Pool::Compaction),
        Some(0)
    );
    check_pack(&h, 1);
}

fn pack_files(h: &Harness) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(h.segments())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn a_regressed_active_log_refuses_to_open_and_deletes_no_pack() {
    let h = harness_with(seal_config(BlockCodec::Lz4));
    let shard = h.open_real();
    append(&shard, "first", vec![put("a", b"1")]).unwrap();
    drop(shard);
    let old_log = std::fs::read(h.active_log()).unwrap();
    let shard = h.open_real();
    fill_until_sealed(&shard, 2);
    drop(shard);
    let packs = pack_files(&h);
    std::fs::write(h.active_log(), &old_log).unwrap();

    let err = h
        .try_open(std::sync::Arc::new(thoth_engine::fs::RealFs))
        .err();
    assert!(
        matches!(err, Some(thoth_engine::log::LogError::Inconsistent { .. })),
        "{err:?}"
    );
    assert_eq!(pack_files(&h), packs, "committed Packs survive");
}

#[test]
fn a_missing_leading_pack_refuses_to_open() {
    let h = harness_with(seal_config(BlockCodec::Lz4));
    let shard = h.open_real();
    fill_until_sealed(&shard, 2);
    drop(shard);
    std::fs::remove_file(h.segments().join("doc-000001.pack")).unwrap();
    std::fs::remove_file(h.segments().join("doc-000001.dir")).unwrap();
    let err = h
        .try_open(std::sync::Arc::new(thoth_engine::fs::RealFs))
        .err();
    assert!(
        matches!(err, Some(thoth_engine::log::LogError::Inconsistent { .. })),
        "{err:?}"
    );
}

#[test]
fn a_pack_of_deletes_only_has_no_put_range_and_an_empty_directory() {
    let h = harness_with(seal_config(BlockCodec::Zstd));
    let shard = h.open_real();
    let mut n = 0;
    while shard.packs().is_empty() {
        let pks: Vec<_> = (0..8)
            .map(|i| delete(&format!("gone-{n}-{i}-{}", "x".repeat(40))))
            .collect();
        append(&shard, &format!("del-{n}"), pks).unwrap();
        n += 1;
        assert!(n < 1000, "never sealed");
    }
    let p = &shard.packs()[0];
    assert_eq!((p.min_put_seq, p.max_put_seq), (NO_PUT_SEQ, NO_PUT_SEQ));
    let records = check_pack(&h, 1);
    assert!(records.iter().all(|r| !is_put(r)));
    drop(shard);
    let shard = h.open_real();
    assert_eq!(shard.packs()[0], *p, "a Put-less Pack lists on open");
}

//! Tombstone runs of a visibility generation: golden layout (F2), refusals of corrupt and
//! forged runs, and round trips.
mod common;
use common::golden;
use proptest::prelude::*;
use thoth_format::*;

fn header() -> FileHeader {
    FileHeader {
        tenant_id: 0x11,
        collection_id: 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff,
        origin_shard_id: 3,
        pack_id: 0,
        first_seq: 1,
        block_codec: 0,
    }
}

/// Put_seqs 5, 7 and 300, two per block.
fn sample() -> Vec<u8> {
    encode_tombstones(header(), 2, &[5, 7, 300]).unwrap()
}

fn read_all(bytes: &[u8]) -> Vec<u64> {
    read_entries(bytes).into_iter().map(|(s, _)| s).collect()
}

fn read_entries(bytes: &[u8]) -> Vec<(u64, u64)> {
    let f = verify_index_file(bytes, FileKind::Tombstones).unwrap();
    let dir = TombstoneDirectory::decode(&bytes[f.dir_offset as usize..][..f.dir_len as usize], &f)
        .unwrap();
    dir.blocks
        .iter()
        .flat_map(|b| {
            decode_tombstone_entries(&bytes[b.offset as usize..][..b.len as usize], b).unwrap()
        })
        .collect()
}

fn encode_deferred(block: u32, entries: &[(u64, u64)]) -> Result<Vec<u8>, FormatError> {
    let mut w = TombstoneWriter::deferred(header(), block)?;
    let mut out = w.header_bytes().to_vec();
    for &(s, k) in entries {
        w.push_killed(s, k, &mut out)?;
    }
    let tail = w.finish(&mut out)?;
    out.extend_from_slice(&tail);
    Ok(out)
}

#[test]
fn deferred_runs_carry_each_killer_and_refuse_a_killer_not_after_its_tombstone() {
    let bytes = encode_deferred(2, &[(5, 9), (7, 8), (300, u64::MAX)]).unwrap();
    assert_eq!(read_entries(&bytes), [(5, 9), (7, 8), (300, u64::MAX)]);
    assert_eq!(read_entries(&sample()), [(5, 0), (7, 0), (300, 0)]);
    assert!(encode_deferred(2, &[(5, 5)]).is_err());
    let mut plain = TombstoneWriter::new(header(), 2).unwrap();
    assert!(plain.push_killed(5, 9, &mut Vec::new()).is_err());
    let mut deferred = TombstoneWriter::deferred(header(), 2).unwrap();
    assert!(deferred.push(5, &mut Vec::new()).is_err());
    // The reader refuses a checksummed killer distance of 0 (5 killed at 5), and takes 4.
    let block = |b: &[u8]| {
        let r = TombstoneBlockRef {
            first: 5,
            last: 5,
            count: 1,
            offset: 64,
            len: b.len() as u32,
            crc: crc32c::crc32c(b),
            deferred: true,
        };
        decode_tombstone_entries(b, &r)
    };
    assert_eq!(block(&[5, 4]).unwrap(), [(5, 9)]);
    assert!(matches!(block(&[5, 0]), Err(FormatError::Malformed(_))));
}

/// A run's footer: `field_id` 0 (plain) or 1 (deferred), nothing else, even checksummed.
#[test]
fn a_run_footer_with_another_field_id_is_refused() {
    let bytes = sample();
    let f = verify_index_file(&bytes, FileKind::Tombstones).unwrap();
    let decode = |field_id| {
        let footer = IndexFooter { field_id, ..f }.encode();
        IndexFooter::decode(&footer, bytes.len() as u64, FileKind::Tombstones)
    };
    assert!(decode(1).is_ok());
    assert!(matches!(decode(2), Err(FormatError::Malformed(_))));
}

#[test]
fn a_tombstone_run_round_trips_golden_bytes() {
    let bytes = golden("tombstones.hex");
    assert_eq!(sample(), bytes);
    assert_eq!(read_all(&bytes), [5, 7, 300]);
    let f = verify_index_file(&bytes, FileKind::Tombstones).unwrap();
    let dir = TombstoneDirectory::decode(&bytes[f.dir_offset as usize..][..f.dir_len as usize], &f)
        .unwrap();
    assert_eq!(dir.overlapping(0, 4).len(), 0);
    assert_eq!(dir.overlapping(6, 6).len(), 1);
    assert_eq!(dir.overlapping(8, 299).len(), 0);
    assert_eq!(dir.overlapping(7, 300).len(), 2);
    assert_eq!(dir.overlapping(301, u64::MAX).len(), 0);
}

#[test]
fn every_single_bit_flip_and_truncation_of_a_run_is_refused() {
    let bytes = sample();
    for i in 0..bytes.len() {
        for bit in 0..8 {
            let mut b = bytes.clone();
            b[i] ^= 1 << bit;
            assert!(
                verify_index_file(&b, FileKind::Tombstones).is_err(),
                "byte {i} bit {bit}"
            );
        }
    }
    for n in 0..bytes.len() {
        assert!(verify_index_file(&bytes[..n], FileKind::Tombstones).is_err());
    }
    assert!(verify_index_file(&bytes, FileKind::NumericIndex).is_err());
}

#[test]
fn forged_blocks_and_directories_are_malformed() {
    let block = |b: &[u8], first: u64, last: u64, count: u32| {
        let r = TombstoneBlockRef {
            first,
            last,
            count,
            offset: 64,
            len: b.len() as u32,
            crc: crc32c::crc32c(b),
            deferred: false,
        };
        decode_tombstone_block(b, &r)
    };
    assert_eq!(block(&[5, 2], 5, 7, 2).unwrap(), [5, 7]);
    for (what, bytes, first, last, count) in [
        ("zero gap", vec![5, 0], 5, 5, 2),
        ("overlong varint", vec![0x85, 0x00], 5, 5, 1),
        ("u64 overflow", vec![0xff; 10], 0, 0, 1),
        (
            "sum overflows",
            [vec![0xff; 9], vec![0x01, 0x02]].concat(),
            u64::MAX,
            u64::MAX,
            2,
        ),
        ("first disagrees", vec![5, 2], 4, 7, 2),
        ("last disagrees", vec![5, 2], 5, 8, 2),
        ("trailing", vec![5, 2, 1], 5, 7, 2),
    ] {
        let e = block(&bytes, first, last, count).unwrap_err();
        assert!(matches!(e, FormatError::Malformed(_)), "{what}: {e:?}");
    }
    // Directories: forged and checksummed.
    let good = sample();
    let f = verify_index_file(&good, FileKind::Tombstones).unwrap();
    let dir = good[f.dir_offset as usize..][..f.dir_len as usize].to_vec();
    let forge = |edit: &dyn Fn(&mut Vec<u8>)| {
        let mut d = dir.clone();
        edit(&mut d);
        let f2 = IndexFooter {
            dir_len: d.len() as u32,
            dir_crc: crc32c::crc32c(&d),
            ..f
        };
        TombstoneDirectory::decode(&d, &f2)
    };
    let at = |block: usize, field: usize| 4 + block * 28 + field;
    for (what, edit) in [
        (
            "blocks overlap",
            Box::new(move |d: &mut Vec<u8>| {
                d[at(1, 0)..at(1, 8)].copy_from_slice(&7u64.to_le_bytes())
            }) as Box<dyn Fn(&mut Vec<u8>)>,
        ),
        (
            "first above last",
            Box::new(move |d: &mut Vec<u8>| {
                d[at(0, 0)..at(0, 8)].copy_from_slice(&9u64.to_le_bytes())
            }),
        ),
        (
            "count zero",
            Box::new(move |d: &mut Vec<u8>| {
                d[at(1, 16)..at(1, 20)].copy_from_slice(&0u32.to_le_bytes())
            }),
        ),
        (
            "count beyond the block size",
            Box::new(move |d: &mut Vec<u8>| {
                d[at(1, 16)..at(1, 20)].copy_from_slice(&3u32.to_le_bytes())
            }),
        ),
        (
            "span too small",
            Box::new(move |d: &mut Vec<u8>| {
                d[at(0, 8)..at(0, 16)].copy_from_slice(&5u64.to_le_bytes())
            }),
        ),
        (
            "len shorter than the keys",
            Box::new(move |d: &mut Vec<u8>| {
                d[at(0, 20)..at(0, 24)].copy_from_slice(&1u32.to_le_bytes())
            }),
        ),
        (
            "huge block count",
            Box::new(move |d: &mut Vec<u8>| d[0..4].copy_from_slice(&u32::MAX.to_le_bytes())),
        ),
    ] {
        let e = forge(&*edit).unwrap_err();
        assert!(
            matches!(e, FormatError::Malformed(_) | FormatError::Truncated { .. }),
            "{what}: {e:?}"
        );
    }
    // Every block but the last is full: the same blocks under block size 3 leave the first
    // with 2 of 3.
    let wider = IndexFooter { block_size: 3, ..f };
    assert!(matches!(
        TombstoneDirectory::decode(&dir, &wider),
        Err(FormatError::Malformed(_))
    ));
}

#[test]
fn writers_refuse_unordered_keys_and_stay_unchanged() {
    let mut w = TombstoneWriter::new(header(), 4).unwrap();
    let mut out = w.header_bytes().to_vec();
    w.push(10, &mut out).unwrap();
    assert!(w.push(10, &mut out).is_err());
    assert!(w.push(3, &mut out).is_err());
    w.push(11, &mut out).unwrap();
    let tail = w.finish(&mut out).unwrap();
    out.extend_from_slice(&tail);
    assert_eq!(read_all(&out), [10, 11]);
    assert!(TombstoneWriter::new(header(), 0).is_err());
    let empty = encode_tombstones(header(), 8, &[]).unwrap();
    assert!(read_all(&empty).is_empty());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn runs_round_trip(seqs in proptest::collection::btree_set(any::<u64>(), 0..300), block in 1u32..20) {
        let seqs: Vec<u64> = seqs.into_iter().collect();
        let bytes = encode_tombstones(header(), block, &seqs).unwrap();
        prop_assert_eq!(read_all(&bytes), seqs);
    }

    #[test]
    fn deferred_runs_round_trip(seqs in proptest::collection::btree_map(0..u64::MAX, 1..u64::MAX, 0..300), block in 1u32..20) {
        let entries: Vec<(u64, u64)> = seqs.into_iter().map(|(s, d)| (s, s.saturating_add(d).max(s + 1))).collect();
        let bytes = encode_deferred(block, &entries).unwrap();
        prop_assert_eq!(read_entries(&bytes), entries);
    }

    #[test]
    fn checksummed_forged_blocks_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..80), first in any::<u64>(), last in any::<u64>(), count in 0u32..40, deferred in any::<bool>()) {
        let r = TombstoneBlockRef { first, last, count, offset: 64, len: bytes.len() as u32, crc: crc32c::crc32c(&bytes), deferred };
        let _ = decode_tombstone_block(&bytes, &r);
    }
}

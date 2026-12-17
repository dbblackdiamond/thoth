//! Every malformed input is a typed error, never a panic or a silently wrong value.
mod common;
use common::golden;
use thoth_format::limits::*;
use thoth_format::*;

const FRAME_FIXTURES: [&str; 7] = [
    "record_batch_start.hex",
    "record_put.hex",
    "record_delete_by_id.hex",
    "record_delete_by_filter.hex",
    "record_delete_doc_keys.hex",
    "record_delete_job_done.hex",
    "record_batch_commit.hex",
];

use common::{forge_frame, forge_put};

fn put_with(pk: Vec<u8>, vectors: Vec<InlineVector>, payload: Vec<u8>) -> LogRecord {
    LogRecord {
        seq: 1,
        body: RecordBody::Put(Put {
            pk,
            vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload,
        }),
    }
}

fn encode(record: &LogRecord) -> Result<Vec<u8>, FormatError> {
    let mut out = Vec::new();
    record.encode(&mut out).map(|_| out)
}

#[test]
fn every_strict_prefix_of_a_frame_is_truncated() {
    // A torn tail of the active log must read as Truncated so recovery can cut it off.
    for fixture in FRAME_FIXTURES {
        let bytes = golden(fixture);
        for cut in 0..bytes.len() {
            match LogRecord::decode(&bytes[..cut]) {
                Err(FormatError::Truncated { .. }) => {}
                other => panic!("{fixture} cut at {cut}: {other:?}"),
            }
        }
    }
}

#[test]
fn every_single_bit_flip_in_a_frame_is_rejected() {
    for fixture in FRAME_FIXTURES {
        let bytes = golden(fixture);
        for i in 0..bytes.len() {
            for bit in 0..8 {
                let mut corrupt = bytes.clone();
                corrupt[i] ^= 1 << bit;
                let error = LogRecord::decode(&corrupt).err();
                assert!(error.is_some(), "{fixture} byte {i} bit {bit} decoded");
                // A Put read in place (exact scans, thoth-ng-e6m) fails alike.
                assert_eq!(PutRef::decode(&corrupt).err(), error);
                assert_eq!(LogRecord::decode_owned(corrupt).err(), error);
            }
        }
    }
}

#[test]
fn a_corrupt_body_byte_is_a_bad_crc() {
    let mut bytes = golden("record_put.hex");
    *bytes.last_mut().unwrap() ^= 0xff;
    assert!(matches!(
        LogRecord::decode(&bytes),
        Err(FormatError::BadCrc { .. })
    ));
}

#[test]
fn a_length_beyond_the_frame_limit_is_rejected_before_reading() {
    // A length that passes its own CRC but exceeds the limit is refused without reading the body.
    let mut bytes = golden("record_put.hex");
    bytes[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    let len_crc = crc32c::crc32c(&bytes[..4]);
    bytes[4..8].copy_from_slice(&len_crc.to_le_bytes());
    assert!(matches!(
        LogRecord::decode(&bytes),
        Err(FormatError::RecordTooLarge { .. })
    ));
}

#[test]
fn an_unknown_record_tag_is_rejected() {
    let frame = forge_frame(0x7f, 1, &[]);
    assert_eq!(
        LogRecord::decode(&frame).unwrap_err(),
        FormatError::UnknownRecordTag(0x7f)
    );
}

#[test]
fn an_unknown_payload_encoding_is_rejected() {
    // pk "a", no vectors, encoding 0x09, empty payload.
    let frame = forge_put(1, &[1, 0, b'a', 0], &[0x09, 0, 0, 0, 0]);
    assert_eq!(
        LogRecord::decode(&frame).unwrap_err(),
        FormatError::UnknownPayloadEncoding(0x09)
    );
}

#[test]
fn trailing_bytes_inside_a_frame_are_malformed() {
    let frame = forge_frame(0x03, 1, &[1, 0, b'a', 0xee]);
    assert!(matches!(
        LogRecord::decode(&frame),
        Err(FormatError::Malformed(_))
    ));
}

#[test]
fn a_body_shorter_than_its_fields_is_malformed_not_truncated() {
    // CRCs pass, so the bytes are what the writer wrote: this is a writer bug, not a torn tail.
    for (tag, body) in [
        (0x01u8, &[4u8, 0, b'o'][..]),
        (0x02, &[5, 0, b'a']),
        (0x06, &[9, 0, 0]),
    ] {
        assert!(
            matches!(
                LogRecord::decode(&forge_frame(tag, 1, body)),
                Err(FormatError::Malformed(_))
            ),
            "tag {tag}"
        );
    }
    assert!(matches!(
        LogRecord::decode(&forge_frame(0x03, 1, &[])),
        Err(FormatError::Malformed(_))
    ));
}

#[test]
fn a_flipped_length_byte_is_never_truncated() {
    // Mid-log, a length grown by a bit flip must not look like a torn tail and get cut.
    for fixture in FRAME_FIXTURES {
        let bytes = golden(fixture);
        for i in 0..8 {
            for bit in 0..8 {
                let mut corrupt = bytes.clone();
                corrupt[i] ^= 1 << bit;
                let err = LogRecord::decode(&corrupt).unwrap_err();
                assert!(
                    matches!(err, FormatError::BadCrc { .. }),
                    "{fixture} byte {i} bit {bit}: {err:?}"
                );
            }
        }
    }
}

#[test]
fn a_zero_filled_tail_is_a_bad_crc() {
    assert!(matches!(
        LogRecord::decode(&[0u8; 64]),
        Err(FormatError::BadCrc { .. })
    ));
}

#[test]
fn batch_counts_beyond_the_batch_limit_are_refused() {
    let over = MAX_BATCH_RECORDS as u32 + 1;
    let start = LogRecord {
        seq: 1,
        body: RecordBody::BatchStart(BatchStart {
            op_id: b"o".to_vec(),
            expected_count: over,
            payload_hash: [0; 32],
        }),
    };
    let commit = LogRecord {
        seq: 1,
        body: RecordBody::BatchCommit(BatchCommit {
            op_id: b"o".to_vec(),
            actual_count: over,
            batch_crc32c: 0,
            committed_at_ms: 0,
            entry: None,
        }),
    };
    assert_eq!(
        encode(&start).unwrap_err(),
        FormatError::BatchTooLarge {
            count: over as usize
        }
    );
    assert_eq!(
        encode(&commit).unwrap_err(),
        FormatError::BatchTooLarge {
            count: over as usize
        }
    );
    let mut body = vec![1, 0, b'o'];
    body.extend_from_slice(&over.to_le_bytes());
    body.extend_from_slice(&[0; 32]);
    assert_eq!(
        LogRecord::decode(&forge_frame(0x01, 1, &body)).unwrap_err(),
        FormatError::BatchTooLarge {
            count: over as usize
        }
    );
    let mut body = vec![1, 0, b'o'];
    body.extend_from_slice(&over.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        LogRecord::decode(&forge_frame(0x07, 1, &body)).unwrap_err(),
        FormatError::BatchTooLarge {
            count: over as usize
        }
    );
    let at_limit = LogRecord {
        seq: 1,
        body: RecordBody::BatchCommit(BatchCommit {
            op_id: b"o".to_vec(),
            actual_count: MAX_BATCH_RECORDS as u32,
            batch_crc32c: 0,
            committed_at_ms: 0,
            entry: None,
        }),
    };
    assert!(encode(&at_limit).is_ok());
}

#[test]
fn an_oversize_primary_key_is_refused_on_encode_and_decode() {
    let pk = vec![b'k'; MAX_PK_BYTES + 1];
    assert!(
        encode(&put_with(vec![b'k'; MAX_PK_BYTES], vec![], vec![])).is_ok(),
        "the limit itself is legal"
    );
    assert_eq!(
        encode(&put_with(pk.clone(), vec![], vec![])).unwrap_err(),
        FormatError::PkTooLarge { len: 513 }
    );
    let delete = LogRecord {
        seq: 1,
        body: RecordBody::DeleteById { pk: pk.clone() },
    };
    assert_eq!(
        encode(&delete).unwrap_err(),
        FormatError::PkTooLarge { len: 513 }
    );

    let mut body = (pk.len() as u16).to_le_bytes().to_vec();
    body.extend_from_slice(&pk);
    assert_eq!(
        LogRecord::decode(&forge_frame(0x03, 1, &body)).unwrap_err(),
        FormatError::PkTooLarge { len: 513 }
    );
}

#[test]
fn an_oversize_record_is_refused_on_encode_and_decode() {
    let at_limit = put_with(b"k".to_vec(), vec![], vec![0; MAX_RECORD_BYTES]);
    assert!(encode(&at_limit).is_ok(), "the limit itself is legal");
    let over = put_with(
        b"k".to_vec(),
        vec![InlineVector::f32(1, vec![0.0])],
        vec![0; MAX_RECORD_BYTES],
    );
    assert_eq!(
        encode(&over).unwrap_err(),
        FormatError::RecordTooLarge {
            len: MAX_RECORD_BYTES + 2
        }
    );

    // The same record forged past the encoder: pk "k", one f16 vector of 1 row and 1 dim, CBOR,
    // max payload.
    let mut head = vec![1, 0, b'k', 1, 1, 0, 2, 1, 0, 0, 0, 1, 0, 0, 0];
    head.extend_from_slice(&crc32c::crc32c(&[0, 0]).to_le_bytes());
    let mut rest = vec![0, 0, 1];
    rest.extend_from_slice(&(MAX_RECORD_BYTES as u32).to_le_bytes());
    rest.resize(rest.len() + MAX_RECORD_BYTES, 0);
    let frame = forge_put(1, &head, &rest);
    assert_eq!(
        LogRecord::decode(&frame).unwrap_err(),
        FormatError::RecordTooLarge {
            len: MAX_RECORD_BYTES + 2
        }
    );
}

#[test]
fn a_failed_encode_leaves_the_output_buffer_untouched() {
    let mut out = golden("record_delete_by_id.hex");
    let before = out.clone();
    let bad = put_with(vec![0; MAX_PK_BYTES + 1], vec![], vec![]);
    assert!(bad.encode(&mut out).is_err());
    assert_eq!(out, before);
}

#[test]
fn too_many_vector_fields_are_refused() {
    let v = InlineVector::f32(1, vec![0.5]);
    let over = put_with(
        b"k".to_vec(),
        vec![v; MAX_VECTOR_FIELDS_PER_RECORD + 1],
        vec![],
    );
    assert_eq!(
        encode(&over).unwrap_err(),
        FormatError::TooManyVectors { count: 17 }
    );
    let frame = forge_frame(0x02, 1, &[1, 0, b'k', 17]);
    assert_eq!(
        LogRecord::decode(&frame).unwrap_err(),
        FormatError::TooManyVectors { count: 17 }
    );
}

#[test]
fn a_vector_with_too_many_dimensions_is_refused() {
    let at_limit = put_with(
        b"k".to_vec(),
        vec![InlineVector::f32(1, vec![0.0; MAX_VECTOR_DIMS])],
        vec![],
    );
    assert!(encode(&at_limit).is_ok());
    let over = put_with(
        b"k".to_vec(),
        vec![InlineVector::f32(1, vec![0.0; MAX_VECTOR_DIMS + 1])],
        vec![],
    );
    assert_eq!(
        encode(&over).unwrap_err(),
        FormatError::VectorTooLarge { dims: 16_385 }
    );
    // pk "k", one vector: field 1, f16, 1 row, then the dims.
    let mut body = vec![1, 0, b'k', 1, 1, 0, 2, 1, 0, 0, 0];
    body.extend_from_slice(&(MAX_VECTOR_DIMS as u32 + 1).to_le_bytes());
    assert_eq!(
        LogRecord::decode(&forge_frame(0x02, 1, &body)).unwrap_err(),
        FormatError::VectorTooLarge { dims: 16_385 }
    );
}

#[test]
fn a_vector_of_no_rows_or_too_many_is_refused() {
    let rows = |rows: u32| {
        put_with(
            b"k".to_vec(),
            vec![InlineVector::f32_rows(1, rows, 1, vec![0.0; rows as usize])],
            vec![],
        )
    };
    assert!(encode(&rows(MAX_VECTOR_ROWS as u32)).is_ok());
    for n in [0, MAX_VECTOR_ROWS as u32 + 1] {
        let error = FormatError::VectorRowsOutOfRange { rows: n as usize };
        assert_eq!(encode(&rows(n)).unwrap_err(), error);
        // pk "k", one vector: field 1, f16, `n` rows, then 1 dim; refused before its values.
        let mut body = vec![1, 0, b'k', 1, 1, 0, 2];
        body.extend_from_slice(&n.to_le_bytes());
        body.extend_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            LogRecord::decode(&forge_frame(0x02, 1, &body)).unwrap_err(),
            error
        );
    }
}

#[test]
fn an_unknown_vector_element_is_refused() {
    // 0 is never valid, 1 (f32, every Put before thoth-ng-7ze) and 3 (int8) are reserved; a
    // pre-ADR-0013 Put of 1024 dims reads as element 0.
    for element in [0, 1, 3, 0xff] {
        let body = [1, 0, b'k', 1, 1, 0, element, 1, 0, 0, 0, 1, 0, 0, 0];
        assert_eq!(
            LogRecord::decode(&forge_frame(0x02, 1, &body)).unwrap_err(),
            FormatError::UnknownVectorElement(element)
        );
    }
}

#[test]
fn a_finite_value_past_f16s_range_is_refused_not_saturated() {
    let mut out = golden("record_delete_by_id.hex");
    let before = out.clone();
    for x in [65_520.0, -1e5, f32::MAX] {
        let put = put_with(
            b"k".to_vec(),
            vec![InlineVector::f32(3, vec![0.5, x])],
            vec![],
        );
        assert_eq!(
            put.encode(&mut out).unwrap_err(),
            FormatError::VectorValueOutOfRange { field_id: 3 },
            "{x}"
        );
        assert_eq!(out, before);
        assert!(!InlineVector::f32(3, vec![0.5, x]).is_finite(), "{x}");
    }
    // f16's largest finite value, a value rounding down to it, and infinities are kept.
    let edge = InlineVector::f32(3, vec![65_504.0, 65_519.0, f32::INFINITY, -f32::INFINITY]);
    let mut row = Vec::new();
    edge.widen_row_into(0, &mut row);
    assert_eq!(row, [65_504.0, 65_504.0, f32::INFINITY, -f32::INFINITY]);
    assert!(!edge.is_finite());
    assert!(InlineVector::f32(3, vec![65_504.0, -65_519.0]).is_finite());
    assert!(encode(&put_with(b"k".to_vec(), vec![edge], vec![])).is_ok());
}

#[test]
fn an_oversize_op_id_is_refused() {
    let start = |op_id| LogRecord {
        seq: 1,
        body: RecordBody::BatchStart(BatchStart {
            op_id,
            expected_count: 0,
            payload_hash: [0; 32],
        }),
    };
    let commit = |op_id| LogRecord {
        seq: 1,
        body: RecordBody::BatchCommit(BatchCommit {
            op_id,
            actual_count: 0,
            batch_crc32c: 0,
            committed_at_ms: 0,
            entry: None,
        }),
    };
    let long = vec![b'o'; MAX_OP_ID_BYTES + 1];
    assert_eq!(
        encode(&start(long.clone())).unwrap_err(),
        FormatError::OpIdTooLarge { len: 129 }
    );
    assert_eq!(
        encode(&commit(long.clone())).unwrap_err(),
        FormatError::OpIdTooLarge { len: 129 }
    );
    let mut body = (long.len() as u16).to_le_bytes().to_vec();
    body.extend_from_slice(&long);
    assert_eq!(
        LogRecord::decode(&forge_frame(0x07, 1, &body)).unwrap_err(),
        FormatError::OpIdTooLarge { len: 129 }
    );
}

#[test]
fn a_huge_doc_key_count_is_malformed_not_an_allocation() {
    let mut body = 9u64.to_le_bytes().to_vec();
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        LogRecord::decode(&forge_frame(0x05, 1, &body)),
        Err(FormatError::Malformed(_))
    ));
}

/// Rewrites header bytes and recomputes the header CRC, to reach checks behind it.
fn patched_header(kind_fixture: &str, at: usize, bytes: &[u8]) -> Vec<u8> {
    let mut h = golden(kind_fixture);
    h[at..at + bytes.len()].copy_from_slice(bytes);
    let crc = crc32c::crc32c(&h[..60]);
    h[60..64].copy_from_slice(&crc.to_le_bytes());
    h
}

#[test]
fn a_file_header_rejects_bad_magic_bad_crc_unknown_version_and_short_input() {
    let good = golden("pack_header.hex");
    assert!(matches!(
        FileHeader::decode(
            &patched_header("pack_header.hex", 0, b"XXXX"),
            FileKind::Pack
        ),
        Err(FormatError::BadMagic {
            found: [b'X', b'X', b'X', b'X'],
            ..
        })
    ));
    assert!(
        matches!(
            FileHeader::decode(&good, FileKind::BlockDirectory),
            Err(FormatError::BadMagic { .. })
        ),
        "kind mismatch"
    );
    let mut flipped = good.clone();
    flipped[20] ^= 1;
    assert!(matches!(
        FileHeader::decode(&flipped, FileKind::Pack),
        Err(FormatError::BadCrc { .. })
    ));
    assert_eq!(
        FileHeader::decode(
            &patched_header("pack_header.hex", 4, &2u16.to_le_bytes()),
            FileKind::Pack
        )
        .unwrap_err(),
        FormatError::UnsupportedVersion(2)
    );
    assert_eq!(
        FileHeader::decode(
            &patched_header("pack_header.hex", 6, &65u16.to_le_bytes()),
            FileKind::Pack
        )
        .unwrap_err(),
        FormatError::BadHeaderLen(65)
    );
    for cut in 0..FileHeader::LEN {
        assert!(matches!(
            FileHeader::decode(&good[..cut], FileKind::Pack),
            Err(FormatError::Truncated { .. })
        ));
    }
}

#[test]
fn a_seal_footer_rejects_bad_magic_bad_crc_and_short_input() {
    let good = golden("seal_footer.hex");
    let mut magic = good.clone();
    magic[SealFooter::LEN - 1] = b'X';
    assert!(matches!(
        SealFooter::decode(&magic),
        Err(FormatError::BadMagic { .. })
    ));
    let mut flipped = good.clone();
    flipped[0] ^= 1;
    assert!(matches!(
        SealFooter::decode(&flipped),
        Err(FormatError::BadCrc { .. })
    ));
    assert!(matches!(
        SealFooter::decode(&good[1..]),
        Err(FormatError::Truncated { .. })
    ));
}

#[test]
fn an_unsealed_pack_has_no_valid_footer() {
    // An active log ends in block bytes, not "PDSE": reading a footer from it must fail.
    let mut file = golden("pack_header.hex");
    file.extend_from_slice(&golden("block.hex"));
    file.extend_from_slice(&[0u8; 40]);
    assert!(matches!(
        SealFooter::decode(&file),
        Err(FormatError::BadMagic { .. })
    ));
}

#[test]
fn a_block_rejects_corrupt_bytes_short_bodies_and_oversize_lengths() {
    let bytes = golden("block.hex");
    let header = BlockHeader::decode(&bytes).unwrap();
    let mut body = bytes[BlockHeader::LEN..].to_vec();
    body[0] ^= 1;
    assert!(matches!(
        header.verify(&body),
        Err(FormatError::BadCrc { .. })
    ));
    assert!(matches!(
        header.verify(&bytes[BlockHeader::LEN..bytes.len() - 1]),
        Err(FormatError::Truncated { .. })
    ));
    let mut flipped_header = bytes.clone();
    flipped_header[8] ^= 1; // first_put_seq is covered by the block CRC too
    let h = BlockHeader::decode(&flipped_header).unwrap();
    assert!(matches!(
        h.verify(&bytes[BlockHeader::LEN..]),
        Err(FormatError::BadCrc { .. })
    ));
    let mut huge = bytes.clone();
    huge[4..8].copy_from_slice(&u32::MAX.to_le_bytes()); // uncompressed_len
    assert!(matches!(
        BlockHeader::decode(&huge),
        Err(FormatError::BlockTooLarge { .. })
    ));
    assert!(matches!(
        BlockHeader::decode(&bytes[..23]),
        Err(FormatError::Truncated { .. })
    ));
}

#[test]
fn a_block_directory_rejects_corrupt_entries_and_impossible_counts() {
    let good = golden("block_directory.hex");
    // Every byte is under a check: the header's CRC, a frame table's, the index's, or the
    // lengths the trailer's count implies.
    for i in 0..good.len() {
        for bit in 0..8 {
            let mut flipped = good.clone();
            flipped[i] ^= 1 << bit;
            assert!(
                BlockDirectory::decode(&flipped).is_err(),
                "byte {i} bit {bit} decoded"
            );
        }
    }
    for cut in 0..good.len() {
        assert!(
            BlockDirectory::decode(&good[..cut]).is_err(),
            "cut at {cut}"
        );
    }
    let mut extra = good.clone();
    extra.push(0);
    assert!(BlockDirectory::decode(&extra).is_err());
    let mut huge = good.clone();
    let count_at = good.len() - BlockDirectory::TRAILER_LEN;
    huge[count_at..count_at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        BlockDirectory::decode(&huge),
        Err(FormatError::Truncated { .. })
    ));
    assert!(matches!(
        BlockDirectory::index_len(&huge[count_at..], huge.len() as u64),
        Err(FormatError::Truncated { .. })
    ));
    assert!(matches!(
        BlockDirectory::decode(&patched_header(
            "block_directory.hex",
            4,
            &9u16.to_le_bytes()
        )),
        Err(FormatError::UnsupportedVersion(9))
    ));
    // A reader checks one table at a time: damage in one fails that table alone.
    let dir = BlockDirectory::decode(&good).unwrap();
    let (at, n) = dir.frames_at(0);
    let mut torn = good.clone();
    torn[at as usize + 5] ^= 1;
    let table = |bytes: &[u8], i: usize| {
        let (at, n) = dir.frames_at(i);
        FrameSlot::decode_table(
            &bytes[at as usize..at as usize + n],
            dir.entries[i].frames_crc,
        )
    };
    assert!(matches!(table(&torn, 0), Err(FormatError::BadCrc { .. })));
    assert!(table(&torn, 1).is_ok());
    let partial = &good[at as usize..at as usize + n - 1];
    assert!(matches!(
        FrameSlot::decode_table(partial, dir.entries[0].frames_crc),
        Err(FormatError::Malformed(_))
    ));
}

#[test]
fn a_doc_key_rejects_short_and_long_input() {
    let bytes = golden("doc_key.hex");
    assert!(matches!(
        DocKey::decode(&bytes[..11]),
        Err(FormatError::Truncated { .. })
    ));
    let mut long = bytes.clone();
    long.push(0);
    assert_eq!(
        DocKey::decode(&long).unwrap_err(),
        FormatError::TrailingBytes(1)
    );
}

#[test]
fn a_payload_must_be_one_map_keyed_by_u16_field_ids() {
    assert!(
        matches!(decode_payload(&[0x01]), Err(FormatError::InvalidPayload(_))),
        "integer, not a map"
    );
    assert!(
        matches!(
            decode_payload(&[0xa1, 0x61, 0x61, 0x01]),
            Err(FormatError::InvalidPayload(_))
        ),
        "text key"
    );
    assert!(
        matches!(
            decode_payload(&[0xa1, 0x1a, 0, 1, 0, 0, 0x01]),
            Err(FormatError::InvalidPayload(_))
        ),
        "key 65536"
    );
    assert!(
        matches!(
            decode_payload(&[0xa1, 0x20, 0x01]),
            Err(FormatError::InvalidPayload(_))
        ),
        "negative key"
    );
    assert!(
        matches!(
            decode_payload(&[0xa2, 0x01]),
            Err(FormatError::InvalidPayload(_))
        ),
        "truncated"
    );
    assert_eq!(
        decode_payload(&[0xa0, 0x00]).unwrap_err(),
        FormatError::TrailingBytes(1)
    );
}

#[test]
fn a_seal_footer_with_a_wrong_length_field_is_rejected() {
    let mut footer = golden("seal_footer.hex");
    footer[44..48].copy_from_slice(&0x0001_0038u32.to_le_bytes());
    let crc = crc32c::crc32c(&footer[..48]);
    footer[48..52].copy_from_slice(&crc.to_le_bytes());
    assert_eq!(
        SealFooter::decode(&footer).unwrap_err(),
        FormatError::BadHeaderLen(0x0001_0038)
    );
}

#[test]
fn a_file_header_rejects_reserved_bits() {
    let reserved_flag = patched_header("pack_header.hex", 52, &0x100u32.to_le_bytes());
    assert!(matches!(
        FileHeader::decode(&reserved_flag, FileKind::Pack),
        Err(FormatError::Malformed(_))
    ));
    let reserved_word = patched_header("pack_header.hex", 56, &1u32.to_le_bytes());
    assert!(matches!(
        FileHeader::decode(&reserved_word, FileKind::Pack),
        Err(FormatError::Malformed(_))
    ));
    let codec = patched_header("pack_header.hex", 52, &0xffu32.to_le_bytes());
    assert_eq!(
        FileHeader::decode(&codec, FileKind::Pack)
            .unwrap()
            .block_codec,
        0xff,
        "codec byte is the writer's"
    );
}

/// A footer with valid CRC and chosen seq fields.
fn forged_footer(min_put_seq: u64, max_put_seq: u64, last_seq: u64) -> Vec<u8> {
    let mut f = golden("seal_footer.hex");
    f[8..16].copy_from_slice(&last_seq.to_le_bytes());
    f[16..24].copy_from_slice(&min_put_seq.to_le_bytes());
    f[24..32].copy_from_slice(&max_put_seq.to_le_bytes());
    let crc = crc32c::crc32c(&f[..48]);
    f[48..52].copy_from_slice(&crc.to_le_bytes());
    f
}

#[test]
fn a_seal_footer_rejects_inconsistent_seq_ranges() {
    assert!(SealFooter::decode(&forged_footer(5, 9, 9)).is_ok());
    for (min, max, last) in [(9, 5, 9), (5, 10, 9), (0, 5, 9), (5, 0, 9)] {
        assert!(
            matches!(
                SealFooter::decode(&forged_footer(min, max, last)),
                Err(FormatError::Malformed(_))
            ),
            "min {min} max {max} last {last}"
        );
    }
}

#[test]
fn a_block_header_refuses_lengths_over_the_limit_and_expansion() {
    assert!(matches!(
        BlockHeader::new(1, 0, MAX_BLOCK_BYTES as u32 + 1, b"x"),
        Err(FormatError::BlockTooLarge { .. })
    ));
    assert!(
        matches!(
            BlockHeader::new(1, 0, 3, b"abcd"),
            Err(FormatError::Malformed(_))
        ),
        "compressed > raw"
    );
    let mut expanded = golden("block.hex");
    expanded[4..8].copy_from_slice(&3u32.to_le_bytes()); // uncompressed_len 3 < compressed_len 4
    assert!(matches!(
        BlockHeader::decode(&expanded),
        Err(FormatError::Malformed(_))
    ));
}

/// The golden directory's header with `(first_put_seq, offset, frames_end)` entries, no
/// frame tables, and the index CRC fixed up.
fn forged_directory(entries: &[(u64, u64, u32)]) -> Vec<u8> {
    let mut d = golden("block_directory.hex")[..64].to_vec();
    let index_start = d.len();
    for (seq, off, frames_end) in entries {
        d.extend_from_slice(&seq.to_le_bytes());
        d.extend_from_slice(&off.to_le_bytes());
        d.extend_from_slice(&frames_end.to_le_bytes());
        d.extend_from_slice(&0u32.to_le_bytes());
    }
    d.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    let crc = crc32c::crc32c(&d[index_start..]);
    d.extend_from_slice(&crc.to_le_bytes());
    d
}

#[test]
fn a_block_directory_must_be_strictly_increasing_and_never_name_seq_zero() {
    assert!(BlockDirectory::decode(&forged_directory(&[(1, 64, 0), (5, 128, 0)])).is_ok());
    for entries in [
        &[(5u64, 64u64, 0u32), (5, 128, 0)][..],
        &[(5, 64, 0), (4, 128, 0)],
        &[(0, 64, 0)],
        &[(1, 64, 2), (5, 128, 1)],
        // A frame table the file has no bytes for.
        &[(1, 64, 1)],
    ] {
        assert!(
            matches!(
                BlockDirectory::decode(&forged_directory(entries)),
                Err(FormatError::Malformed(_))
            ),
            "{entries:?}"
        );
    }
}

#[test]
fn a_block_over_the_target_max_must_be_stored_raw() {
    let len = BLOCK_TARGET_MAX_BYTES as u32 + 1;
    let raw = vec![0u8; len as usize];
    assert!(BlockHeader::new(1, 0, len, &raw).is_ok());
    assert!(matches!(
        BlockHeader::new(1, 0, len, &raw[..100]),
        Err(FormatError::Malformed(_))
    ));
    let mut forged = golden("block.hex")[..BlockHeader::LEN].to_vec();
    forged[0..4].copy_from_slice(&100u32.to_le_bytes());
    forged[4..8].copy_from_slice(&len.to_le_bytes());
    assert!(matches!(
        BlockHeader::decode(&forged),
        Err(FormatError::Malformed(_))
    ));
    // At the target max a compressed block is still fine.
    forged[4..8].copy_from_slice(&(len - 1).to_le_bytes());
    assert!(BlockHeader::decode(&forged).is_ok());
}

#[test]
fn a_block_header_built_from_a_frame_head_matches_one_built_from_its_bytes() {
    let mut frame = Vec::new();
    put_with(b"pk".to_vec(), vec![], vec![0xa0; 300_000])
        .encode(&mut frame)
        .unwrap();
    let whole = BlockHeader::new(1, 0, frame.len() as u32, &frame).unwrap();
    assert_eq!(BlockHeader::for_frame(1, &frame[..12]).unwrap(), whole);
    assert_eq!(whole.check_frame_head(&frame[..FRAME_HEAD_BYTES]), Ok(()));
    let mut bad_len = frame[..12].to_vec();
    bad_len[0] ^= 1;
    assert!(matches!(
        BlockHeader::for_frame(1, &bad_len),
        Err(FormatError::BadCrc { .. })
    ));
    assert!(matches!(
        BlockHeader::for_frame(1, &frame[..11]),
        Err(FormatError::Truncated { .. })
    ));
    // A stored body CRC that is not the block's, or a block CRC that is not the frame's, fails.
    let mut bad_crc = frame[..12].to_vec();
    bad_crc[8] ^= 1;
    assert!(matches!(
        whole.check_frame_head(&bad_crc),
        Err(FormatError::BadCrc { .. })
    ));
    let other = BlockHeader {
        crc32c: whole.crc32c ^ 1,
        ..whole
    };
    assert!(matches!(
        other.check_frame_head(&frame[..12]),
        Err(FormatError::BadCrc { .. })
    ));
}

#[test]
fn a_frame_that_does_not_fill_its_oversized_block_is_refused() {
    // Two frames in one block over the target max: valid CRCs, but the first frame does not
    // fill the block, so a reader streaming it refuses rather than skip the second frame.
    let (mut first, mut second) = (Vec::new(), Vec::new());
    put_with(b"a".to_vec(), vec![], vec![1; 200_000])
        .encode(&mut first)
        .unwrap();
    put_with(b"b".to_vec(), vec![], vec![2; 200_000])
        .encode(&mut second)
        .unwrap();
    let both = [first.clone(), second].concat();
    let block = BlockHeader::new(1, 0, both.len() as u32, &both).unwrap();
    assert!(block.is_oversized());
    assert!(matches!(
        block.check_frame_head(&first[..FRAME_HEAD_BYTES]),
        Err(FormatError::Malformed(_))
    ));
    // A block at or under the target max is never oversized, whatever it holds.
    let small = BlockHeader::new(1, 0, first.len() as u32, &first).unwrap();
    assert!(!small.is_oversized());
}

#[test]
fn a_reader_of_one_field_checks_the_head_and_that_field_alone() {
    // `record_put_rows.hex`: field 5 (2 rows) then field 2 (1 row) in record order; the values
    // are field 2's at 63..67, field 5's at 67..75, the payload from 75 (thoth-ng-nre.11).
    let bytes = golden("record_put_rows.hex");
    let read = |b: &[u8], field: u16| {
        let head = PutHead::decode(b)?;
        let v = head.vectors_of(b, field)?;
        let v: Vec<_> = v.iter().map(|v| v.to_inline()).collect();
        Ok::<_, FormatError>((head.end_of(field), v))
    };
    let (end2, two) = read(&bytes, 2).unwrap();
    let (end5, five) = read(&bytes, 5).unwrap();
    assert_eq!((end2, end5), (67, 75));
    assert_eq!(two, vec![InlineVector::f32(2, vec![0.5, 1.5])]);
    assert_eq!(five[0].rows(), 2);
    // The single vector reads from the first 67 bytes; field 5's rows need 75.
    assert_eq!(read(&bytes[..67], 2).unwrap().1, two);
    assert!(matches!(
        read(&bytes[..74], 5),
        Err(FormatError::Truncated { .. })
    ));
    for i in 0..bytes.len() {
        let mut corrupt = bytes.clone();
        corrupt[i] ^= 0x10;
        let (two, five) = (read(&corrupt, 2), read(&corrupt, 5));
        let bad = |r: &Result<_, FormatError>| matches!(r, Err(FormatError::BadCrc { .. }));
        match i {
            // The frame length, its CRC and the head: both readers refuse.
            0..8 | 12..63 => assert!(two.is_err() && five.is_err(), "byte {i}"),
            // The body CRC, which a reader of part of the frame cannot check, and the
            // payload: neither reader uses them.
            8..12 | 75.. => assert!(two.is_ok() && five.is_ok(), "byte {i}"),
            // A field's values: only its reader refuses them.
            63..67 => assert!(bad(&two) && five.is_ok(), "byte {i}"),
            _ => assert!(two.is_ok() && bad(&five), "byte {i}"),
        }
        // A whole read refuses every one: the frame CRC covers them all.
        assert!(LogRecord::decode(&corrupt).is_err(), "byte {i}");
    }
}

#[test]
fn a_put_head_whose_values_overrun_the_frame_is_refused() {
    // pk "k", one entry of 1 row x 4 dims (8 value bytes), 2 bytes before the frame ends.
    let head = [1, 0, b'k', 1, 1, 0, 2, 1, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0];
    let frame = forge_put(1, &head, &[0, 0]);
    assert!(matches!(
        PutHead::decode(&frame),
        Err(FormatError::Malformed(_))
    ));
    let delete = golden("record_delete_by_id.hex");
    assert!(matches!(
        PutHead::decode(&delete),
        Err(FormatError::Malformed(_))
    ));
}

/// A `BatchCommit`'s entry id is a trailing pair of `u64`: whole, or absent. Half of one is
/// refused, not read as an entry.
#[test]
fn a_batch_commit_with_part_of_an_entry_id_is_refused() {
    let mut body = 2u16.to_le_bytes().to_vec();
    body.extend_from_slice(b"op");
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(&7u64.to_le_bytes());
    let decoded = |body: &[u8]| LogRecord::decode(&forge_frame(0x07, 3, body)).map(|(r, _)| r);
    let entry = |r: LogRecord| match r.body {
        RecordBody::BatchCommit(c) => c.entry,
        other => panic!("{other:?}"),
    };
    assert_eq!(decoded(&body).map(entry), Ok(None));
    body.extend_from_slice(&4u64.to_le_bytes());
    let half = decoded(&body);
    assert!(matches!(half, Err(FormatError::Malformed(_))), "{half:?}");
    body.extend_from_slice(&9u64.to_le_bytes());
    let whole = Some(EntryId {
        primary_term: 4,
        index: 9,
    });
    assert_eq!(decoded(&body).map(entry), Ok(whole));
}

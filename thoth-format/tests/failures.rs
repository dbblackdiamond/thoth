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

/// Builds a frame with a correct CRC around arbitrary `tag | seq | body` bytes, so tests reach
/// the content checks that sit behind the CRC.
fn forge_frame(tag: u8, seq: u64, body: &[u8]) -> Vec<u8> {
    let mut inner = vec![tag];
    inner.extend_from_slice(&seq.to_le_bytes());
    inner.extend_from_slice(body);
    let len = (inner.len() as u32).to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len), &inner);
    [&len[..], &crc.to_le_bytes(), &inner].concat()
}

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
                assert!(
                    LogRecord::decode(&corrupt).is_err(),
                    "{fixture} byte {i} bit {bit} decoded"
                );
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
fn a_corrupt_length_beyond_the_frame_limit_is_rejected_before_reading() {
    let mut bytes = golden("record_put.hex");
    bytes[..4].copy_from_slice(&u32::MAX.to_le_bytes());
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
    let frame = forge_frame(0x02, 1, &[1, 0, b'a', 0, 0x09, 0, 0, 0, 0]);
    assert_eq!(
        LogRecord::decode(&frame).unwrap_err(),
        FormatError::UnknownPayloadEncoding(0x09)
    );
}

#[test]
fn trailing_bytes_inside_a_frame_are_rejected() {
    let frame = forge_frame(0x03, 1, &[1, 0, b'a', 0xee]);
    assert_eq!(
        LogRecord::decode(&frame).unwrap_err(),
        FormatError::TrailingBytes(1)
    );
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
        vec![InlineVector {
            field_id: 1,
            values: vec![0.0],
        }],
        vec![0; MAX_RECORD_BYTES],
    );
    assert_eq!(
        encode(&over).unwrap_err(),
        FormatError::RecordTooLarge {
            len: MAX_RECORD_BYTES + 4
        }
    );

    // The same record forged past the encoder: pk "k", one 1-dim vector, CBOR, max payload.
    let mut body = vec![1, 0, b'k', 1, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1];
    body.extend_from_slice(&(MAX_RECORD_BYTES as u32).to_le_bytes());
    body.resize(body.len() + MAX_RECORD_BYTES, 0);
    let frame = forge_frame(0x02, 1, &body);
    assert_eq!(
        LogRecord::decode(&frame).unwrap_err(),
        FormatError::RecordTooLarge {
            len: MAX_RECORD_BYTES + 4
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
    let v = InlineVector {
        field_id: 1,
        values: vec![0.5],
    };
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
        vec![InlineVector {
            field_id: 1,
            values: vec![0.0; MAX_VECTOR_DIMS],
        }],
        vec![],
    );
    assert!(encode(&at_limit).is_ok());
    let over = put_with(
        b"k".to_vec(),
        vec![InlineVector {
            field_id: 1,
            values: vec![0.0; MAX_VECTOR_DIMS + 1],
        }],
        vec![],
    );
    assert_eq!(
        encode(&over).unwrap_err(),
        FormatError::VectorTooLarge { dims: 16_385 }
    );
    let mut body = vec![1, 0, b'k', 1, 1, 0];
    body.extend_from_slice(&(MAX_VECTOR_DIMS as u32 + 1).to_le_bytes());
    assert_eq!(
        LogRecord::decode(&forge_frame(0x02, 1, &body)).unwrap_err(),
        FormatError::VectorTooLarge { dims: 16_385 }
    );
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
fn a_huge_doc_key_count_is_truncated_not_an_allocation() {
    let mut body = 9u64.to_le_bytes().to_vec();
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        LogRecord::decode(&forge_frame(0x05, 1, &body)),
        Err(FormatError::Truncated { .. })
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
    magic[47] = b'X';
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
    huge[..4].copy_from_slice(&u32::MAX.to_le_bytes());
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
    let mut flipped = good.clone();
    flipped[70] ^= 1;
    assert!(matches!(
        BlockDirectory::decode(&flipped),
        Err(FormatError::BadCrc { .. })
    ));
    let mut huge = good.clone();
    huge[64..68].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        BlockDirectory::decode(&huge),
        Err(FormatError::Truncated { .. })
    ));
    assert!(matches!(
        BlockDirectory::decode(&good[..good.len() - 1]),
        Err(FormatError::Truncated { .. })
    ));
    let mut extra = good.clone();
    extra.push(0);
    assert_eq!(
        BlockDirectory::decode(&extra).unwrap_err(),
        FormatError::TrailingBytes(1)
    );
    assert!(matches!(
        BlockDirectory::decode(&patched_header(
            "block_directory.hex",
            4,
            &9u16.to_le_bytes()
        )),
        Err(FormatError::UnsupportedVersion(9))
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
    footer[36..40].copy_from_slice(&0x0001_0030u32.to_le_bytes());
    let crc = crc32c::crc32c(&footer[..40]);
    footer[40..44].copy_from_slice(&crc.to_le_bytes());
    assert_eq!(
        SealFooter::decode(&footer).unwrap_err(),
        FormatError::BadHeaderLen(0x0001_0030)
    );
}

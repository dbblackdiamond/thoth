//! Byte-exact golden fixtures: decoding a fixture yields the expected value, and encoding
//! that value reproduces the fixture byte for byte.
mod common;
use common::golden;
use thoth_format::*;

#[test]
fn doc_key_round_trips_golden_bytes() {
    let bytes = golden("doc_key.hex");
    let key = DocKey {
        origin_shard_id: 7,
        put_seq: 0x0102_0304_0506_0708,
    };
    assert_eq!(DocKey::decode(&bytes).unwrap(), key);
    assert_eq!(key.encode().to_vec(), bytes);
    assert_eq!(DocKey::ENCODED_LEN, 12);
}

#[test]
fn crc32c_is_the_castagnoli_polynomial() {
    // Known-answer check from RFC 3720 appendix B.4: guards the dependency, not our code.
    assert_eq!(crc32c::crc32c(b"123456789"), 0xE306_9283);
}

fn sample_header() -> FileHeader {
    FileHeader {
        tenant_id: 0x11,
        collection_id: 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff,
        origin_shard_id: 3,
        pack_id: 42,
        first_seq: 1000,
        block_codec: 0,
    }
}

#[test]
fn pack_header_round_trips_golden_bytes() {
    let bytes = golden("pack_header.hex");
    assert_eq!(bytes.len(), FileHeader::LEN);
    assert_eq!(
        FileHeader::decode(&bytes, FileKind::Pack).unwrap(),
        sample_header()
    );
    assert_eq!(sample_header().encode(FileKind::Pack).to_vec(), bytes);
}

#[test]
fn block_round_trips_golden_bytes() {
    let bytes = golden("block.hex");
    let header = BlockHeader::new(1001, 5, 4, b"abcd").unwrap();
    let decoded = BlockHeader::decode(&bytes).unwrap();
    assert_eq!(decoded, header);
    assert_eq!(decoded.compressed_len, 4);
    decoded.verify(&bytes[BlockHeader::LEN..]).unwrap();
    let mut encoded = header.encode().to_vec();
    encoded.extend_from_slice(b"abcd");
    assert_eq!(encoded, bytes);
}

fn sample_footer() -> SealFooter {
    SealFooter {
        record_count: 10,
        last_seq: 1009,
        min_put_seq: 1001,
        max_put_seq: 1008,
        max_committed_at_ms: 1_793_059_200_123,
        block_count: 2,
    }
}

#[test]
fn seal_footer_round_trips_golden_bytes() {
    let bytes = golden("seal_footer.hex");
    assert_eq!(bytes.len(), SealFooter::LEN);
    assert_eq!(SealFooter::decode(&bytes).unwrap(), sample_footer());
    assert_eq!(sample_footer().encode().to_vec(), bytes);
}

#[test]
fn seal_footer_is_read_from_the_tail_of_a_pack() {
    let mut file = sample_header().encode(FileKind::Pack).to_vec();
    file.extend_from_slice(&golden("block.hex"));
    file.extend_from_slice(&golden("seal_footer.hex"));
    assert_eq!(SealFooter::decode(&file).unwrap(), sample_footer());
}

#[test]
fn a_pack_without_puts_uses_the_zero_seq_sentinel() {
    let bytes = golden("seal_footer_no_puts.hex");
    let footer = SealFooter {
        record_count: 3,
        last_seq: 1011,
        min_put_seq: NO_PUT_SEQ,
        max_put_seq: NO_PUT_SEQ,
        max_committed_at_ms: 1_793_059_200_456,
        block_count: 1,
    };
    assert_eq!(SealFooter::decode(&bytes).unwrap(), footer);
    assert_eq!(footer.encode().to_vec(), bytes);
    assert!(!footer.has_puts());
    assert!(sample_footer().has_puts());
}

/// Two blocks' frame tables: Puts 1001 and 1003 in the first, 1005 in the second.
fn sample_frames() -> Vec<FrameSlot> {
    let slot = |seq_delta, offset, len| FrameSlot {
        seq_delta,
        offset,
        len,
    };
    vec![slot(0, 0, 300), slot(2, 340, 200), slot(0, 0, 4096)]
}

fn sample_directory() -> BlockDirectory {
    let frames = sample_frames();
    let crc = |slots: &[FrameSlot]| crc32c::crc32c(&FrameSlot::encode_table(slots));
    BlockDirectory {
        header: sample_header(),
        entries: vec![
            DirEntry {
                first_put_seq: 1001,
                offset: 64,
                frames_end: 2,
                frames_crc: crc(&frames[..2]),
            },
            DirEntry {
                first_put_seq: 1005,
                offset: 65536,
                frames_end: 3,
                frames_crc: crc(&frames[2..]),
            },
        ],
    }
}

#[test]
fn block_directory_round_trips_golden_bytes() {
    let bytes = golden("block_directory.hex");
    let dir = sample_directory();
    assert_eq!(BlockDirectory::decode(&bytes).unwrap(), dir);
    assert_eq!(dir.encode(&sample_frames()), bytes);
    // A reader takes the header and the index alone, then one block's table.
    let n = BlockDirectory::index_len(&bytes[bytes.len() - 8..], bytes.len() as u64).unwrap();
    let index = &bytes[bytes.len() - n..];
    let read = BlockDirectory::decode_index(&bytes[..FileHeader::LEN], index, bytes.len() as u64);
    assert_eq!(read.unwrap(), dir);
    for (i, want) in [(0, &sample_frames()[..2]), (1, &sample_frames()[2..])] {
        let (at, len) = dir.frames_at(i);
        let table = &bytes[at as usize..at as usize + len];
        let crc = dir.entries[i].frames_crc;
        assert_eq!(FrameSlot::decode_table(table, crc).unwrap(), want);
    }
}

#[test]
fn block_directory_locates_the_block_whose_range_holds_a_put_seq() {
    let dir = sample_directory();
    assert_eq!(dir.locate(1000), None, "before the first block");
    assert_eq!(dir.locate(1001).unwrap().offset, 64);
    assert_eq!(dir.locate(1004).unwrap().offset, 64);
    assert_eq!(dir.locate(1005).unwrap().offset, 65536);
    assert_eq!(
        dir.locate(u64::MAX).unwrap().offset,
        65536,
        "range end is the Pack's, not the dir's"
    );
}

fn sample_records() -> Vec<(&'static str, LogRecord)> {
    vec![
        (
            "record_batch_start.hex",
            LogRecord {
                seq: 1000,
                body: RecordBody::BatchStart(BatchStart {
                    op_id: b"op-1".to_vec(),
                    expected_count: 2,
                    payload_hash: std::array::from_fn(|i| i as u8),
                }),
            },
        ),
        (
            "record_put.hex",
            LogRecord {
                seq: 1001,
                body: RecordBody::Put(Put {
                    pk: b"doc-1".to_vec(),
                    vectors: vec![InlineVector::f32(2, vec![1.0, -0.5])],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: vec![0xa2, 0x01, 0x62, 0x68, 0x69, 0x02, 0x07],
                }),
            },
        ),
        (
            "record_put_rows.hex",
            LogRecord {
                seq: 1001,
                body: RecordBody::Put(Put {
                    pk: b"doc-1".to_vec(),
                    vectors: vec![
                        InlineVector::f32_rows(5, 2, 2, vec![1.0, -0.5, 0.25, 2.0]),
                        InlineVector::f32(2, vec![0.5, 1.5]),
                    ],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: vec![0xa2, 0x01, 0x62, 0x68, 0x69, 0x02, 0x07],
                }),
            },
        ),
        (
            "record_delete_by_id.hex",
            LogRecord {
                seq: 1002,
                body: RecordBody::DeleteById {
                    pk: b"doc-0".to_vec(),
                },
            },
        ),
        (
            "record_delete_by_filter.hex",
            LogRecord {
                seq: 1003,
                body: RecordBody::DeleteByFilter(DeleteByFilter {
                    job_id: 9,
                    snapshot_cut: 1002,
                    schema: vec![0xa1, 0x01, 0x01],
                    predicate: vec![0x83, 0x62, 0x65, 0x71, 0x01, 0x07],
                }),
            },
        ),
        (
            "record_delete_doc_keys.hex",
            LogRecord {
                seq: 1004,
                body: RecordBody::DeleteDocKeys(DeleteDocKeys {
                    job_id: 9,
                    chunk_id: 0,
                    doc_keys: vec![
                        DocKey {
                            origin_shard_id: 3,
                            put_seq: 1001,
                        },
                        DocKey {
                            origin_shard_id: 3,
                            put_seq: 1005,
                        },
                    ],
                    pks: vec![b"doc-0".to_vec(), Vec::new()],
                    // Written before the trailing count: an old log's chunk still reads.
                    live_count: None,
                }),
            },
        ),
        (
            "record_delete_job_done.hex",
            LogRecord {
                seq: 1005,
                body: RecordBody::DeleteJobDone(DeleteJobDone {
                    job_id: 9,
                    resolved_count: 2,
                    outcome_digest: [0xaa; 32],
                }),
            },
        ),
        (
            "record_batch_commit.hex",
            LogRecord {
                seq: 1006,
                body: RecordBody::BatchCommit(BatchCommit {
                    op_id: b"op-1".to_vec(),
                    actual_count: 2,
                    batch_crc32c: 0xdead_beef,
                    committed_at_ms: 1_793_059_200_123,
                    entry: None,
                }),
            },
        ),
        (
            "record_batch_commit_entry.hex",
            LogRecord {
                seq: 1006,
                body: RecordBody::BatchCommit(BatchCommit {
                    op_id: b"op-1".to_vec(),
                    actual_count: 2,
                    batch_crc32c: 0xdead_beef,
                    committed_at_ms: 1_793_059_200_123,
                    entry: Some(EntryId {
                        primary_term: 4,
                        index: 102,
                    }),
                }),
            },
        ),
        (
            "record_primary_term_marker.hex",
            LogRecord {
                seq: 1007,
                body: RecordBody::PrimaryTermMarker { primary_term: 2 },
            },
        ),
    ]
}

#[test]
fn every_record_type_round_trips_golden_bytes() {
    for (fixture, record) in sample_records() {
        let bytes = golden(fixture);
        let (decoded, consumed) =
            LogRecord::decode(&bytes).unwrap_or_else(|e| panic!("{fixture}: {e}"));
        assert_eq!(decoded, record, "{fixture}");
        assert_eq!(consumed, bytes.len(), "{fixture}");
        // An oversized block's frame, decoded taking its buffer over (thoth-ng-ds2.69).
        assert_eq!(
            LogRecord::decode_owned(bytes.clone()).unwrap(),
            record,
            "{fixture}"
        );
        let trailing = [&bytes[..], &[0]].concat();
        assert!(LogRecord::decode_owned(trailing).is_err(), "{fixture}");
        let mut encoded = Vec::new();
        record.encode(&mut encoded).unwrap();
        assert_eq!(encoded, bytes, "{fixture}");
    }
}

#[test]
fn an_inline_vector_is_read_by_row_and_counts_every_rows_bytes() {
    let single = InlineVector::f32(2, vec![1.0, -0.5]);
    assert_eq!((single.rows(), single.dims()), (1, 2));
    let mut row = vec![9.0; 7];
    single.widen_row_into(0, &mut row);
    assert_eq!(row, [1.0, -0.5]);
    let multi = InlineVector::f32_rows(2, 2, 2, vec![1.0, -0.5, 0.25, 2.0]);
    assert_eq!((multi.rows(), multi.dims()), (2, 2));
    multi.widen_row_into(1, &mut row);
    assert_eq!(row, [0.25, 2.0]);
    let put = Put {
        pk: b"doc-1".to_vec(),
        vectors: vec![single, multi],
        payload_encoding: PayloadEncoding::Cbor,
        payload: vec![0; 7],
    };
    assert_eq!(put.record_bytes(), 7 + 2 * 2 + 2 * 4);
}

#[test]
fn a_stream_of_frames_decodes_one_after_another() {
    let records = sample_records();
    let stream: Vec<u8> = records.iter().flat_map(|(f, _)| golden(f)).collect();
    let mut rest = &stream[..];
    for (fixture, expected) in &records {
        let (record, consumed) = LogRecord::decode(rest).unwrap();
        assert_eq!(&record, expected, "{fixture}");
        rest = &rest[consumed..];
    }
    assert!(rest.is_empty());
}

/// A Replication checkpoint with every optional part, and a new Shard's with none.
#[test]
fn replication_checkpoints_round_trip_golden_bytes() {
    let full = ReplicationCheckpoint {
        shard_incarnation: 3,
        entry: Some(EntryId {
            primary_term: 4,
            index: 102,
        }),
        seq: 1037,
        logical_time_ms: 1_700_000_000_000,
        op_ids_expired_through_ms: Some(1_699_996_400_000),
        policy_version: 2,
        membership: Some(MembershipRecord {
            entry: EntryId {
                primary_term: 4,
                index: 101,
            },
            encoded: b"three Data Replicas".to_vec(),
        }),
    };
    let first = ReplicationCheckpoint {
        policy_version: 2,
        ..Default::default()
    };
    for (fixture, checkpoint) in [
        ("replication_checkpoint.hex", full),
        ("replication_checkpoint_first.hex", first),
    ] {
        let bytes = golden(fixture);
        assert_eq!(
            ReplicationCheckpoint::decode(&bytes).as_ref(),
            Ok(&checkpoint),
            "{fixture}"
        );
        assert_eq!(checkpoint.encode(), bytes, "{fixture}");
    }
}

#[test]
fn put_payload_fixture_is_the_cbor_the_payload_codec_writes() {
    let fields = vec![
        (1u16, ciborium::Value::Text("hi".into())),
        (2u16, ciborium::Value::Integer(7.into())),
    ];
    let encoded = encode_payload(&fields);
    assert_eq!(encoded, [0xa2, 0x01, 0x62, 0x68, 0x69, 0x02, 0x07]);
    assert_eq!(decode_payload(&encoded).unwrap(), fields);
}

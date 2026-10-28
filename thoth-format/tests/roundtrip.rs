//! Property: any record within the limits decodes to itself, and a stream of them decodes in order.
mod common;
use common::forge_frame;
use proptest::prelude::*;
use thoth_format::*;

fn bytes(max: usize) -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..max)
}

fn doc_key() -> impl Strategy<Value = DocKey> {
    (any::<u32>(), any::<u64>()).prop_map(|(origin_shard_id, put_seq)| DocKey {
        origin_shard_id,
        put_seq,
    })
}

fn body() -> impl Strategy<Value = RecordBody> {
    let vector = (any::<u16>(), prop::collection::vec(-1e6f32..1e6, 0..64))
        .prop_map(|(field_id, values)| InlineVector { field_id, values });
    prop_oneof![
        (bytes(128), 0..=10_000u32, any::<[u8; 32]>()).prop_map(
            |(op_id, expected_count, payload_hash)| {
                RecordBody::BatchStart(BatchStart {
                    op_id,
                    expected_count,
                    payload_hash,
                })
            }
        ),
        (
            bytes(512),
            prop::collection::vec(vector, 0..16),
            bytes(2048)
        )
            .prop_map(|(pk, vectors, payload)| {
                RecordBody::Put(Put {
                    pk,
                    vectors,
                    payload_encoding: PayloadEncoding::Cbor,
                    payload,
                })
            }),
        bytes(512).prop_map(|pk| RecordBody::DeleteById { pk }),
        (any::<u64>(), any::<u64>(), bytes(256), bytes(256)).prop_map(
            |(job_id, snapshot_cut, schema, predicate)| {
                RecordBody::DeleteByFilter(DeleteByFilter {
                    job_id,
                    snapshot_cut,
                    schema,
                    predicate,
                })
            }
        ),
        (
            any::<u64>(),
            any::<u32>(),
            prop::collection::vec(doc_key(), 0..64)
        )
            .prop_map(|(job_id, chunk_id, doc_keys)| {
                RecordBody::DeleteDocKeys(DeleteDocKeys {
                    job_id,
                    chunk_id,
                    doc_keys,
                })
            }),
        (any::<u64>(), any::<u64>(), any::<[u8; 32]>()).prop_map(
            |(job_id, resolved_count, outcome_digest)| {
                RecordBody::DeleteJobDone(DeleteJobDone {
                    job_id,
                    resolved_count,
                    outcome_digest,
                })
            }
        ),
        (bytes(128), 0..=10_000u32, any::<u32>(), any::<u64>()).prop_map(
            |(op_id, actual_count, batch_crc32c, committed_at_ms)| {
                RecordBody::BatchCommit(BatchCommit {
                    op_id,
                    actual_count,
                    batch_crc32c,
                    committed_at_ms,
                })
            }
        ),
    ]
}

fn record() -> impl Strategy<Value = LogRecord> {
    (any::<u64>(), body()).prop_map(|(seq, body)| LogRecord { seq, body })
}

proptest! {
    #[test]
    fn a_stream_of_records_decodes_to_itself(records in prop::collection::vec(record(), 1..16)) {
        let mut stream = Vec::new();
        for r in &records {
            r.encode(&mut stream).unwrap();
        }
        let mut rest = &stream[..];
        for expected in &records {
            let (decoded, consumed) = LogRecord::decode(rest).unwrap();
            prop_assert_eq!(&decoded, expected);
            rest = &rest[consumed..];
        }
        prop_assert!(rest.is_empty());
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(garbage in bytes(4096)) {
        let _ = LogRecord::decode(&garbage);
        let _ = FileHeader::decode(&garbage, FileKind::Pack);
        let _ = SealFooter::decode(&garbage);
        let _ = BlockDirectory::decode(&garbage);
        let _ = BlockHeader::decode(&garbage);
        let _ = decode_payload(&garbage);
        let _ = RowsetMap::decode(&garbage);
        let _ = FieldProjection::decode(&garbage);
        let _ = VectorProjection::decode(&garbage);
        let _ = FieldDictionary::decode(&garbage);
    }

    #[test]
    fn forged_frames_reach_the_decoders_and_never_panic(tag in 0u8..=8, seq in any::<u64>(), body in bytes(256)) {
        // Past the CRCs, every failure is about content: never a CRC or a torn-tail verdict.
        match LogRecord::decode(&forge_frame(tag, seq, &body)) {
            Ok((record, _)) => prop_assert_eq!(record.seq, seq),
            Err(FormatError::BadCrc { .. } | FormatError::Truncated { .. }) => prop_assert!(false, "CRC-valid frame misread"),
            Err(_) => {}
        }
    }

    #[test]
    fn restamping_a_frame_gives_the_frame_encoded_at_the_new_seq(record in record(), seq in 1..u64::MAX) {
        let mut frame = Vec::new();
        record.encode(&mut frame).unwrap();
        let body_crc = restamp_frame_seq(&mut frame, seq);
        let mut expected = Vec::new();
        LogRecord { seq, body: record.body.clone() }.encode(&mut expected).unwrap();
        prop_assert_eq!(&frame, &expected);
        prop_assert_eq!(body_crc, frame_body_crc(&expected));
    }
}

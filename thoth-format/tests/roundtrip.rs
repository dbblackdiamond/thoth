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

fn put() -> impl Strategy<Value = Put> {
    // Few field ids, so a Put may hold two vectors of one field.
    let vector = (0..8u16, 1..=4u32, 0..32u32).prop_flat_map(|(field_id, rows, dims)| {
        prop::collection::vec(-65_504f32..65_504.0, (rows * dims) as usize)
            .prop_map(move |values| InlineVector::f32_rows(field_id, rows, dims, values))
    });
    (
        bytes(512),
        prop::collection::vec(vector, 0..16),
        bytes(2048),
    )
        .prop_map(|(pk, vectors, payload)| Put {
            pk,
            vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload,
        })
}

fn body() -> impl Strategy<Value = RecordBody> {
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
        put().prop_map(RecordBody::Put),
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
            prop::collection::vec(
                (doc_key(), prop::collection::vec(any::<u8>(), 0..16)),
                0..64
            ),
            any::<Option<u32>>()
        )
            .prop_map(|(job_id, chunk_id, entries, live_count)| {
                let (doc_keys, pks) = entries.into_iter().unzip();
                RecordBody::DeleteDocKeys(DeleteDocKeys {
                    job_id,
                    chunk_id,
                    doc_keys,
                    pks,
                    live_count,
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
        (
            bytes(128),
            0..=10_000u32,
            any::<u32>(),
            any::<u64>(),
            any::<Option<(u64, u64)>>()
        )
            .prop_map(
                |(op_id, actual_count, batch_crc32c, committed_at_ms, entry)| {
                    RecordBody::BatchCommit(BatchCommit {
                        op_id,
                        actual_count,
                        batch_crc32c,
                        committed_at_ms,
                        entry: entry.map(|(primary_term, index)| EntryId {
                            primary_term,
                            index,
                        }),
                    })
                }
            ),
        any::<u64>().prop_map(|primary_term| RecordBody::PrimaryTermMarker { primary_term }),
    ]
}

/// The Put framed at the start of `frame` read in place ([`PutRef`]), made owned to compare.
fn in_place(frame: &[u8]) -> Result<Option<(u64, Put)>, FormatError> {
    let owned = |p: PutRef<'_>| Put {
        pk: p.pk.to_vec(),
        vectors: p
            .vectors()
            .map(|v| {
                let mut values = Vec::new();
                v.widen_into(&mut values);
                InlineVector::f32_rows(v.field_id, v.rows, v.dims, values)
            })
            .collect(),
        payload_encoding: p.payload_encoding,
        payload: p.payload.to_vec(),
    };
    Ok(PutRef::decode(frame)?.map(|(seq, p)| (seq, owned(p))))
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
            let put = match &decoded.body {
                RecordBody::Put(p) => Some((decoded.seq, p.clone())),
                _ => None,
            };
            let record_bytes = put.as_ref().map_or(0, |(_, p)| p.record_bytes());
            prop_assert_eq!(in_place(rest).unwrap(), put);
            prop_assert_eq!(peek_frame(rest).unwrap().record_bytes(), record_bytes);
            rest = &rest[consumed..];
        }
        prop_assert!(rest.is_empty());
    }

    #[test]
    fn a_vector_is_stored_as_f16_within_2_pow_minus_11_relative(
        values in prop::collection::vec(prop_oneof![-65_504f32..-6.2e-5, 6.2e-5f32..65_504.0], 1..64),
    ) {
        let v = InlineVector::f32(1, values.clone());
        let mut row = Vec::new();
        v.widen_row_into(0, &mut row);
        for (got, given) in row.iter().zip(&values) {
            prop_assert!((got - given).abs() <= given.abs() / 2048.0, "{} -> {}", given, got);
        }
        let record = LogRecord { seq: 1, body: RecordBody::Put(Put {
            pk: vec![],
            vectors: vec![v],
            payload_encoding: PayloadEncoding::Cbor,
            payload: vec![],
        }) };
        let mut frame = Vec::new();
        record.encode(&mut frame).unwrap();
        prop_assert_eq!(LogRecord::decode(&frame).unwrap().0, record);
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(garbage in bytes(4096)) {
        let _ = LogRecord::decode(&garbage);
        let _ = FileHeader::decode(&garbage, FileKind::Pack);
        let _ = SealFooter::decode(&garbage);
        let _ = BlockDirectory::decode(&garbage);
        let _ = BlockDirectory::index_len(&garbage, garbage.len() as u64);
        let _ = BlockDirectory::decode_index(&garbage, &garbage, garbage.len() as u64);
        let _ = FrameSlot::decode_table(&garbage, crc32c::crc32c(&garbage));
        let _ = BlockHeader::decode(&garbage);
        let _ = BlockHeader::for_frame(1, &garbage);
        let _ = thoth_format::peek_frame_head(&garbage);
        let _ = decode_payload(&garbage);
        let _ = RowsetMap::decode(&garbage);
        let _ = FieldProjection::decode(&garbage);
        let _ = FieldDictionary::decode(&garbage);
    }

    #[test]
    fn block_directories_round_trip_and_forged_indexes_never_panic(
        blocks in prop::collection::vec(prop::collection::vec(any::<(u32, u32, u32)>(), 0..8), 0..8),
        forged in bytes(256),
        file_len in any::<u64>(),
    ) {
        let (mut frames, mut entries, mut tables) = (Vec::new(), Vec::new(), Vec::new());
        for (i, slots) in blocks.iter().enumerate() {
            let slots: Vec<_> = slots
                .iter()
                .map(|&(seq_delta, offset, len)| FrameSlot { seq_delta, offset, len })
                .collect();
            frames.extend_from_slice(&slots);
            entries.push(DirEntry {
                first_put_seq: 1 + 10 * i as u64,
                offset: 64 * i as u64,
                frames_end: frames.len() as u32,
                frames_crc: crc32c::crc32c(&FrameSlot::encode_table(&slots)),
            });
            tables.push(slots);
        }
        let header = FileHeader {
            tenant_id: 1,
            collection_id: 2,
            origin_shard_id: 3,
            pack_id: 4,
            first_seq: 1,
            block_codec: 0,
        };
        let dir = BlockDirectory { header, entries };
        let bytes = dir.encode(&frames);
        prop_assert_eq!(&BlockDirectory::decode(&bytes).unwrap(), &dir);
        for (i, slots) in tables.iter().enumerate() {
            let (at, n) = dir.frames_at(i);
            let table = &bytes[at as usize..at as usize + n];
            prop_assert_eq!(&FrameSlot::decode_table(table, dir.entries[i].frames_crc).unwrap(), slots);
        }
        // An index with a valid CRC reaches the content checks, whatever it holds.
        let mut index = forged.clone();
        index.extend_from_slice(&(forged.len() as u32 / 24).to_le_bytes());
        index.extend_from_slice(&crc32c::crc32c(&index).to_le_bytes());
        let _ = BlockDirectory::decode_index(&bytes, &index, file_len);
    }

    #[test]
    fn forged_frames_reach_the_decoders_and_never_panic(tag in 0u8..=8, seq in any::<u64>(), body in bytes(256)) {
        // Past the CRCs, every failure is about content: never a CRC or a torn-tail verdict.
        let frame = forge_frame(tag, seq, &body);
        let decoded = LogRecord::decode(&frame);
        match &decoded {
            Ok((record, _)) => prop_assert_eq!(record.seq, seq),
            Err(FormatError::BadCrc { .. } | FormatError::Truncated { .. }) => prop_assert!(false, "CRC-valid frame misread"),
            Err(_) => {}
        }
        // A Put read in place accepts and refuses exactly what decoding does; another record
        // is `None`, left to decoding.
        let want = match decoded {
            Ok((LogRecord { seq, body: RecordBody::Put(p) }, _)) => Ok(Some((seq, p))),
            Err(e) if tag == 2 => Err(e),
            _ => Ok(None),
        };
        prop_assert_eq!(in_place(&frame), want);
    }

    #[test]
    fn each_field_of_a_put_reads_from_the_start_of_its_frame(seq in any::<u64>(), put in put()) {
        // A reader of one field (thoth-ng-nre.11) reads the frame's first `end_of` bytes and
        // gets the field's vectors, in record order, as a whole decode does.
        let mut frame = Vec::new();
        LogRecord { seq, body: RecordBody::Put(put.clone()) }.encode(&mut frame).unwrap();
        let head = PutHead::decode(&frame).unwrap();
        prop_assert_eq!((head.seq, head.pk, head.frame_len()), (seq, &put.pk[..], frame.len()));
        // Single-row vectors' values come first: a reader of a field of them stops before
        // any rows.
        let of = |f: u16| put.vectors.iter().filter(move |v| v.field_id == f);
        for s in put.vectors.iter().filter(|v| of(v.field_id).all(|v| v.rows() == 1)) {
            for m in put.vectors.iter().filter(|v| v.rows() > 1) {
                prop_assert!(head.end_of(s.field_id) <= head.end_of(m.field_id));
            }
        }
        for field in (0..9u16).chain([u16::MAX]) {
            let end = head.end_of(field);
            prop_assert!(end <= frame.len());
            let prefix = &frame[..end];
            let head = PutHead::decode(prefix).unwrap();
            let read: Vec<InlineVector> =
                head.vectors_of(prefix, field).unwrap().iter().map(|v| v.to_inline()).collect();
            prop_assert_eq!(read, of(field).cloned().collect::<Vec<_>>());
            if of(field).next().is_some() {
                prop_assert!(head.vectors_of(&frame[..end - 1], field).is_err());
            }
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

#[test]
fn peek_frame_reads_kind_seq_and_primary_key_of_every_record_type() {
    use thoth_format::{peek_frame, BatchCommit, BatchStart, LogRecord, RecordBody, RecordKind};
    let put = RecordBody::Put(thoth_format::Put {
        pk: b"key-1".to_vec(),
        vectors: vec![],
        payload_encoding: thoth_format::PayloadEncoding::Cbor,
        payload: vec![0xa0],
    });
    let cases = [
        (
            RecordBody::BatchStart(BatchStart {
                op_id: b"op".to_vec(),
                expected_count: 2,
                payload_hash: [7; 32],
            }),
            RecordKind::BatchStart,
            None,
        ),
        (put, RecordKind::Put, Some(&b"key-1"[..])),
        (
            RecordBody::DeleteById {
                pk: b"gone".to_vec(),
            },
            RecordKind::DeleteById,
            Some(&b"gone"[..]),
        ),
        (
            RecordBody::BatchCommit(BatchCommit {
                op_id: b"op".to_vec(),
                actual_count: 2,
                batch_crc32c: 9,
                committed_at_ms: 5,
                entry: None,
            }),
            RecordKind::BatchCommit,
            None,
        ),
    ];
    let mut block = Vec::new();
    for (i, (body, _, _)) in cases.iter().enumerate() {
        LogRecord {
            seq: 40 + i as u64,
            body: body.clone(),
        }
        .encode(&mut block)
        .unwrap();
    }
    let mut at = 0;
    for (i, (_, kind, pk)) in cases.iter().enumerate() {
        let f = peek_frame(&block[at..]).expect("a whole frame");
        assert_eq!((f.kind, f.seq, f.pk), (*kind, 40 + i as u64, *pk));
        assert_eq!(LogRecord::decode(f.bytes).unwrap().1, f.bytes.len());
        at += f.bytes.len();
    }
    assert_eq!(at, block.len());
    // A cut frame, an unknown tag and a Primary key running past the frame are refused.
    let first = peek_frame(&block).unwrap().bytes.len();
    assert!(peek_frame(&block[..first - 1]).is_none());
    let mut bad = block.clone();
    bad[12] = 0x7f;
    assert!(peek_frame(&bad).is_none());
    let mut delete = Vec::new();
    LogRecord {
        seq: 1,
        body: RecordBody::DeleteById {
            pk: b"gone".to_vec(),
        },
    }
    .encode(&mut delete)
    .unwrap();
    delete[21..23].copy_from_slice(&100u16.to_le_bytes());
    assert!(peek_frame(&delete).is_none());
}

fn cbor_value() -> impl Strategy<Value = ciborium::Value> {
    use ciborium::Value;
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(|i| Value::Integer(i.into())),
        any::<f64>().prop_map(Value::Float),
        ".{0,8}".prop_map(Value::Text),
        bytes(8).prop_map(Value::Bytes),
    ];
    leaf.prop_recursive(3, 16, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            proptest::collection::vec((inner.clone(), inner.clone()), 0..3).prop_map(Value::Map),
            (0u64..100, inner).prop_map(|(t, v)| Value::Tag(t, Box::new(v))),
        ]
    })
}

proptest! {
    /// Ingest validates with `validate_payload` and the Projection builder decodes with
    /// `decode_payload`: they must accept exactly the same payloads, or a committed Put fails
    /// its build.
    #[test]
    fn payload_validation_accepts_exactly_what_decoding_accepts(
        top in prop_oneof![
            proptest::collection::vec((any::<u16>().prop_map(|k| ciborium::Value::Integer(k.into())), cbor_value()), 0..4)
                .prop_map(ciborium::Value::Map),
            proptest::collection::vec((cbor_value(), cbor_value()), 0..3).prop_map(ciborium::Value::Map),
            cbor_value(),
        ],
        cut in any::<prop::sample::Index>(),
        tail in bytes(3),
    ) {
        let mut b = Vec::new();
        ciborium::into_writer(&top, &mut b).unwrap();
        for candidate in [b.clone(), b[..cut.index(b.len() + 1)].to_vec(), [&b[..], &tail].concat()] {
            prop_assert_eq!(
                validate_payload(&candidate).is_ok(),
                decode_payload(&candidate).is_ok(),
                "{:02x?}", candidate
            );
            // An index decodes one field: what the whole decoding holds for it, or the same
            // failure.
            let decoded = decode_payload(&candidate);
            let ids = decoded.iter().flatten().map(|(f, _)| *f).chain([0, 1]);
            for field in ids.collect::<std::collections::BTreeSet<u16>>() {
                let whole = decoded.as_ref().ok().map(|fs| {
                    fs.iter().filter(|(f, _)| *f == field).map(|(_, v)| v.clone()).collect::<Vec<_>>()
                });
                prop_assert_eq!(decode_field(&candidate, field).ok(), whole.clone(), "{:02x?}", candidate);
                // What an index reads of it, the whole field decoded or streamed: the field's
                // one value, or its elements if an array; none if it is twice or the payload
                // fails.
                let expected = match whole.as_deref() {
                    Some([ciborium::Value::Array(items)]) => items.clone(),
                    Some([v]) => vec![v.clone()],
                    _ => vec![],
                };
                for whole_below in [0, usize::MAX] {
                    let mut items = Vec::new();
                    field_items(&candidate, field, whole_below, &mut |v| {
                        items.push(v);
                        true
                    });
                    prop_assert_eq!(&items, &expected, "{} {:02x?}", whole_below, candidate);
                }
            }
        }
        // The shape counts what decoding builds: the Projection builder sizes its work by it.
        if let Ok(fields) = decode_payload(&b) {
            fn count(v: &ciborium::Value) -> (u64, u64) {
                use ciborium::Value as V;
                let sum = |vs: &mut dyn Iterator<Item = &V>| {
                    vs.map(count).fold((1, 0), |a, c| (a.0 + c.0, a.1 + c.1))
                };
                match v {
                    V::Text(t) => (1, t.len() as u64),
                    V::Bytes(b) => (1, b.len() as u64),
                    V::Array(vs) => sum(&mut vs.iter()),
                    V::Map(kvs) => sum(&mut kvs.iter().flat_map(|(k, v)| [k, v])),
                    V::Tag(_, v) => sum(&mut std::iter::once(&**v)),
                    _ => (1, 0),
                }
            }
            let (items, string_bytes) = fields.iter().map(|(_, v)| count(v)).fold(
                (1 + fields.len() as u64, 0),
                |a, c| (a.0 + c.0, a.1 + c.1),
            );
            let shape = payload_shape(&b).unwrap();
            prop_assert_eq!(shape.fields, fields.iter().map(|(f, _)| *f).collect());
            let twice = fields.iter().filter(|(f, _)| fields.iter().filter(|(g, _)| g == f).count() > 1);
            prop_assert_eq!(shape.duplicated, twice.map(|(f, _)| *f).collect());
            prop_assert_eq!((shape.items, shape.string_bytes), (items, string_bytes));
        }
    }

    #[test]
    fn payload_validation_agrees_with_decoding_on_arbitrary_bytes(garbage in bytes(64)) {
        prop_assert_eq!(validate_payload(&garbage).is_ok(), decode_payload(&garbage).is_ok());
    }
}

/// A key twice is the case random keys almost never draw: each occurrence comes back, for the
/// caller to treat as invalid; a bignum key that fits is a field id.
#[test]
fn decode_field_returns_every_occurrence_of_its_field() {
    use ciborium::Value as V;
    let map = V::Map(vec![
        (V::Integer(1.into()), V::Text("a".into())),
        (V::Integer(2.into()), V::Array(vec![V::Integer(7.into())])),
        (V::Integer(1.into()), V::Bool(true)),
    ]);
    let mut b = Vec::new();
    ciborium::into_writer(&map, &mut b).unwrap();
    assert_eq!(
        decode_field(&b, 1).unwrap(),
        [V::Text("a".into()), V::Bool(true)]
    );
    assert_eq!(decode_field(&b, 3).unwrap(), []);
    // An index reads none of a field twice, decided before any item, streamed or not; the
    // field beside it is read.
    assert_eq!(payload_shape(&b).unwrap().duplicated, [1].into());
    for whole_below in [0, usize::MAX] {
        let mut items = Vec::new();
        for field in [1, 2] {
            field_items(&b, field, whole_below, &mut |v| {
                items.push(v);
                true
            });
        }
        assert_eq!(items, [V::Integer(7.into())]);
    }
    // {2(h'0001'): 5}: a tag-2 bignum key.
    let bignum = [0xa1, 0xc2, 0x42, 0x00, 0x01, 0x05];
    assert_eq!(decode_field(&bignum, 1).unwrap(), [V::Integer(5.into())]);
    assert_eq!(
        decode_payload(&bignum).unwrap(),
        [(1, V::Integer(5.into()))]
    );
}

#[test]
fn peek_frame_head_reads_a_large_frame_from_its_first_bytes() {
    use thoth_format::limits::FRAME_HEAD_BYTES;
    use thoth_format::{peek_frame, peek_frame_head, LogRecord, RecordBody, RecordKind};
    let pk = vec![b'k'; thoth_format::limits::MAX_PK_BYTES];
    let mut frame = Vec::new();
    LogRecord {
        seq: 77,
        body: RecordBody::Put(thoth_format::Put {
            pk: pk.clone(),
            vectors: vec![],
            payload_encoding: thoth_format::PayloadEncoding::Cbor,
            payload: vec![0x5a; 10_000],
        }),
    }
    .encode(&mut frame)
    .unwrap();
    let head = peek_frame_head(&frame[..FRAME_HEAD_BYTES]).expect("the head fits");
    assert_eq!(
        (head.len, head.kind, head.seq, head.pk),
        (frame.len(), RecordKind::Put, 77, Some(&pk[..]))
    );
    assert!(
        peek_frame(&frame[..FRAME_HEAD_BYTES]).is_none(),
        "not whole"
    );
    // Too short for its Primary key, or a key running past the frame, is refused.
    assert!(peek_frame_head(&frame[..FRAME_HEAD_BYTES - 1]).is_none());
    let mut short = frame.clone();
    short[..4].copy_from_slice(&20u32.to_le_bytes());
    assert!(peek_frame_head(&short).is_none());
}

/// A caller that stops gets no further item, and the stop is no failure.
#[test]
fn field_items_stop_when_the_caller_does() {
    use ciborium::Value as V;
    let map = V::Map(vec![(
        V::Integer(0.into()),
        V::Array((0..5).map(|i| V::Integer(i.into())).collect()),
    )]);
    let mut b = Vec::new();
    ciborium::into_writer(&map, &mut b).unwrap();
    for whole_below in [0, usize::MAX] {
        let mut items = Vec::new();
        field_items(&b, 0, whole_below, &mut |v| {
            items.push(v);
            items.len() < 2
        });
        assert_eq!(items, [V::Integer(0.into()), V::Integer(1.into())]);
    }
}

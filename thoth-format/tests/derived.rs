//! Derived-file layouts: Rowset maps, field Projections, the field dictionary.
//! Golden fixtures pin each layout byte for byte (F2); the rest are the decoders' refusals.
mod common;
use common::{golden, reseal_projection};
use thoth_format::*;

fn derived_header(kind_first_seq: u64) -> FileHeader {
    FileHeader {
        tenant_id: 0x11,
        collection_id: 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff,
        origin_shard_id: 3,
        pack_id: 0,
        first_seq: kind_first_seq,
        block_codec: 0,
    }
}

fn key(put_seq: u64) -> DocKey {
    DocKey {
        origin_shard_id: 3,
        put_seq,
    }
}

fn sample_rowset() -> RowsetMap {
    RowsetMap {
        header: derived_header(1000),
        footer: RowsetFooter {
            rowset_id: 9,
            last_seq: 1009,
            count: 2,
        },
        doc_keys: vec![key(1001), key(1005)],
    }
}

#[test]
fn rowset_map_round_trips_golden_bytes() {
    let bytes = golden("rowset.hex");
    assert_eq!(RowsetMap::decode(&bytes).unwrap(), sample_rowset());
    assert_eq!(sample_rowset().encode().unwrap(), bytes);
}

#[test]
fn the_streaming_rowset_writer_and_verifier_agree_with_the_whole_file_codec() {
    let bytes = golden("rowset.hex");
    let mut w = RowsetWriter::new(1000, 3);
    let mut out = derived_header(1000).encode(FileKind::Rowset).to_vec();
    w.push(key(1001), &mut out).unwrap();
    w.push(key(1005), &mut out).unwrap();
    out.extend_from_slice(&w.finish(9, 1009).unwrap());
    assert_eq!(out, bytes);

    let mut v = RowsetVerifier::new(1000, 3);
    let entries = &bytes[FileHeader::LEN..bytes.len() - RowsetFooter::LEN];
    v.feed(&entries[..12]).unwrap();
    v.feed(&entries[12..]).unwrap();
    assert_eq!(
        v.finish(&bytes[bytes.len() - RowsetFooter::LEN..]).unwrap(),
        sample_rowset().footer
    );
}

#[test]
fn a_rowset_writer_refuses_doc_keys_out_of_order_and_leaves_its_output_alone() {
    let mut w = RowsetWriter::new(1, 3);
    let mut out = Vec::new();
    w.push(key(5), &mut out).unwrap();
    for bad in [key(5), key(4)] {
        assert!(matches!(
            w.push(bad, &mut out),
            Err(FormatError::Malformed(_))
        ));
    }
    assert_eq!(out.len(), DocKey::ENCODED_LEN);
}

#[test]
fn a_rowset_map_rejects_every_bit_flip_truncation_and_disorder() {
    let bytes = golden("rowset.hex");
    for i in 0..bytes.len() {
        let mut b = bytes.clone();
        b[i] ^= 0x01;
        assert!(
            RowsetMap::decode(&b).is_err(),
            "bit flip at byte {i} accepted"
        );
    }
    for len in 0..bytes.len() {
        assert!(
            RowsetMap::decode(&bytes[..len]).is_err(),
            "prefix {len} accepted"
        );
    }
    let mut swapped = sample_rowset();
    swapped.doc_keys.reverse();
    assert!(matches!(swapped.encode(), Err(FormatError::Malformed(_))));
    let mut wrong_count = sample_rowset();
    wrong_count.footer.count = 3;
    assert!(wrong_count.encode().is_err());
}

#[test]
fn a_rowset_count_beyond_the_rowset_limit_is_refused_before_allocating() {
    let v = RowsetVerifier::new(1000, 3);
    // A forged footer claiming more DocKeys than a Rowset may hold.
    let mut footer = RowsetFooter {
        rowset_id: 1,
        last_seq: 1,
        count: limits::MAX_ROWSET_DOC_KEYS + 1,
    }
    .encode(0)
    .to_vec();
    assert!(matches!(
        v.finish(&footer),
        Err(FormatError::Malformed(_)) | Err(FormatError::BadCrc { .. })
    ));
    footer.truncate(4);
    assert!(matches!(
        RowsetVerifier::new(1000, 3).finish(&footer),
        Err(FormatError::Truncated { .. })
    ));
}

use ciborium::Value;

fn sample_field_projection() -> FieldProjection {
    let mut p = FieldProjection::new(derived_header(1000), 4, 1001);
    p.push(1001, &Value::Integer((-2).into())).unwrap();
    p.push(
        1003,
        &Value::Array(vec![Value::Text("ab".into()), Value::Null]),
    )
    .unwrap();
    p.push_invalid(1005).unwrap();
    p.last_seq = 1009;
    p.granule = 16;
    p
}

#[test]
fn field_projection_round_trips_golden_bytes() {
    let bytes = golden("field_projection.hex");
    assert_eq!(sample_field_projection().encode().unwrap(), bytes);
    let p = FieldProjection::decode(&bytes).unwrap();
    assert_eq!(p, sample_field_projection());
    assert_eq!((p.field_id, p.first_put_seq, p.last_seq), (4, 1001, 1009));
    assert_eq!(p.rows(), 3);
}

#[test]
fn a_field_projection_answers_by_put_seq_with_presence_null_multi_and_invalid() {
    let p = FieldProjection::decode(&golden("field_projection.hex")).unwrap();
    assert_eq!(
        p.get(1001),
        Some(Projected::Single(ProjectedValue::Int(-2)))
    );
    assert_eq!(
        p.get(1003),
        Some(Projected::Multi(vec![
            ProjectedValue::Text("ab"),
            ProjectedValue::Null
        ]))
    );
    assert_eq!(p.get(1005), Some(Projected::Invalid));
    for missing in [1000, 1002, 1004, 1006, 1009, u64::MAX] {
        assert_eq!(p.get(missing), None, "put_seq {missing}");
    }
    assert_eq!(
        p.get(1003).unwrap().to_cbor().unwrap(),
        Some(Value::Array(vec![Value::Text("ab".into()), Value::Null]))
    );
    assert_eq!(p.get(1005).unwrap().to_cbor().unwrap(), None);
    let all: Vec<u64> = p.iter().map(|(s, _)| s).collect();
    assert_eq!(all, vec![1001, 1003, 1005]);
}

#[test]
fn every_value_kind_round_trips_through_a_field_projection() {
    let le: Vec<u8> = [0.5f32, -1.0]
        .iter()
        .flat_map(|f| f.to_le_bytes())
        .collect();
    let values = vec![
        Value::Null,
        Value::Bool(true),
        Value::Integer(i64::MIN.into()),
        Value::Integer(u64::MAX.into()),
        Value::Integer((-(1i128 << 64)).try_into().unwrap()),
        Value::Float(f64::NAN),
        Value::Float(-0.0),
        Value::Text("héllo".into()),
        Value::Bytes(vec![0, 1, 2]),
        Value::Tag(85, Box::new(Value::Bytes(le))),
        Value::Tag(85, Box::new(Value::Bytes(vec![1, 2, 3]))),
        Value::Tag(1, Box::new(Value::Integer(5.into()))),
        Value::Map(vec![(Value::Integer(1.into()), Value::Text("x".into()))]),
        Value::Array(vec![]),
        Value::Array(vec![Value::Array(vec![Value::Null]), Value::Float(1.5)]),
    ];
    let mut p = FieldProjection::new(derived_header(1), 9, 2);
    for (i, v) in values.iter().enumerate() {
        p.push(2 + 3 * i as u64, v).unwrap();
    }
    p.last_seq = 2 + 3 * values.len() as u64;
    let back = FieldProjection::decode(&p.encode().unwrap()).unwrap();
    for (i, v) in values.iter().enumerate() {
        let got = back
            .get(2 + 3 * i as u64)
            .unwrap()
            .to_cbor()
            .unwrap()
            .unwrap();
        assert_eq!(cbor(&got), cbor(v), "value {i}: {v:?}");
    }
}

fn cbor(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(v, &mut out).unwrap();
    out
}

#[test]
fn a_field_projection_refuses_rows_out_of_order_or_past_its_range() {
    let mut p = FieldProjection::new(derived_header(1000), 4, 1001);
    assert!(p.push(1000, &Value::Null).is_err(), "before first_put_seq");
    p.push(1002, &Value::Null).unwrap();
    for bad in [1002, 1001] {
        assert!(matches!(
            p.push(bad, &Value::Null),
            Err(FormatError::Malformed(_))
        ));
    }
    assert_eq!(p.rows(), 1, "a refused push leaves the projection alone");
    p.last_seq = 1001;
    assert!(p.encode().is_err(), "a row past last_seq");
    let mut far = FieldProjection::new(derived_header(1), 4, 1);
    assert!(far.push(1 + (1u64 << 32), &Value::Null).is_err());
}

#[test]
fn a_field_projection_rejects_every_bit_flip_and_truncation() {
    let bytes = golden("field_projection.hex");
    for i in 0..bytes.len() {
        let mut b = bytes.clone();
        b[i] ^= 0x01;
        assert!(FieldProjection::decode(&b).is_err(), "bit flip at byte {i}");
    }
    for len in 0..bytes.len() {
        assert!(
            FieldProjection::decode(&bytes[..len]).is_err(),
            "prefix {len}"
        );
    }
}

type Patches<'a> = &'a [(usize, &'a [u8])];

/// Patches body bytes and recomputes the trailing body CRC, so decode reaches the checks behind
/// it.
fn forged(fixture: &str, patches: &[(usize, &[u8])]) -> Vec<u8> {
    let mut b = golden(fixture);
    for (at, bytes) in patches {
        b[*at..*at + bytes.len()].copy_from_slice(bytes);
    }
    let n = b.len();
    let crc = crc32c::crc32c(&b[FileHeader::LEN..n - 4]);
    b[n - 4..].copy_from_slice(&crc.to_le_bytes());
    b
}

/// Patches `field_projection.hex` and recomputes its granule and meta CRCs.
fn forged_projection(patches: &[(usize, &[u8])]) -> Vec<u8> {
    let mut b = golden("field_projection.hex");
    for (at, bytes) in patches {
        b[*at..*at + bytes.len()].copy_from_slice(bytes);
    }
    assert!(reseal_projection(&mut b));
    b
}

#[test]
fn a_checksummed_field_projection_with_impossible_content_is_malformed() {
    // Offsets in field_projection.hex: row_kinds 142, row_ends 145, value_types 157,
    // value_ends 160, data 172.
    let cases: &[(&str, Patches)] = &[
        ("an invalid row owning a value", &[(142, &[3])]),
        ("a single row without its value", &[(144, &[1])]),
        ("an unknown row kind", &[(142, &[9])]),
        ("an unknown value type", &[(157, &[9])]),
        ("a bool eight bytes wide", &[(157, &[3])]),
        ("text that is not UTF-8", &[(172 + 8, &[0xff])]),
        ("value ends past the data", &[(168, &[0x0b])]),
        ("row ends going backwards", &[(145, &[0x04])]),
        ("a reserved field set", &[(66, &[1])]),
        ("a row past last_seq", &[(68, &[0xec])]),
        ("a non-zero pack_id", &[]),
    ];
    for (what, patches) in cases {
        let mut b = forged_projection(patches);
        if patches.is_empty() {
            // Header field: re-encode the header with a pack_id.
            let mut h = FileHeader::decode(&b, FileKind::FieldProjection).unwrap();
            h.pack_id = 1;
            b[..FileHeader::LEN].copy_from_slice(&h.encode(FileKind::FieldProjection));
        }
        match FieldProjection::decode(&b) {
            Err(FormatError::Malformed(_)) => {}
            other => panic!("{what}: {other:?}"),
        }
    }
}

fn dictionary_header() -> FileHeader {
    FileHeader {
        origin_shard_id: 0,
        first_seq: 0,
        ..derived_header(0)
    }
}

fn sample_dictionary() -> FieldDictionary {
    FieldDictionary {
        header: dictionary_header(),
        version: 2,
        names: vec!["title".into(), "embedding".into()],
    }
}

#[test]
fn field_dictionary_round_trips_golden_bytes() {
    let bytes = golden("field_dictionary.hex");
    assert_eq!(
        FieldDictionary::decode(&bytes).unwrap(),
        sample_dictionary()
    );
    assert_eq!(sample_dictionary().encode().unwrap(), bytes);
    assert_eq!(sample_dictionary().id("embedding"), Some(1));
    assert_eq!(sample_dictionary().id("body"), None);
}

#[test]
fn a_field_dictionary_refuses_duplicate_empty_oversize_and_too_many_names() {
    let with = |names: Vec<String>| FieldDictionary {
        names,
        ..sample_dictionary()
    };
    let too_many = (0..=limits::MAX_FIELD_IDS)
        .map(|i| format!("f{i}"))
        .collect();
    for (what, d) in [
        ("duplicate", with(vec!["a".into(), "a".into()])),
        ("empty", with(vec![String::new()])),
        (
            "oversize",
            with(vec!["x".repeat(limits::MAX_FIELD_NAME_BYTES + 1)]),
        ),
        ("too many", with(too_many)),
    ] {
        assert!(d.encode().is_err(), "{what} encoded");
    }
    let bytes = golden("field_dictionary.hex");
    for i in 0..bytes.len() {
        let mut b = bytes.clone();
        b[i] ^= 0x01;
        assert!(FieldDictionary::decode(&b).is_err(), "flip at {i}");
    }
    for len in 0..bytes.len() {
        assert!(
            FieldDictionary::decode(&bytes[..len]).is_err(),
            "prefix {len}"
        );
    }
    // Body offsets: version 64, count 72, first entry's field_id 76. Ids are positions.
    let mut dup = dictionary_header()
        .encode(FileKind::FieldDictionary)
        .to_vec();
    let body = [
        &2u64.to_le_bytes()[..],
        &2u32.to_le_bytes(),
        &[0, 0, 1, 0, b'a', 1, 0, 1, 0, b'a'],
    ]
    .concat();
    dup.extend_from_slice(&body);
    dup.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
    for (what, b) in [
        (
            "an id that is not its position",
            forged("field_dictionary.hex", &[(76, &[1])]),
        ),
        ("a duplicate name", dup),
    ] {
        match FieldDictionary::decode(&b) {
            Err(FormatError::Malformed(_)) => {}
            other => panic!("{what}: {other:?}"),
        }
    }
}

/// A field Projection file around arbitrary meta fields and columns, with valid CRCs: `fixed`
/// is the meta from `field_id` to `present_len`.
fn sealed_projection(fixed: &[u8], present: &[u8], granule: u32, columns: &[u8]) -> Vec<u8> {
    let mut b = derived_header(1).encode(FileKind::FieldProjection).to_vec();
    b.extend_from_slice(fixed);
    b.extend_from_slice(&granule.to_le_bytes());
    b.extend_from_slice(present);
    for g in columns.chunks(granule as usize) {
        b.extend_from_slice(&crc32c::crc32c(g).to_le_bytes());
    }
    let crc = crc32c::crc32c(&b[FileHeader::LEN..]);
    b.extend_from_slice(&crc.to_le_bytes());
    b.extend_from_slice(columns);
    b
}

mod forged_bodies {
    use super::*;
    use proptest::prelude::*;

    fn with_body(kind: FileKind, header: FileHeader, body: &[u8]) -> Vec<u8> {
        let mut b = header.encode(kind).to_vec();
        b.extend_from_slice(body);
        b.extend_from_slice(&crc32c::crc32c(body).to_le_bytes());
        b
    }

    /// A presence bitmap: arbitrary bytes, or a valid bitmap of a few small offsets.
    fn present() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..48),
            proptest::collection::vec(0u32..16, 0..8).prop_map(|xs| {
                let b: roaring::RoaringBitmap = xs.into_iter().collect();
                let mut v = Vec::new();
                b.serialize_into(&mut v).unwrap();
                v
            }),
        ]
    }

    proptest! {
        /// Behind a valid header and CRCs every refusal is about content, and nothing panics:
        /// not the whole-file decoder, nor the index read and its row reads.
        #[test]
        fn checksummed_garbage_bodies_are_malformed_and_never_panic(
            body in proptest::collection::vec(any::<u8>(), 0..512),
            seqs in (any::<u16>(), any::<u64>(), any::<u64>()),
            counts in (0u32..8, 0u32..8, 0u32..64),
            present in present(),
            granule in 1u32..32,
        ) {
            let content = |r: Result<(), FormatError>| match r {
                Ok(()) | Err(FormatError::Malformed(_) | FormatError::BadHeaderLen(_)) => Ok(()),
                Err(e) => Err(TestCaseError::fail(format!("{e:?}"))),
            };
            let (field_id, last_seq, first_put_seq) = seqs;
            // As many rows as the bitmap holds, when it decodes.
            let (rows, values, data_len) = counts;
            let rows = roaring::RoaringBitmap::deserialize_from(&present[..])
                .map_or(rows, |b| b.len() as u32);
            let mut fixed = field_id.to_le_bytes().to_vec();
            fixed.extend_from_slice(&[0, 0]);
            fixed.extend_from_slice(&last_seq.to_le_bytes());
            fixed.extend_from_slice(&first_put_seq.to_le_bytes());
            for n in [rows, values, data_len, present.len() as u32] {
                fixed.extend_from_slice(&n.to_le_bytes());
            }
            let columns_len = (5 * (rows + values) + data_len) as usize;
            let columns: Vec<u8> = body.iter().copied().cycle().take(columns_len).collect();
            if columns.len() == columns_len {
                let b = sealed_projection(&fixed, &present, granule, &columns);
                content(FieldProjection::decode(&b).map(|_| ()))?;
                let read = |at: u64, buf: &mut [u8]| -> Result<(), ()> {
                    buf.copy_from_slice(&b[at as usize..at as usize + buf.len()]);
                    Ok(())
                };
                match FieldIndex::read(b.len() as u64, read) {
                    Ok(index) => {
                        for seq in first_put_seq..first_put_seq.saturating_add(20) {
                            match index.row(seq, read) {
                                Ok(_) | Err(RowError::Format(FormatError::Malformed(_))) => {}
                                Err(e) => prop_assert!(false, "{e:?}"),
                            }
                        }
                    }
                    Err(RowError::Format(e)) => content(Err(e))?,
                    Err(e) => prop_assert!(false, "{e:?}"),
                }
            }
            if body.len() >= 12 {
                content(FieldDictionary::decode(&with_body(FileKind::FieldDictionary, dictionary_header(), &body)).map(|_| ()))?;
            }
        }
    }
}

mod review_regressions {
    //! Forged or edge-case inputs found in review: each must be refused, never panic.
    use super::*;
    use roaring::RoaringBitmap;

    fn bitmap(xs: &[u32]) -> Vec<u8> {
        let b: RoaringBitmap = xs.iter().copied().collect();
        let mut v = Vec::new();
        b.serialize_into(&mut v).unwrap();
        v
    }

    fn malformed<T: std::fmt::Debug>(r: Result<T, FormatError>, what: &str) {
        match r {
            Err(FormatError::Malformed(_)) => {}
            other => panic!("{what}: {other:?}"),
        }
    }

    #[test]
    fn row_offsets_overflowing_put_seq_are_refused() {
        let p = bitmap(&[5]);
        let mut fixed = 1u16.to_le_bytes().to_vec();
        fixed.extend_from_slice(&[0, 0]);
        fixed.extend_from_slice(&u64::MAX.to_le_bytes());
        fixed.extend_from_slice(&(u64::MAX - 1).to_le_bytes());
        for n in [1u32, 1, 0, p.len() as u32] {
            fixed.extend_from_slice(&n.to_le_bytes());
        }
        // One single row of one null: kind, row end, type, value end.
        let mut columns = vec![1];
        columns.extend_from_slice(&1u32.to_le_bytes());
        columns.push(0);
        columns.extend_from_slice(&0u32.to_le_bytes());
        let b = sealed_projection(&fixed, &p, 16, &columns);
        malformed(FieldProjection::decode(&b), "field rows past u64::MAX");
        let read = |at: u64, buf: &mut [u8]| -> Result<(), ()> {
            buf.copy_from_slice(&b[at as usize..at as usize + buf.len()]);
            Ok(())
        };
        assert!(matches!(
            FieldIndex::read(b.len() as u64, read),
            Err(RowError::Format(FormatError::Malformed(_)))
        ));
    }

    #[test]
    fn a_rowset_has_one_origin_and_strictly_increasing_put_seqs() {
        let mixed = RowsetMap {
            header: derived_header(1000),
            footer: RowsetFooter {
                rowset_id: 1,
                last_seq: 2000,
                count: 2,
            },
            doc_keys: vec![
                DocKey {
                    origin_shard_id: 1,
                    put_seq: 1500,
                },
                DocKey {
                    origin_shard_id: 3,
                    put_seq: 1001,
                },
            ],
        };
        malformed(mixed.encode(), "mixed origins, put_seq going back");
        let mut other = mixed.clone();
        other.doc_keys = vec![DocKey {
            origin_shard_id: 4,
            put_seq: 1001,
        }];
        other.footer.count = 1;
        malformed(other.encode(), "an origin other than the header's");
        // Forged on disk: valid order by (origin, put_seq), wrong origin for the header.
        let mut bytes = derived_header(1000).encode(FileKind::Rowset).to_vec();
        let keys = [
            DocKey {
                origin_shard_id: 1,
                put_seq: 1500,
            },
            DocKey {
                origin_shard_id: 3,
                put_seq: 1001,
            },
        ];
        let mut crc = 0;
        for k in keys {
            crc = crc32c::crc32c_append(crc, &k.encode());
            bytes.extend_from_slice(&k.encode());
        }
        bytes.extend_from_slice(
            &RowsetFooter {
                rowset_id: 1,
                last_seq: 2000,
                count: 2,
            }
            .encode(crc),
        );
        malformed(RowsetMap::decode(&bytes), "forged mixed-origin rowset");
    }

    #[test]
    fn encoders_never_write_what_their_decoders_refuse() {
        let empty = RowsetMap {
            header: derived_header(1000),
            footer: RowsetFooter {
                rowset_id: 1,
                last_seq: 5,
                count: 0,
            },
            doc_keys: vec![],
        };
        malformed(empty.encode(), "an empty rowset ending before it starts");
        assert!(RowsetWriter::new(1000, 3).finish(1, 5).is_err());
        let mut p = FieldProjection::new(derived_header(1000), 1, 1000);
        p.last_seq = 5;
        malformed(p.encode(), "a field projection ending before it starts");
    }

    #[test]
    fn a_dictionary_holds_the_whole_u16_id_space_but_no_more() {
        let names = |n: usize| (0..n).map(|i| format!("f{i}")).collect::<Vec<_>>();
        let d = FieldDictionary {
            header: dictionary_header(),
            version: 1,
            names: names(limits::MAX_ACTIVE_FIELDS + 1),
        };
        assert_eq!(
            FieldDictionary::decode(&d.encode().unwrap()).unwrap(),
            d,
            "orphaned names count beyond 4,096 active"
        );
        let d = FieldDictionary {
            names: names(limits::MAX_FIELD_IDS + 1),
            ..d
        };
        malformed(d.encode(), "more names than u16 ids");
    }

    #[test]
    fn decoders_refuse_non_canonical_content() {
        // A raw CBOR value holding two items.
        let mut p = FieldProjection::new(derived_header(1000), 4, 1001);
        p.push(1001, &Value::Map(vec![])).unwrap();
        p.last_seq = 1001;
        let mut b = p.encode().unwrap();
        // data is the file's last byte: the map 0xa0. Append a second item, fix lengths.
        let n = b.len();
        b.push(0xa0);
        let at_data_len = FileHeader::LEN + 28;
        b[at_data_len..at_data_len + 4].copy_from_slice(&2u32.to_le_bytes());
        // value_ends[0] sits before the one data byte.
        let ends = n - 1 - 4;
        b[ends..ends + 4].copy_from_slice(&2u32.to_le_bytes());
        assert!(reseal_projection(&mut b));
        malformed(FieldProjection::decode(&b), "two CBOR items in one value");
    }
}

mod structured_forgeries {
    //! Valid files from the encoders, then one byte past the header replaced and the CRCs fixed, so
    //! decoding reaches every structural check. Unmutated cases decode; every accepted file is
    //! then read in full, which must never panic.
    use super::*;
    use proptest::prelude::*;

    fn value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(|i| Value::Integer(i.into())),
            any::<u64>().prop_map(|i| Value::Integer(i.into())),
            any::<f64>().prop_map(Value::Float),
            "[a-z]{0,6}".prop_map(Value::Text),
            proptest::collection::vec(any::<u8>(), 0..6).prop_map(Value::Bytes),
            proptest::collection::vec(any::<u8>(), 0..3)
                .prop_map(|b| Value::Tag(85, Box::new(Value::Bytes(b.repeat(4))))),
        ];
        leaf.prop_recursive(2, 8, 3, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..3).prop_map(Value::Array),
                proptest::collection::vec((inner.clone(), inner), 0..2).prop_map(Value::Map),
            ]
        })
    }

    /// `None`, or (position as a fraction of the body, replacement byte).
    fn mutation() -> impl Strategy<Value = Option<(f64, u8)>> {
        proptest::option::weighted(0.75, (0.0..1.0f64, any::<u8>()))
    }

    /// The mutated file, and whether its CRCs were recomputed (always, unless a forged count
    /// no longer describes the file's length).
    fn mutate(mut b: Vec<u8>, m: Option<(f64, u8)>) -> (Vec<u8>, bool) {
        let Some((at, byte)) = m else {
            return (b, true);
        };
        let body = FileHeader::LEN..b.len();
        let i = body.start + ((body.len() as f64 * at) as usize).min(body.len() - 1);
        b[i] = byte;
        let sealed = reseal_projection(&mut b);
        (b, sealed)
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 2048, ..ProptestConfig::default() })]

        #[test]
        fn mutated_field_projections_never_panic_and_read_back_whole(
            first_seq in prop_oneof![1u64..64, Just(u64::MAX - 70)],
            rows in proptest::collection::vec((1u64..4, prop_oneof![9 => value().prop_map(Some), 1 => Just(None)]), 0..6),
            tail in 0u64..3,
            granule in 1u32..16,
            m in mutation(),
        ) {
            let mut p = FieldProjection::new(derived_header(first_seq), 1, first_seq);
            let mut seq = first_seq;
            for (step, v) in &rows {
                seq += step;
                match v {
                    Some(v) => p.push(seq, v).unwrap(),
                    None => p.push_invalid(seq).unwrap(),
                }
            }
            p.last_seq = seq + tail;
            p.granule = granule;
            let (bytes, sealed) = mutate(p.encode().unwrap(), m);
            match FieldProjection::decode(&bytes) {
                Ok(f) => {
                    if m.is_none() {
                        prop_assert_eq!(&f, &p);
                    }
                    for (s, v) in f.iter() {
                        // Debug, not PartialEq: a NaN value never equals itself.
                        prop_assert_eq!(format!("{:?}", f.get(s)), format!("{:?}", Some(&v)));
                        let _ = v.to_cbor();
                    }
                    let _ = f.get(u64::MAX);
                    prop_assert_eq!(f.encode().unwrap(), bytes);
                }
                Err(FormatError::Malformed(_) | FormatError::BadHeaderLen(_)) if m.is_some() => {}
                // A forged count moved the layout, so the CRCs could not be recomputed.
                Err(_) if !sealed => {}
                Err(e) => prop_assert!(false, "{e:?} after {m:?}"),
            }
        }

    }
}

#[test]
fn a_dictionary_appends_names_at_the_next_id_and_only_extends_its_predecessors() {
    let v2 = sample_dictionary();
    let mut v3 = v2.clone();
    assert_eq!(v3.append("body").unwrap(), 2);
    assert_eq!(v3.version, 3, "an append bumps the version");
    assert_eq!(v3.id("body"), Some(2));
    assert!(v3.extends(&v2) && !v2.extends(&v3) && !v2.extends(&v2));
    assert!(
        matches!(v3.append("body"), Err(FormatError::Malformed(_))),
        "a known name"
    );
    assert!(v3.append("").is_err());
    assert_eq!(v3.version, 3, "a refused append changes nothing");
    let mut renamed = v3.clone();
    renamed.names[0] = "headline".into();
    renamed.version = 4;
    assert!(!renamed.extends(&v3), "a changed name is not an extension");
    let mut other = v3.clone();
    other.header.collection_id += 1;
    other.version = 4;
    assert!(!other.extends(&v3), "another Collection's dictionary");
}

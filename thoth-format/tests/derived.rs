//! Derived-file layouts: Rowset maps, field and raw-vector Projections, the field dictionary.
//! Golden fixtures pin each layout byte for byte (F2); the rest are the decoders' refusals.
mod common;
use common::golden;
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
    let mut w = RowsetWriter::new(1000);
    let mut out = derived_header(1000).encode(FileKind::Rowset).to_vec();
    w.push(key(1001), &mut out).unwrap();
    w.push(key(1005), &mut out).unwrap();
    out.extend_from_slice(&w.finish(9, 1009));
    assert_eq!(out, bytes);

    let mut v = RowsetVerifier::new(1000);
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
    let mut w = RowsetWriter::new(1);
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
    let v = RowsetVerifier::new(1000);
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
        RowsetVerifier::new(1000).finish(&footer),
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

/// Patches body bytes and recomputes the trailing body CRC, so decode reaches the checks behind it.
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

#[test]
fn a_checksummed_field_projection_with_impossible_content_is_malformed() {
    // Offsets in field_projection.hex: row_kinds 122, row_ends 125, value_types 137,
    // value_ends 140, data 152.
    let cases: &[(&str, Patches)] = &[
        ("an invalid row owning a value", &[(122, &[3])]),
        ("a single row without its value", &[(124, &[1])]),
        ("an unknown row kind", &[(122, &[9])]),
        ("an unknown value type", &[(137, &[9])]),
        ("a bool eight bytes wide", &[(137, &[3])]),
        ("text that is not UTF-8", &[(152 + 8, &[0xff])]),
        ("value ends past the data", &[(148, &[0x0b])]),
        ("row ends going backwards", &[(125, &[0x04])]),
        ("a reserved field set", &[(66, &[1])]),
        ("a row past last_seq", &[(68, &[0xec])]),
        ("a non-zero pack_id", &[]),
    ];
    for (what, patches) in cases {
        let mut b = forged("field_projection.hex", patches);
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

fn sample_vectors() -> VectorProjection {
    let mut v = VectorProjection::new(derived_header(1000), 7, 1001);
    v.push(1001, &[0.5, -1.0]).unwrap();
    v.push(1003, &[1.0, 2.0, 3.0]).unwrap(); // other dims: invalid
    v.push(1004, &[2.0, 0.25]).unwrap();
    v.last_seq = 1009;
    v
}

fn floats(row: VectorRow<'_>) -> Vec<f32> {
    match row {
        VectorRow::Present(b) => b
            .chunks_exact(4)
            .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
            .collect(),
        VectorRow::Invalid => panic!("invalid row"),
    }
}

#[test]
fn vector_projections_round_trip_golden_bytes_in_both_layouts() {
    for (fixture, layout) in [
        ("vector_projection_dense.hex", VectorLayout::Dense),
        ("vector_projection_sparse.hex", VectorLayout::Sparse),
    ] {
        let bytes = golden(fixture);
        assert_eq!(sample_vectors().encode(layout).unwrap(), bytes, "{fixture}");
        let v = VectorProjection::decode(&bytes).unwrap();
        assert_eq!(v.layout(), layout);
        assert_eq!((v.field_id, v.dims(), v.last_seq), (7, 2, 1009));
        assert_eq!(v.encode(layout).unwrap(), bytes, "{fixture} re-encodes");
    }
}

#[test]
fn a_vector_row_is_located_by_put_seq_in_either_layout() {
    let built = sample_vectors();
    assert_eq!(built.fill_ratio(), 0.5, "2 rows over a span of 4 put_seqs");
    for layout in [VectorLayout::Dense, VectorLayout::Sparse] {
        let v = VectorProjection::decode(&built.encode(layout).unwrap()).unwrap();
        assert_eq!(floats(v.get(1001).unwrap()), vec![0.5, -1.0]);
        assert_eq!(floats(v.get(1004).unwrap()), vec![2.0, 0.25]);
        assert_eq!(v.get(1003), Some(VectorRow::Invalid));
        for absent in [1000, 1002, 1005, 1009, u64::MAX] {
            assert_eq!(v.get(absent), None, "{layout:?} put_seq {absent}");
        }
    }
}

#[test]
fn a_duplicated_vector_field_in_one_put_is_invalid() {
    let mut v = VectorProjection::new(derived_header(1), 1, 1);
    v.push(1, &[1.0]).unwrap();
    v.push(1, &[2.0]).unwrap();
    v.push(1, &[3.0]).unwrap();
    v.push(2, &[4.0]).unwrap();
    assert_eq!(v.get(1), Some(VectorRow::Invalid));
    assert_eq!(floats(v.get(2).unwrap()), vec![4.0]);
    assert!(v.push(1, &[5.0]).is_err(), "rows go in put_seq order");
}

#[test]
fn a_vector_projection_rejects_every_bit_flip_truncation_and_impossible_content() {
    for fixture in [
        "vector_projection_dense.hex",
        "vector_projection_sparse.hex",
    ] {
        let bytes = golden(fixture);
        for i in 0..bytes.len() {
            let mut b = bytes.clone();
            b[i] ^= 0x01;
            assert!(
                VectorProjection::decode(&b).is_err(),
                "{fixture}: flip at {i}"
            );
        }
        for len in 0..bytes.len() {
            assert!(
                VectorProjection::decode(&bytes[..len]).is_err(),
                "{fixture}: prefix {len}"
            );
        }
    }
    // Body offsets: layout 66, reserved 67, dims 68, last_seq 72.
    let cases: &[(&str, Patches)] = &[
        ("an unknown layout", &[(66, &[3])]),
        ("a reserved byte set", &[(67, &[1])]),
        ("rows of other dims", &[(68, &[3])]),
        ("a row past last_seq", &[(72, &[0xeb])]),
    ];
    for (what, patches) in cases {
        match VectorProjection::decode(&forged("vector_projection_dense.hex", patches)) {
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
    let too_many = (0..=limits::MAX_ACTIVE_FIELDS)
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

mod forged_bodies {
    use super::*;
    use proptest::prelude::*;

    fn with_body(kind: FileKind, header: FileHeader, body: &[u8]) -> Vec<u8> {
        let mut b = header.encode(kind).to_vec();
        b.extend_from_slice(body);
        b.extend_from_slice(&crc32c::crc32c(body).to_le_bytes());
        b
    }

    proptest! {
        /// Behind a valid header and CRC every refusal is about content, and nothing panics.
        #[test]
        fn checksummed_garbage_bodies_are_malformed_and_never_panic(
            body in proptest::collection::vec(any::<u8>(), 0..512),
        ) {
            let content = |r: Result<(), FormatError>| match r {
                Ok(()) | Err(FormatError::Malformed(_) | FormatError::BadHeaderLen(_)) => Ok(()),
                Err(e) => Err(TestCaseError::fail(format!("{e:?}"))),
            };
            let h = derived_header(1);
            let b = with_body(FileKind::FieldProjection, h, &body);
            if body.len() >= 36 {
                content(FieldProjection::decode(&b).map(|_| ()))?;
                content(VectorProjection::decode(&with_body(FileKind::VectorProjection, h, &body)).map(|_| ()))?;
            }
            if body.len() >= 12 {
                content(FieldDictionary::decode(&with_body(FileKind::FieldDictionary, dictionary_header(), &body)).map(|_| ()))?;
            }
        }
    }
}

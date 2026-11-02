//! Derived-file layouts: Rowset maps, field and raw-vector Projections, the field dictionary.
//! Golden fixtures pin each layout byte for byte (F2); the rest are the decoders' refusals.
mod common;
use common::{golden, reseal_vectors};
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

/// Patches body bytes and recomputes the trailing body CRC (a raw-vector Projection's meta and
/// row CRCs), so decode reaches the checks behind it.
fn forged(fixture: &str, patches: &[(usize, &[u8])]) -> Vec<u8> {
    let mut b = golden(fixture);
    for (at, bytes) in patches {
        b[*at..*at + bytes.len()].copy_from_slice(bytes);
    }
    if fixture.starts_with("vector_") {
        reseal_vectors(&mut b);
        return b;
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
                // CRCs inside the body: resealed where its lengths place them. Lengths past the
                // file are a short file, before any CRC.
                let mut v = h.encode(FileKind::VectorProjection).to_vec();
                v.extend_from_slice(&body);
                reseal_vectors(&mut v);
                match VectorProjection::decode(&v) {
                    Err(FormatError::Truncated { .. }) => {}
                    r => content(r.map(|_| ()))?,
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

    fn file(kind: FileKind, header: FileHeader, body: &[u8]) -> Vec<u8> {
        let mut b = header.encode(kind).to_vec();
        b.extend_from_slice(body);
        b.extend_from_slice(&crc32c::crc32c(body).to_le_bytes());
        b
    }

    #[allow(clippy::too_many_arguments)]
    fn vector_body(
        layout: u8,
        dims: u32,
        last_seq: u64,
        first_put_seq: u64,
        span: u32,
        present: &[u32],
        invalid: &[u32],
        rows: &[u8],
    ) -> Vec<u8> {
        let (p, i) = (bitmap(present), bitmap(invalid));
        let mut body = 7u16.to_le_bytes().to_vec();
        body.extend_from_slice(&[layout, 0]);
        body.extend_from_slice(&dims.to_le_bytes());
        body.extend_from_slice(&last_seq.to_le_bytes());
        body.extend_from_slice(&first_put_seq.to_le_bytes());
        body.extend_from_slice(&span.to_le_bytes());
        body.extend_from_slice(&(p.len() as u32).to_le_bytes());
        body.extend_from_slice(&(i.len() as u32).to_le_bytes());
        body.extend_from_slice(&p);
        body.extend_from_slice(&i);
        body.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
        if dims > 0 {
            for row in rows.chunks(4 * dims as usize) {
                body.extend_from_slice(row);
                body.extend_from_slice(&crc32c::crc32c(row).to_le_bytes());
            }
        }
        body
    }

    /// A raw-vector Projection carries its CRCs in the body, none after it.
    fn vector_file(body: &[u8]) -> Vec<u8> {
        let mut b = derived_header(1)
            .encode(FileKind::VectorProjection)
            .to_vec();
        b.extend_from_slice(body);
        b
    }

    fn malformed<T: std::fmt::Debug>(r: Result<T, FormatError>, what: &str) {
        match r {
            Err(FormatError::Malformed(_)) => {}
            other => panic!("{what}: {other:?}"),
        }
    }

    #[test]
    fn a_vector_offset_of_u32_max_is_refused_by_the_builder_and_the_decoder() {
        let body = vector_body(1, 2, u64::MAX, 1, 0, &[u32::MAX], &[], &[]);
        malformed(
            VectorProjection::decode(&vector_file(&body)),
            "forged dense offset u32::MAX with a wrapped span",
        );
        let mut v = VectorProjection::new(derived_header(1), 7, 1);
        malformed(
            v.push(1 + u64::from(u32::MAX), &[1.0]),
            "builder offset u32::MAX",
        );
        v.push(u64::from(u32::MAX), &[1.0]).unwrap();
        v.last_seq = u64::from(u32::MAX);
        let back = VectorProjection::decode(&v.encode(VectorLayout::Sparse).unwrap()).unwrap();
        assert!(matches!(
            back.get(u64::from(u32::MAX)),
            Some(VectorRow::Present(_))
        ));
    }

    #[test]
    fn row_offsets_overflowing_put_seq_are_refused() {
        let p = bitmap(&[5]);
        let mut body = 1u16.to_le_bytes().to_vec();
        body.extend_from_slice(&[0, 0]);
        body.extend_from_slice(&u64::MAX.to_le_bytes());
        body.extend_from_slice(&(u64::MAX - 1).to_le_bytes());
        for n in [1u32, 1, 0, p.len() as u32] {
            body.extend_from_slice(&n.to_le_bytes());
        }
        body.extend_from_slice(&p);
        body.push(1);
        body.extend_from_slice(&1u32.to_le_bytes());
        body.push(0);
        body.extend_from_slice(&0u32.to_le_bytes());
        malformed(
            FieldProjection::decode(&file(FileKind::FieldProjection, derived_header(1), &body)),
            "field rows past u64::MAX",
        );
        let rows = [0u8; 8];
        let body = vector_body(2, 2, u64::MAX, u64::MAX - 1, 6, &[5], &[], &rows);
        malformed(
            VectorProjection::decode(&vector_file(&body)),
            "vector rows past u64::MAX",
        );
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
        let mut v = VectorProjection::new(derived_header(1000), 1, 1000);
        v.last_seq = 5;
        malformed(
            v.encode(VectorLayout::Sparse),
            "a vector projection ending before it starts",
        );
    }

    #[test]
    fn vectors_over_the_dimension_limit_are_refused() {
        let mut v = VectorProjection::new(derived_header(1), 7, 1);
        let big = vec![0.0f32; limits::MAX_VECTOR_DIMS + 1];
        assert!(matches!(
            v.push(1, &big),
            Err(FormatError::VectorTooLarge { .. })
        ));
        let dims = (limits::MAX_VECTOR_DIMS + 1) as u32;
        let rows = vec![0u8; 4 * dims as usize];
        let body = vector_body(2, dims, 10, 1, 1, &[0], &[], &rows);
        malformed(
            VectorProjection::decode(&vector_file(&body)),
            "dims over the limit",
        );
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
        // data is the last byte before the CRC: the map 0xa0. Append a second item, fix lengths.
        let n = b.len();
        b.insert(n - 4, 0xa0);
        let at_data_len = FileHeader::LEN + 28;
        b[at_data_len..at_data_len + 4].copy_from_slice(&2u32.to_le_bytes());
        // value_ends[0] sits before the one data byte and the CRC.
        let ends = n - 4 - 1 - 4;
        b[ends..ends + 4].copy_from_slice(&2u32.to_le_bytes());
        let body_end = b.len() - 4;
        let crc = crc32c::crc32c(&b[FileHeader::LEN..body_end]);
        b[body_end..].copy_from_slice(&crc.to_le_bytes());
        malformed(FieldProjection::decode(&b), "two CBOR items in one value");
        // A dense row for an absent offset that is not zero.
        let mut rows = vec![0u8; 12];
        rows[4] = 1;
        let body = vector_body(1, 1, 10, 1, 3, &[0, 2], &[], &rows);
        malformed(
            VectorProjection::decode(&vector_file(&body)),
            "a non-zero absent dense row",
        );
    }
}

mod structured_forgeries {
    //! Valid files from the encoders, then one byte of the body replaced and the CRC fixed, so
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

    fn mutate(mut b: Vec<u8>, m: Option<(f64, u8)>) -> Vec<u8> {
        if let Some((at, byte)) = m {
            let body = FileHeader::LEN..b.len() - 4;
            let i = body.start + ((body.len() as f64 * at) as usize).min(body.len() - 1);
            b[i] = byte;
            let crc = crc32c::crc32c(&b[body.clone()]);
            let n = b.len();
            b[n - 4..].copy_from_slice(&crc.to_le_bytes());
        }
        b
    }

    /// As [`mutate`], for a raw-vector Projection: any byte past the header, CRCs resealed.
    fn mutate_vectors(mut b: Vec<u8>, m: Option<(f64, u8)>) -> Vec<u8> {
        if let Some((at, byte)) = m {
            let body = FileHeader::LEN..b.len();
            b[body.start + ((body.len() as f64 * at) as usize).min(body.len() - 1)] = byte;
            reseal_vectors(&mut b);
        }
        b
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 2048, ..ProptestConfig::default() })]

        #[test]
        fn mutated_field_projections_never_panic_and_read_back_whole(
            first_seq in prop_oneof![1u64..64, Just(u64::MAX - 70)],
            rows in proptest::collection::vec((1u64..4, prop_oneof![9 => value().prop_map(Some), 1 => Just(None)]), 0..6),
            tail in 0u64..3,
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
            let bytes = mutate(p.encode().unwrap(), m);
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
                Err(e) => prop_assert!(false, "{e:?} after {m:?}"),
            }
        }

        #[test]
        fn mutated_vector_projections_never_panic_and_read_back_whole(
            first_seq in prop_oneof![1u64..64, Just(u64::MAX - 70)],
            rows in proptest::collection::vec((0u64..4, prop_oneof![2usize..3, 0usize..4]), 0..8),
            dense in any::<bool>(),
            tail in 0u64..3,
            m in mutation(),
        ) {
            let mut v = VectorProjection::new(derived_header(first_seq), 7, first_seq);
            let mut seq = first_seq;
            for (step, dims) in &rows {
                seq += step;
                v.push(seq, &vec![seq as f32; *dims]).unwrap();
            }
            v.last_seq = seq + tail;
            let layout = if dense { VectorLayout::Dense } else { VectorLayout::Sparse };
            let bytes = mutate_vectors(v.encode(layout).unwrap(), m);
            match VectorProjection::decode(&bytes) {
                Ok(d) => {
                    for s in first_seq..=d.last_seq.min(first_seq + 40) {
                        if m.is_none() {
                            prop_assert_eq!(d.get(s), v.get(s));
                        } else {
                            let _ = d.get(s);
                        }
                    }
                    let _ = d.get(u64::MAX);
                    prop_assert_eq!(d.encode(d.layout()).unwrap(), bytes);
                }
                // A changed bitmap length can name a meta longer than the file.
                Err(FormatError::Malformed(_) | FormatError::Truncated { .. }) if m.is_some() => {}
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

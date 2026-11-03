//! Positioned row reads of Projection files. A field index verifies the whole file once,
//! exactly as the whole-file decoder does, then each row is read through granule-checked
//! slices. A vector index reads only the header and meta, and each row is checked by its own
//! CRC.
mod common;
use ciborium::Value;
use common::{reseal_vectors, vector_meta_end};
use proptest::prelude::*;
use thoth_format::*;

fn header(first_seq: u64) -> FileHeader {
    FileHeader {
        tenant_id: 0x11,
        collection_id: 0x22,
        origin_shard_id: 3,
        pack_id: 0,
        first_seq,
        block_codec: 0,
    }
}

/// Reads `bytes` at an offset, as a file would.
fn reader(bytes: &[u8]) -> impl FnMut(u64, &mut [u8]) -> Result<(), &'static str> + '_ {
    move |offset, buf| {
        let start = usize::try_from(offset).map_err(|_| "offset")?;
        let src = bytes
            .get(start..start + buf.len())
            .ok_or("read past the end")?;
        buf.copy_from_slice(src);
        Ok(())
    }
}

fn scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<i64>().prop_map(|i| Value::Integer(i.into())),
        any::<u64>().prop_map(|u| Value::Integer(u.into())),
        (-1e9f64..1e9).prop_map(Value::Float),
        any::<bool>().prop_map(Value::Bool),
        "[a-z]{0,12}".prop_map(Value::Text),
        proptest::collection::vec(any::<u8>(), 0..12).prop_map(Value::Bytes),
        proptest::collection::vec(any::<u8>(), 0..4).prop_map(|b| {
            let len = b.len() / 4 * 4;
            Value::Tag(TAG_F32_LE_ARRAY, Box::new(Value::Bytes(b[..len].to_vec())))
        }),
        any::<i64>().prop_map(|i| Value::Map(vec![(Value::Text("k".into()), i.into())])),
    ]
}

/// A row: skipped (no field), invalid, a scalar, or an array of scalars.
fn field_row() -> impl Strategy<Value = Option<Option<Value>>> {
    prop_oneof![
        2 => Just(None),
        1 => Just(Some(None)),
        4 => scalar().prop_map(|v| Some(Some(v))),
        2 => proptest::collection::vec(scalar(), 0..4).prop_map(|vs| Some(Some(Value::Array(vs)))),
    ]
}

fn field_file(rows: &[Option<Option<Value>>]) -> (FieldProjection, Vec<u8>) {
    let mut p = FieldProjection::new(header(100), 5, 101);
    for (i, row) in rows.iter().enumerate() {
        let put_seq = 101 + i as u64;
        match row {
            None => {}
            Some(None) => p.push_invalid(put_seq).unwrap(),
            Some(Some(v)) => p.push(put_seq, v).unwrap(),
        }
    }
    p.last_seq = 101 + rows.len() as u64;
    let bytes = p.encode().unwrap();
    (p, bytes)
}

/// Flips one byte; with `fix_crc` the trailing CRC is recomputed, a forgery the CRC cannot see.
fn mutate(bytes: &mut [u8], at: usize, xor: u8, fix_crc: bool) {
    let n = bytes.len();
    bytes[at % n] ^= xor;
    if fix_crc {
        let crc = crc32c::crc32c(&bytes[FileHeader::LEN..n - 4]);
        bytes[n - 4..].copy_from_slice(&crc.to_le_bytes());
    }
}

/// The partial decoder agrees with the whole-file decoder on every put_seq around the file's
/// range, or both refuse the file.
fn field_agrees(
    bytes: &[u8],
    granule: usize,
    seqs: std::ops::Range<u64>,
) -> Result<(), TestCaseError> {
    let whole = FieldProjection::decode(bytes);
    let index = FieldIndex::verify(bytes, granule);
    match (&whole, &index) {
        (Err(a), Err(b)) => prop_assert_eq!(a, b),
        (Ok(_), Err(e)) | (Err(e), Ok(_)) => {
            return Err(TestCaseError::fail(format!(
                "only one decoder refused: {e:?}"
            )))
        }
        (Ok(p), Ok(index)) => {
            prop_assert_eq!(index.file_len(), bytes.len() as u64);
            for seq in seqs {
                let row = index.row(seq, reader(bytes)).unwrap();
                // Debug, so NaN bit patterns from a forgery compare equal.
                prop_assert_eq!(
                    format!("{:?}", p.get(seq)),
                    format!("{:?}", row.as_ref().map(|r| r.get())),
                    "put_seq {}",
                    seq
                );
            }
        }
    }
    Ok(())
}

fn vector_file(rows: &[Option<Vec<f32>>], layout: VectorLayout) -> Vec<u8> {
    let mut v = VectorProjection::new(header(100), 7, 101);
    for (i, row) in rows.iter().enumerate() {
        if let Some(values) = row {
            v.push(101 + i as u64, values).unwrap();
        }
    }
    v.last_seq = 101 + rows.len() as u64;
    v.encode(layout).unwrap()
}

fn owned(row: Option<VectorRow<'_>>) -> Option<VectorRowBuf> {
    row.map(|r| match r {
        VectorRow::Present(b) => VectorRowBuf::Present(b.to_vec()),
        VectorRow::Invalid => VectorRowBuf::Invalid,
    })
}

fn vector_index(bytes: &[u8]) -> Result<VectorIndex, RowError<&'static str>> {
    VectorIndex::read(bytes.len() as u64, reader(bytes))
}

/// The partial reader of `bytes` (`clean`, maybe changed) agrees with the whole-file decoder
/// on every put_seq around the file's range when that accepts the file. Where only the whole
/// decoder refuses (a row the partial reader did not read), each row it reads is `clean`'s or
/// refused, unless the meta was changed and resealed: a CRC cannot tell a forged meta from a
/// real one, so the partial reader answers from it.
fn vector_agrees(
    bytes: &[u8],
    clean: &[u8],
    seqs: std::ops::Range<u64>,
) -> Result<(), TestCaseError> {
    let whole = VectorProjection::decode(bytes);
    let meta = vector_meta_end(clean).unwrap().0 + 4;
    let forged_meta = bytes[..meta] != clean[..meta];
    let clean = VectorProjection::decode(clean).unwrap();
    match (&whole, vector_index(bytes)) {
        (Err(_), Err(_)) => {}
        (Ok(_), Err(e)) => {
            return Err(TestCaseError::fail(format!(
                "only the partial reader refused: {e:?}"
            )))
        }
        (Ok(v), Ok(index)) => {
            prop_assert_eq!(index.dims(), v.dims());
            for seq in seqs {
                let row = index.row(seq, reader(bytes)).unwrap();
                prop_assert_eq!(owned(v.get(seq)), row, "put_seq {}", seq);
            }
        }
        (Err(_), Ok(index)) => {
            for seq in seqs {
                match index.row(seq, reader(bytes)) {
                    Ok(_) if forged_meta => {}
                    Ok(row) => prop_assert_eq!(owned(clean.get(seq)), row, "put_seq {}", seq),
                    Err(RowError::Format(_)) => {}
                    Err(e) => prop_assert!(false, "put_seq {seq}: {e:?}"),
                }
            }
        }
    }
    Ok(())
}

fn vector_row() -> impl Strategy<Value = Option<Vec<f32>>> {
    prop_oneof![
        2 => Just(None),
        6 => proptest::collection::vec(-10f32..10.0, 3..=3).prop_map(Some),
        1 => proptest::collection::vec(-10f32..10.0, 0..5).prop_map(Some),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn field_rows_read_in_place_agree_with_the_whole_file_or_both_refuse(
        rows in proptest::collection::vec(field_row(), 0..40),
        granule in 1usize..80,
        mutation in proptest::option::of((any::<usize>(), 1u8..=255, any::<bool>())),
    ) {
        let (_, mut bytes) = field_file(&rows);
        if let Some((at, xor, fix_crc)) = mutation {
            mutate(&mut bytes, at, xor, fix_crc);
        }
        field_agrees(&bytes, granule, 99..103 + rows.len() as u64)?;
    }

    #[test]
    fn vector_rows_read_in_place_agree_with_the_whole_file_or_are_the_files_rows(
        rows in proptest::collection::vec(vector_row(), 0..40),
        dense in any::<bool>(),
        mutation in proptest::option::of((any::<usize>(), 1u8..=255, any::<bool>())),
    ) {
        let layout = if dense { VectorLayout::Dense } else { VectorLayout::Sparse };
        let clean = vector_file(&rows, layout);
        let mut bytes = clean.clone();
        if let Some((at, xor, reseal)) = mutation {
            let n = bytes.len();
            bytes[at % n] ^= xor;
            if reseal {
                reseal_vectors(&mut bytes);
            }
        }
        vector_agrees(&bytes, &clean, 99..103 + rows.len() as u64)?;
    }
}

#[test]
fn a_file_changed_after_its_index_was_verified_fails_the_row_read() {
    let rows: Vec<_> = (0..50)
        .map(|i| Some(Some(Value::Text(format!("value {i}")))))
        .collect();
    let (_, bytes) = field_file(&rows);
    let index = FieldIndex::verify(&bytes, 16).unwrap();
    // The data column is the body's tail, and every byte of it belongs to some row's value.
    let data_len: usize = (0..50).map(|i| format!("value {i}").len()).sum();
    let data = bytes.len() - 4 - data_len..bytes.len() - 4;
    for at in FileHeader::LEN..bytes.len() - 4 {
        let mut changed = bytes.clone();
        changed[at] ^= 0x40;
        let mut refused = false;
        for seq in 101..151 {
            match index.row(seq, reader(&changed)) {
                Err(RowError::Format(FormatError::Malformed(_))) => refused = true,
                // Bytes no row reads (the bitmap, the fixed fields) leave rows as verified.
                Ok(r) => assert_eq!(
                    format!("{:?}", r.map(|r| r.to_cbor())),
                    format!(
                        "{:?}",
                        index.row(seq, reader(&bytes)).unwrap().map(|r| r.to_cbor())
                    ),
                    "byte {at}: a row read returned changed content"
                ),
                Err(e) => panic!("byte {at}: {e:?}"),
            }
        }
        assert!(
            refused || !data.contains(&at),
            "data byte {at} changed unnoticed"
        );
    }
    let vectors = vector_file(
        &[Some(vec![1.0, 2.0]), None, Some(vec![3.0, 4.0])],
        VectorLayout::Dense,
    );
    let index = vector_index(&vectors).unwrap();
    let mut changed = vectors.clone();
    let n = changed.len();
    changed[n - 5] ^= 1;
    assert!(matches!(
        index.row(103, reader(&changed)),
        Err(RowError::Format(FormatError::BadCrc { .. }))
    ));
    // Bytes of other rows leave this one as written.
    changed = vectors.clone();
    changed[n - 13] ^= 1;
    assert!(VectorProjection::decode(&changed).is_err());
    assert_eq!(
        index.row(103, reader(&changed)).unwrap(),
        index.row(103, reader(&vectors)).unwrap()
    );
    assert_eq!(
        index.row(103, reader(&vectors)).unwrap(),
        Some(VectorRowBuf::Present(
            [3.0f32, 4.0].iter().flat_map(|f| f.to_le_bytes()).collect()
        ))
    );
}

#[test]
fn a_failed_read_is_reported_as_the_readers_error() {
    let (_, bytes) = field_file(&[Some(Some(Value::Bool(true)))]);
    let index = FieldIndex::verify(&bytes, 8).unwrap();
    let failing = |_: u64, _: &mut [u8]| Err::<(), _>("disk gone");
    assert!(matches!(
        index.row(101, failing),
        Err(RowError::Read("disk gone"))
    ));
    // An absent row reads nothing.
    assert!(index.row(102, failing).unwrap().is_none());
}

#[test]
fn a_zero_granule_is_refused() {
    let (_, bytes) = field_file(&[]);
    assert!(FieldIndex::verify(&bytes, 0).is_err());
}

/// Writes `patch` at body offset `at` and fixes the CRC: a forgery only the checks can refuse.
fn forge(bytes: &[u8], at: usize, patch: &[u8]) -> Vec<u8> {
    let mut b = bytes.to_vec();
    let at = FileHeader::LEN + at;
    b[at..at + patch.len()].copy_from_slice(patch);
    let n = b.len();
    let crc = crc32c::crc32c(&b[FileHeader::LEN..n - 4]);
    b[n - 4..].copy_from_slice(&crc.to_le_bytes());
    b
}

#[test]
fn forged_body_headers_bitmaps_and_row_ends_are_refused_as_the_whole_decoder_refuses() {
    let rows: Vec<_> = (0..6)
        .map(|i| Some(Some(Value::Integer(i.into()))))
        .collect();
    let (_, bytes) = field_file(&rows);
    // Body: field_id u16 | reserved u16 | last_seq u64 | first_put_seq u64 | row_count u32 |
    // value_count u32 | data_len u32 | present_len u32 | present | row_kinds | row_ends | ...
    let present_len = u32::from_le_bytes(bytes[FileHeader::LEN + 32..][..4].try_into().unwrap());
    let row_ends = 36 + present_len as usize + rows.len();
    let forgeries = [
        ("reserved bits", forge(&bytes, 2, &[1, 0])),
        ("row count", forge(&bytes, 20, &7u32.to_le_bytes())),
        (
            "data length past the body",
            forge(&bytes, 28, &u32::MAX.to_le_bytes()),
        ),
        (
            "first_put_seq below the range",
            forge(&bytes, 12, &1u64.to_le_bytes()),
        ),
        ("a bitmap byte", forge(&bytes, 36 + 2, &[0xff])),
        (
            "the last row's end past its column",
            forge(&bytes, row_ends + 4 * 5, &9u32.to_le_bytes()),
        ),
        (
            "a row end out of order",
            forge(&bytes, row_ends, &4u32.to_le_bytes()),
        ),
    ];
    for (what, forged) in forgeries {
        let whole = FieldProjection::decode(&forged).expect_err(what);
        assert!(
            matches!(
                whole,
                FormatError::Malformed(_) | FormatError::Truncated { .. }
            ),
            "{what}: {whole:?}"
        );
        assert_eq!(FieldIndex::verify(&forged, 16).err(), Some(whole), "{what}");
    }
    // Without the CRC fixed, both see the bad checksum.
    let mut torn = bytes.clone();
    torn[FileHeader::LEN + 21] ^= 1;
    let whole = FieldProjection::decode(&torn).unwrap_err();
    assert!(matches!(whole, FormatError::BadCrc { .. }));
    assert_eq!(FieldIndex::verify(&torn, 16).err(), Some(whole));

    let vectors = vector_file(
        &[Some(vec![1.0]), None, Some(vec![2.0])],
        VectorLayout::Sparse,
    );
    // Vector meta: field_id u16 | layout u8 | reserved u8 | dims u32 | last_seq u64 |
    // first_put_seq u64 | span u32 | present_len u32 | invalid_len u32 | present | invalid
    for (what, at, patch) in [
        ("layout", 2, &[9u8][..]),
        ("dims", 4, &2u32.to_le_bytes()[..]),
        ("span", 24, &1u32.to_le_bytes()[..]),
        ("a bitmap byte", 36 + 2, &[0xff][..]),
    ] {
        let mut forged = vectors.clone();
        forged[FileHeader::LEN + at..][..patch.len()].copy_from_slice(patch);
        reseal_vectors(&mut forged);
        let whole = VectorProjection::decode(&forged).expect_err(what);
        assert_eq!(
            vector_index(&forged).err(),
            Some(RowError::Format(whole)),
            "{what}"
        );
    }
    // Without the meta CRC fixed, both see the bad checksum.
    let mut torn = vectors.clone();
    torn[FileHeader::LEN + 5] ^= 1;
    let whole = VectorProjection::decode(&torn).unwrap_err();
    assert!(matches!(whole, FormatError::BadCrc { .. }));
    assert_eq!(vector_index(&torn).err(), Some(RowError::Format(whole)));
}

#[test]
fn put_seqs_outside_the_rows_read_nothing() {
    let (_, bytes) = field_file(&[Some(Some(Value::Bool(true)))]);
    let index = FieldIndex::verify(&bytes, 8).unwrap();
    let untouched = |_: u64, _: &mut [u8]| -> Result<(), &str> { panic!("read") };
    for seq in [0, 100, 102, 101 + (1 << 32), u64::MAX] {
        assert!(index.row(seq, untouched).unwrap().is_none(), "{seq}");
    }
    let vectors = vector_file(&[Some(vec![1.0])], VectorLayout::Dense);
    let index = vector_index(&vectors).unwrap();
    for seq in [0, 100, 102, 101 + (1 << 32), u64::MAX] {
        assert!(index.row(seq, untouched).unwrap().is_none(), "{seq}");
    }
}

//! Positioned row reads of field Projection files. A field index reads the header and the
//! meta only, checked against the meta's CRC as the whole-file decoder checks them; each row is
//! then read through slices of the columns' granules, each checked against its stored CRC.
mod common;
use ciborium::Value;
use common::reseal_projection;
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

fn field_file(rows: &[Option<Option<Value>>], granule: u32) -> (FieldProjection, Vec<u8>) {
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
    p.granule = granule;
    let bytes = p.encode().unwrap();
    (p, bytes)
}

fn index(bytes: &[u8]) -> FieldIndex {
    FieldIndex::read(bytes.len() as u64, reader(bytes)).unwrap()
}

/// Column offsets of a file from `field_file`.
fn columns_at(bytes: &[u8]) -> usize {
    let word = |at: usize| u32::from_le_bytes(bytes[64 + at..68 + at].try_into().unwrap()) as usize;
    let columns = 5 * (word(20) + word(24)) + word(28);
    104 + word(32) + 4 * columns.div_ceil(word(36)) + 4
}

/// The positioned reader against the whole-file decoder, on every put_seq around the file's
/// range. Each refuses the meta alike. When the whole file decodes, every row read returns its
/// row. Otherwise a row read returns `original`'s row or refuses, unless the file is `forged`
/// (CRCs recomputed over changed bytes), when it must only not panic.
fn field_agrees(
    bytes: &[u8],
    original: &FieldProjection,
    forged: bool,
    seqs: std::ops::Range<u64>,
) -> Result<(), TestCaseError> {
    let whole = FieldProjection::decode(bytes);
    let index = FieldIndex::read(bytes.len() as u64, reader(bytes));
    // The rows a Projection compaction counts (CC9), read from the meta alone.
    let counted = FieldProjection::put_seqs(bytes.len() as u64, reader(bytes));
    let index = match (index, &whole) {
        (Err(RowError::Format(e)), Err(w)) => {
            prop_assert_eq!(&e, w);
            prop_assert!(counted.is_err());
            return Ok(());
        }
        (Err(e), _) => {
            return Err(TestCaseError::fail(format!(
                "only the index refused: {e:?}"
            )))
        }
        (Ok(index), _) => index,
    };
    prop_assert_eq!(index.file_len(), bytes.len() as u64);
    let counted: Vec<u64> = counted.unwrap().collect();
    if let Ok(p) = &whole {
        prop_assert_eq!(&counted, &p.iter().map(|(s, _)| s).collect::<Vec<_>>());
    }
    for seq in seqs {
        let row = index.row(seq, reader(bytes));
        // Debug, so NaN bit patterns from a forgery compare equal.
        let got = row
            .as_ref()
            .map(|r| format!("{:?}", r.as_ref().map(|r| r.get())));
        match (&whole, got) {
            (Ok(p), got) => {
                prop_assert_eq!(Ok(format!("{:?}", p.get(seq))), got, "put_seq {}", seq)
            }
            (Err(_), Ok(got)) if !forged => {
                prop_assert_eq!(format!("{:?}", original.get(seq)), got, "put_seq {}", seq)
            }
            (Err(_), Ok(_)) => {}
            (Err(_), Err(RowError::Format(_))) => {}
            (Err(_), Err(e)) => return Err(TestCaseError::fail(format!("{e:?}"))),
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn field_rows_read_in_place_agree_with_the_whole_file_or_refuse(
        rows in proptest::collection::vec(field_row(), 0..40),
        granule in 1u32..80,
        mutation in proptest::option::of((any::<usize>(), 1u8..=255, any::<bool>())),
    ) {
        let (p, mut bytes) = field_file(&rows, granule);
        let mut forged = false;
        if let Some((at, xor, fix_crc)) = mutation {
            let n = bytes.len();
            bytes[at % n] ^= xor;
            forged = fix_crc && reseal_projection(&mut bytes);
        }
        field_agrees(&bytes, &p, forged, 99..103 + rows.len() as u64)?;
    }
}

#[test]
fn a_file_changed_after_its_index_was_read_fails_the_row_read() {
    let rows: Vec<_> = (0..50)
        .map(|i| Some(Some(Value::Text(format!("value {i}")))))
        .collect();
    let (_, bytes) = field_file(&rows, 16);
    let index = index(&bytes);
    // The data column is the file's tail, and every byte of it belongs to some row's value.
    let data_len: usize = (0..50).map(|i| format!("value {i}").len()).sum();
    let data = bytes.len() - data_len..bytes.len();
    for at in FileHeader::LEN..bytes.len() {
        let mut changed = bytes.clone();
        changed[at] ^= 0x40;
        let mut refused = false;
        for seq in 101..151 {
            match index.row(seq, reader(&changed)) {
                Err(RowError::Format(FormatError::BadCrc { .. })) => refused = true,
                // Bytes no row reads (the meta, read once) leave rows as they were.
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
}

/// One byte flipped in each region of the file, without fixing any CRC: the meta's regions
/// (file header, fixed fields, presence bitmap, granule CRC table, meta CRC) fail the index
/// read; a column byte fails exactly the row reads that touch its granule, and every other row
/// still reads its own content. The whole-file decoder refuses each.
#[test]
fn damage_in_each_region_fails_as_corrupt_and_never_returns_other_content() {
    let rows: Vec<_> = (0..40)
        .map(|i| Some(Some(Value::Text(format!("row {i:02}")))))
        .collect();
    let (p, bytes) = field_file(&rows, 32);
    let at = columns_at(&bytes);
    let present_len = u32::from_le_bytes(bytes[64 + 32..68 + 32].try_into().unwrap()) as usize;
    let meta = [
        ("file header", 10),
        ("fixed meta fields", 64 + 20),
        ("granule", 64 + 36),
        ("presence bitmap", 104 + 3),
        ("granule CRC table", 104 + present_len + 1),
        ("meta CRC", at - 2),
    ];
    for (what, i) in meta {
        let mut b = bytes.clone();
        b[i] ^= 0x08;
        assert!(FieldProjection::decode(&b).is_err(), "{what}");
        match FieldIndex::read(b.len() as u64, reader(&b)) {
            Err(RowError::Format(e)) => assert_eq!(Some(e), FieldProjection::decode(&b).err()),
            other => panic!("{what}: {:?}", other.map(|_| ())),
        }
        assert!(
            FieldProjection::put_seqs(b.len() as u64, reader(&b)).is_err(),
            "{what}"
        );
    }
    // The last data byte: the last row's value, in the last granule.
    let mut b = bytes.clone();
    *b.last_mut().unwrap() ^= 0x08;
    assert!(matches!(
        FieldProjection::decode(&b),
        Err(FormatError::BadCrc { .. })
    ));
    let index = index(&b);
    for seq in 101..141 {
        match index.row(seq, reader(&b)) {
            Ok(row) => assert_eq!(
                Some(row.unwrap().get()),
                p.get(seq),
                "put_seq {seq} read as other content"
            ),
            // The last 32-byte granule holds data of the last seven rows (6 bytes each) at most.
            Err(RowError::Format(FormatError::BadCrc { .. })) => {
                assert!(seq > 140 - 7, "put_seq {seq}: its granules are intact")
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(index.row(140, reader(&b)).is_err());
}

#[test]
fn a_failed_read_is_reported_as_the_readers_error() {
    let (_, bytes) = field_file(&[Some(Some(Value::Bool(true)))], 8);
    let failing = |_: u64, _: &mut [u8]| Err::<(), _>("disk gone");
    assert!(matches!(
        FieldIndex::read(bytes.len() as u64, failing),
        Err(RowError::Read("disk gone"))
    ));
    let index = index(&bytes);
    assert!(matches!(
        index.row(101, failing),
        Err(RowError::Read("disk gone"))
    ));
    // An absent row reads nothing.
    assert!(index.row(102, failing).unwrap().is_none());
}

#[test]
fn a_zero_granule_is_refused() {
    let (mut p, _) = field_file(&[], 1);
    p.granule = 0;
    assert!(matches!(p.encode(), Err(FormatError::Malformed(_))));
    // An empty Projection has no columns, so its meta's size does not depend on the granule.
    p.granule = 1;
    let mut b = p.encode().unwrap();
    b[64 + 36..64 + 40].copy_from_slice(&0u32.to_le_bytes());
    let n = b.len();
    let crc = crc32c::crc32c(&b[64..n - 4]);
    b[n - 4..].copy_from_slice(&crc.to_le_bytes());
    let whole = FieldProjection::decode(&b).unwrap_err();
    assert!(matches!(whole, FormatError::Malformed(_)), "{whole:?}");
    assert_eq!(
        FieldIndex::read(n as u64, reader(&b)).err(),
        Some(RowError::Format(whole))
    );
}

/// Writes `patch` at file offset `at` and recomputes the CRCs where the counts still describe
/// the file: a forgery only the checks behind them can refuse.
fn forge(bytes: &[u8], at: usize, patch: &[u8]) -> Vec<u8> {
    let mut b = bytes.to_vec();
    b[at..at + patch.len()].copy_from_slice(patch);
    reseal_projection(&mut b);
    b
}

#[test]
fn forged_meta_fields_and_bitmaps_are_refused_as_the_whole_decoder_refuses() {
    let rows: Vec<_> = (0..6)
        .map(|i| Some(Some(Value::Integer(i.into()))))
        .collect();
    let (_, bytes) = field_file(&rows, 16);
    // Meta: field_id u16 | reserved u16 | last_seq u64 | first_put_seq u64 | row_count u32 |
    // value_count u32 | data_len u32 | present_len u32 | granule u32 | present | ...
    let forgeries = [
        ("reserved bits", forge(&bytes, 64 + 2, &[1, 0])),
        ("row count", forge(&bytes, 64 + 20, &7u32.to_le_bytes())),
        (
            "data length past the file",
            forge(&bytes, 64 + 28, &u32::MAX.to_le_bytes()),
        ),
        (
            "first_put_seq below the range",
            forge(&bytes, 64 + 12, &1u64.to_le_bytes()),
        ),
        ("a bitmap byte", forge(&bytes, 104 + 2, &[0xff])),
    ];
    for (what, forged) in forgeries {
        let whole = FieldProjection::decode(&forged).expect_err(what);
        assert_eq!(
            FieldIndex::read(forged.len() as u64, reader(&forged)).err(),
            Some(RowError::Format(whole)),
            "{what}"
        );
    }
    // Without the CRC fixed, both see the bad checksum.
    let mut torn = bytes.clone();
    torn[FileHeader::LEN + 5] ^= 1; // last_seq: sizes nothing
    let whole = FieldProjection::decode(&torn).unwrap_err();
    assert!(matches!(whole, FormatError::BadCrc { .. }));
    assert_eq!(
        FieldIndex::read(torn.len() as u64, reader(&torn)).err(),
        Some(RowError::Format(whole))
    );
}

/// Forged columns behind valid CRCs: the whole-file decoder refuses the file, and a row read
/// refuses each row the forgery reaches, returning every other row as written.
#[test]
fn forged_row_ends_are_refused_by_the_rows_they_reach() {
    let rows: Vec<_> = (0..6)
        .map(|i| Some(Some(Value::Integer(i.into()))))
        .collect();
    let (p, bytes) = field_file(&rows, 16);
    let row_ends = columns_at(&bytes) + rows.len();
    for (what, at, end, reached) in [
        ("the last row's end past its column", 4 * 5, 9u32, 106..107),
        ("a row end out of order", 0, 4, 101..103),
    ] {
        let forged = forge(&bytes, row_ends + at, &end.to_le_bytes());
        assert!(
            matches!(
                FieldProjection::decode(&forged),
                Err(FormatError::Malformed(_))
            ),
            "{what}"
        );
        let index = index(&forged);
        for seq in 101..107 {
            match index.row(seq, reader(&forged)) {
                Err(RowError::Format(FormatError::Malformed(_))) if reached.contains(&seq) => {}
                Ok(row) if !reached.contains(&seq) => {
                    assert_eq!(Some(row.unwrap().get()), p.get(seq), "{what}: {seq}")
                }
                other => panic!("{what}: put_seq {seq}: {other:?}"),
            }
        }
    }
}

#[test]
fn put_seqs_outside_the_rows_read_nothing() {
    let (_, bytes) = field_file(&[Some(Some(Value::Bool(true)))], 8);
    let index = index(&bytes);
    let untouched = |_: u64, _: &mut [u8]| -> Result<(), &str> { panic!("read") };
    for seq in [0, 100, 102, 101 + (1 << 32), u64::MAX] {
        assert!(index.row(seq, untouched).unwrap().is_none(), "{seq}");
    }
}

/// A cold miss of a chunk-sized file reads the header, the meta (fixed fields, presence
/// bitmap, granule CRCs) and the row's granules, not the whole file as it did with one CRC
/// over the whole body.
#[test]
fn a_cold_row_read_of_a_multi_mib_file_reads_its_meta_and_the_rows_granules() {
    // The Engine's default `projection.read_granule_bytes`.
    const GRANULE: u32 = 4096;
    let rows: Vec<_> = (0..40_000)
        .map(|i| Some(Some(Value::Text(format!("{i:08} ").repeat(11)))))
        .collect();
    let (p, bytes) = field_file(&rows, GRANULE);
    let len = bytes.len();
    assert!(len > 4 << 20, "{len} bytes");
    let read = std::cell::Cell::new(0usize);
    let counting = |offset: u64, buf: &mut [u8]| {
        read.set(read.get() + buf.len());
        reader(&bytes)(offset, buf)
    };
    let index = FieldIndex::read(len as u64, counting).unwrap();
    let meta = read.get();
    assert_eq!(meta, columns_at(&bytes));
    for seq in [101, 20_101, 40_100] {
        read.set(0);
        let row = index.row(seq, counting).unwrap().unwrap();
        assert_eq!(Some(row.get()), p.get(seq));
        // Five columns, each at most two granules here.
        assert!(read.get() <= 10 * GRANULE as usize, "{}", read.get());
        eprintln!(
            "cold miss of put_seq {seq} in a {len}-byte file: {} bytes before (whole file + row), \
             {} after (meta {meta} + row {})",
            len + read.get(),
            meta + read.get(),
            read.get()
        );
    }
    assert!(meta < len / 100, "meta {meta} of {len}");
}

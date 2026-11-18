//! IVF files: the Codebook and a Segment's lists, with PQ codes and with the older SQ8 codes.
//! Golden fixtures pin every layout (F2); the rest are the decoders' refusals of corrupt and
//! forged files, SQ8's error bound, and PQ's encoding and ADC against brute force.
mod common;
use common::golden;
use proptest::prelude::*;
use thoth_format::limits::{MAX_IVF_LISTS, MAX_VECTOR_DIMS, MAX_VECTOR_ROWS};
use thoth_format::*;

fn collection_header() -> FileHeader {
    FileHeader {
        tenant_id: 0x11,
        collection_id: 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff,
        origin_shard_id: 0,
        pack_id: 0,
        first_seq: 0,
        block_codec: 0,
    }
}

fn segment_header() -> FileHeader {
    FileHeader {
        origin_shard_id: 3,
        first_seq: 1000,
        ..collection_header()
    }
}

fn sample_codebook() -> Codebook {
    Codebook::new(
        collection_header(),
        7,
        3,
        2,
        vec![0.0, 0.0, 10.0, 10.0],
        vec![-1.0, 0.0],
        vec![0.5, 0.25],
    )
    .unwrap()
}

/// The lists of `ivf_lists_presence.hex` (and of `ivf_lists.hex`, written before presences):
/// list 0 holds ordinals 0 and 4, list 1 none, list 2 ordinal 2.
fn sample_lists() -> Vec<u8> {
    let mut w = IvfListsWriter::new(
        segment_header(),
        7,
        2,
        0,
        EntryShape::Single,
        3,
        sample_codebook().crc(),
        9,
        3,
    )
    .unwrap();
    let mut out = w.header_bytes().to_vec();
    w.push(0, &[0, 0, 0, 0, 1, 2], &mut out).unwrap();
    w.push(0, &[4, 0, 0, 0, 3, 4], &mut out).unwrap();
    w.push(2, &[2, 0, 0, 0, 255, 0], &mut out).unwrap();
    out.extend_from_slice(&w.finish());
    out
}

/// Each list's `(ordinal, code)` entries.
type Lists = Vec<Vec<(u32, Vec<u8>)>>;

fn decode_lists(buf: &[u8]) -> Result<Lists, FormatError> {
    let d = IvfDirectory::decode_file(buf)?;
    Ok((0..d.footer.nlist)
        .map(|l| {
            let (offset, len) = d.list_span(l);
            let list = d
                .decode_list(l, &buf[offset as usize..offset as usize + len])
                .unwrap();
            list.entries().map(|(o, _, c)| (o, c.to_vec())).collect()
        })
        .collect())
}

#[test]
fn a_codebook_round_trips_golden_bytes() {
    let bytes = golden("codebook.hex");
    assert_eq!(sample_codebook().encode().unwrap(), bytes);
    let c = Codebook::decode(&bytes).unwrap();
    assert_eq!(c, sample_codebook());
    assert_eq!(
        (c.dims(), c.nlist(), c.version(), c.field_id()),
        (2, 2, 3, 7)
    );
    assert_eq!(c.metric(), Metric::L2);
    assert_eq!(c.centroid(1), &[10.0, 10.0]);
}

/// Drift baselines (ADR 0015) are flag bit 0 and two f32 after the codes, inside the CRC; a
/// Codebook without them keeps its bytes, and other flag bits or bad values are refused.
#[test]
fn a_codebook_with_drift_baselines_round_trips_golden_bytes() {
    let bytes = golden("codebook_baselines.hex");
    let with = sample_codebook().with_baselines(1.5, 0.25).unwrap();
    assert_eq!(with.encode().unwrap(), bytes);
    let c = Codebook::decode(&bytes).unwrap();
    assert_eq!(c, with);
    assert_eq!(c.baselines(), Some((1.5, 0.25)));
    assert_eq!(sample_codebook().baselines(), None);
    assert_ne!(c.crc(), sample_codebook().crc());
    for bad in [f32::NAN, -1.0, f32::INFINITY] {
        malformed(sample_codebook().with_baselines(bad, 0.0), "bad baseline");
    }
    let mut flags = bytes.clone();
    flags[FileHeader::LEN + 3] = 3;
    let crc_at = flags.len() - 4;
    let crc = crc32c::crc32c(&flags[FileHeader::LEN..crc_at]);
    flags[crc_at..].copy_from_slice(&crc.to_le_bytes());
    malformed(Codebook::decode(&flags), "reserved flag bit");
}

#[test]
fn ivf_lists_round_trip_golden_bytes_and_read_one_list_at_a_time() {
    let bytes = golden("ivf_lists_presence.hex");
    assert_eq!(sample_lists(), bytes);
    assert_eq!(
        decode_lists(&bytes).unwrap(),
        vec![
            vec![(0, vec![1, 2]), (4, vec![3, 4])],
            vec![],
            vec![(2, vec![255, 0])],
        ]
    );
    // A reader reads the footer, then the directory, then only the lists it probes.
    let footer = IvfFooter::decode(&bytes[bytes.len() - IvfFooter::LEN..]).unwrap();
    assert_eq!(
        footer,
        IvfFooter {
            field_id: 7,
            subquantizers: 0,
            dims: 2,
            entry_shape: EntryShape::Single,
            codebook_version: 3,
            codebook_crc: 0xfec4_89e5,
            rowset_id: 9,
            nlist: 3,
            entry_count: 3,
            presence: true,
        }
    );
    let tail = &bytes[bytes.len() - footer.directory_len() - IvfFooter::LEN..];
    let d = IvfDirectory::decode(&bytes[..FileHeader::LEN], tail, bytes.len() as u64).unwrap();
    assert_eq!(d.header, segment_header());
    let (offset, len) = d.list_span(2);
    assert_eq!((offset, len), (64 + 12, 6));
    let list = d
        .decode_list(2, &bytes[offset as usize..offset as usize + len])
        .unwrap();
    assert_eq!(
        list.entries().collect::<Vec<_>>(),
        vec![(2, 0, vec![255u8, 0])]
    );
    // The presence follows the last list: read on its own, or with the whole file.
    let present: roaring::RoaringBitmap = [0, 2, 4].into_iter().collect();
    assert_eq!(
        d.presence(),
        None,
        "a directory read alone holds no presence"
    );
    let (offset, len) = d.presence_span().unwrap();
    assert_eq!((offset, len), (64 + 18, 22));
    let read = d.decode_presence(&bytes[offset as usize..offset as usize + len]);
    assert_eq!(read.unwrap(), present);
    assert!(matches!(
        d.decode_presence(&bytes[offset as usize - 1..offset as usize + len - 1]),
        Err(FormatError::BadCrc { .. })
    ));
    let whole = IvfDirectory::decode_file(&bytes).unwrap();
    assert_eq!(whole.presence(), Some(&present));
}

/// A file written before presences (flags 0, `ivf_lists.hex`) reads as it did: the same lists,
/// no presence, so a search falls back to counting every match no probed list held.
#[test]
fn ivf_lists_written_before_presences_read_as_they_did() {
    let old = golden("ivf_lists.hex");
    assert_eq!(
        decode_lists(&old).unwrap(),
        decode_lists(&sample_lists()).unwrap()
    );
    let d = IvfDirectory::decode_file(&old).unwrap();
    assert!(!d.footer.presence);
    assert_eq!((d.presence(), d.presence_span()), (None, None));
    malformed(d.decode_presence(&[]), "no presence to decode");
    let new = IvfDirectory::decode_file(&sample_lists()).unwrap();
    for l in 0..3 {
        assert_eq!(d.list_span(l), new.list_span(l));
    }
}

/// A presence must name exactly the ordinals the lists hold, in canonical form, under its CRC.
#[test]
fn a_presence_disagreeing_with_the_lists_is_malformed() {
    let good = golden("ivf_lists_presence.hex");
    let at = 64 + 18;
    let with = |bitmap: &[u8]| {
        let n = good.len();
        let mut b = good[..at].to_vec();
        b.extend_from_slice(bitmap);
        b.extend_from_slice(&good[at + 22..n - IvfFooter::LEN - 8]);
        b.extend_from_slice(&(bitmap.len() as u32).to_le_bytes());
        b.extend_from_slice(&crc32c::crc32c(bitmap).to_le_bytes());
        b.extend_from_slice(&good[n - IvfFooter::LEN..]);
        let n = b.len();
        let crc = crc32c::crc32c(&b[n - IvfFooter::LEN - 32..n - 8]);
        b[n - 8..n - 4].copy_from_slice(&crc.to_le_bytes());
        b
    };
    let bitmap = |ordinals: &[u32]| {
        let mut out = Vec::new();
        let b: roaring::RoaringBitmap = ordinals.iter().copied().collect();
        b.serialize_into(&mut out).unwrap();
        out
    };
    assert_eq!(with(&bitmap(&[0, 2, 4])), good, "the forgery helper");
    malformed(
        IvfDirectory::decode_file(&with(&bitmap(&[0, 4]))),
        "an ordinal missing",
    );
    malformed(
        IvfDirectory::decode_file(&with(&bitmap(&[0, 2, 3, 4]))),
        "an ordinal added",
    );
    malformed(IvfDirectory::decode_file(&with(&[1, 2, 3])), "not a bitmap");
    let mut trailing = bitmap(&[0, 2, 4]);
    trailing.push(0);
    malformed(
        IvfDirectory::decode_file(&with(&trailing)),
        "trailing bytes",
    );
}

/// Multi entries key `(ordinal, row)`: a document's rows may share a list or not, and a list's
/// keys strictly increase. Single-entry files keep their bytes (`ivf_lists.hex`).
#[test]
fn multi_entry_lists_round_trip_golden_bytes_and_keep_rows_apart() {
    let mut w = IvfListsWriter::new(
        segment_header(),
        7,
        2,
        0,
        EntryShape::Multi,
        3,
        sample_codebook().crc(),
        9,
        3,
    )
    .unwrap();
    let entry = |o: u32, r: u16, c: [u8; 2]| {
        let mut e = Vec::new();
        EntryShape::Multi.push_key(&mut e, o, r);
        e.extend_from_slice(&c);
        e
    };
    let mut out = w.header_bytes().to_vec();
    let list0 = [entry(0, 0, [1, 2]), entry(0, 2, [3, 4])].concat();
    malformed(
        w.push(
            0,
            &[entry(0, 2, [3, 4]), entry(0, 0, [1, 2])].concat(),
            &mut Vec::new(),
        ),
        "rows of one ordinal out of order",
    );
    malformed(
        w.push(
            0,
            &entry(0, MAX_VECTOR_ROWS as u16, [0, 0]),
            &mut Vec::new(),
        ),
        "a row beyond MAX_VECTOR_ROWS",
    );
    w.push(0, &list0, &mut out).unwrap();
    malformed(
        w.push(0, &entry(0, 2, [3, 4]), &mut Vec::new()),
        "a repeated (ordinal, row)",
    );
    w.push(
        2,
        &[entry(0, 1, [255, 0]), entry(2, 0, [5, 6])].concat(),
        &mut out,
    )
    .unwrap();
    out.extend_from_slice(&w.finish());
    // The fixture predates presences: the writer's output is the same lists, its presence the
    // documents with a row.
    let new = IvfDirectory::decode_file(&out).unwrap();
    assert_eq!(new.presence(), Some(&[0, 2].into_iter().collect()));
    let bytes = golden("ivf_lists_multi.hex");
    assert_eq!(out[..FileHeader::LEN + 32], bytes[..FileHeader::LEN + 32]);
    let d = IvfDirectory::decode_file(&bytes).unwrap();
    assert_eq!(d.list_span(2), new.list_span(2));
    assert_eq!(
        (
            d.footer.entry_shape,
            d.footer.entry_len(),
            d.footer.entry_count
        ),
        (EntryShape::Multi, 8, 4)
    );
    let entries: Vec<Vec<(u32, u16, Vec<u8>)>> = (0..3)
        .map(|l| {
            let (offset, len) = d.list_span(l);
            let list = d
                .decode_list(l, &bytes[offset as usize..offset as usize + len])
                .unwrap();
            list.entries().map(|(o, r, c)| (o, r, c.to_vec())).collect()
        })
        .collect();
    assert_eq!(
        entries,
        vec![
            vec![(0, 0, vec![1, 2]), (0, 2, vec![3, 4])],
            vec![],
            vec![(0, 1, vec![255, 0]), (2, 0, vec![5, 6])],
        ]
    );
}

#[test]
fn every_bit_flip_and_truncation_of_either_file_is_refused() {
    for (codebook, lists) in [
        ("codebook.hex", "ivf_lists.hex"),
        ("codebook_pq.hex", "ivf_lists_pq.hex"),
        ("codebook.hex", "ivf_lists_multi.hex"),
        ("codebook.hex", "ivf_lists_presence.hex"),
    ] {
        refuses_every_flip_and_truncation(golden(codebook), golden(lists));
    }
}

fn refuses_every_flip_and_truncation(codebook: Vec<u8>, lists: Vec<u8>) {
    for i in 0..codebook.len() {
        let mut b = codebook.clone();
        b[i] ^= 0x01;
        assert!(Codebook::decode(&b).is_err(), "codebook flip at {i}");
    }
    for len in 0..codebook.len() {
        assert!(
            Codebook::decode(&codebook[..len]).is_err(),
            "codebook prefix {len}"
        );
    }
    for i in 0..lists.len() {
        let mut b = lists.clone();
        b[i] ^= 0x01;
        assert!(IvfDirectory::decode_file(&b).is_err(), "lists flip at {i}");
    }
    for len in 0..lists.len() {
        assert!(
            IvfDirectory::decode_file(&lists[..len]).is_err(),
            "lists prefix {len}"
        );
    }
}

type Patches<'a> = &'a [(usize, &'a [u8])];

/// Recomputes the codebook's body CRC after patching, so the content checks are reached.
fn forged_codebook(patches: &[(usize, &[u8])]) -> Vec<u8> {
    let mut b = golden("codebook.hex");
    for (at, bytes) in patches {
        b[*at..*at + bytes.len()].copy_from_slice(bytes);
    }
    let crc_at = b.len() - 4;
    let crc = crc32c::crc32c(&b[FileHeader::LEN..crc_at]);
    b[crc_at..].copy_from_slice(&crc.to_le_bytes());
    b
}

fn malformed<T: std::fmt::Debug>(r: Result<T, FormatError>, what: &str) {
    match r {
        Err(FormatError::Malformed(_)) => {}
        other => panic!("{what}: {other:?}"),
    }
}

#[test]
fn a_checksummed_codebook_with_impossible_content_is_malformed() {
    // Body offsets: metric 66, reserved 67, dims 68, version 72, nlist 80, subquantizers 84,
    // centroids 88, sq_min 104, sq_step 112.
    let nan = f32::NAN.to_le_bytes();
    let cases: &[(&str, Patches)] = &[
        ("an unknown metric", &[(66, &[4])]),
        ("metric 0", &[(66, &[0])]),
        ("a reserved byte set", &[(67, &[1])]),
        (
            "one subquantizer: PQ codes of another length",
            &[(84, &[1])],
        ),
        ("more subquantizers than dims", &[(84, &[3])]),
        ("version 0", &[(72, &[0])]),
        ("dims 0", &[(68, &[0])]),
        ("no lists", &[(80, &[0])]),
        ("a NaN centroid", &[(88, &nan)]),
        ("a negative step", &[(112, &(-0.5f32).to_le_bytes())]),
        ("an infinite step", &[(112, &f32::INFINITY.to_le_bytes())]),
        ("fewer floats than nlist × dims", &[(80, &[3])]),
        ("more floats than nlist × dims", &[(80, &[1])]),
    ];
    for (what, patches) in cases {
        malformed(Codebook::decode(&forged_codebook(patches)), what);
    }
    // Limits are refused before any allocation: the body is far shorter than claimed.
    malformed(
        Codebook::decode(&forged_codebook(&[(
            68,
            &(MAX_VECTOR_DIMS as u32 + 1).to_le_bytes(),
        )])),
        "dims over the limit",
    );
    malformed(
        Codebook::decode(&forged_codebook(&[(
            80,
            &(MAX_IVF_LISTS as u32 + 1).to_le_bytes(),
        )])),
        "lists over the limit",
    );
    malformed(
        Codebook::decode(&forged_codebook(&[(80, &u32::MAX.to_le_bytes())])),
        "a list count no file holds",
    );
    // A Codebook belongs to the Collection, and is immutable once built: its CRC names it.
    let shard_owned = Codebook::new(
        segment_header(),
        7,
        3,
        2,
        vec![0.0; 4],
        vec![0.0; 2],
        vec![1.0; 2],
    );
    malformed(shard_owned, "a Shard-owned codebook");
    let c = sample_codebook();
    assert_eq!(
        Codebook::decode(&c.encode().unwrap()).unwrap().crc(),
        c.crc()
    );
}

#[test]
fn the_codebook_constructor_refuses_what_the_decoder_refuses() {
    let h = collection_header();
    let new = |dims, centroids: Vec<f32>, min: Vec<f32>, step: Vec<f32>| {
        Codebook::new(h, 1, 1, dims, centroids, min, step)
    };
    malformed(
        new(2, vec![0.0; 3], vec![0.0; 2], vec![1.0; 2]),
        "a partial centroid",
    );
    malformed(new(2, vec![], vec![0.0; 2], vec![1.0; 2]), "no centroid");
    malformed(
        new(2, vec![0.0; 2], vec![0.0; 1], vec![1.0; 2]),
        "short sq_min",
    );
    malformed(new(0, vec![], vec![], vec![]), "dims 0");
    malformed(
        Codebook::new(h, 1, 0, 1, vec![0.0], vec![0.0], vec![1.0]),
        "version 0",
    );
    malformed(
        new(1, vec![0.0], vec![f32::MAX], vec![f32::MAX]),
        "an SQ8 range that overflows",
    );
}

/// Recomputes the IVF directory-and-footer CRC after patching.
fn forged_lists(patch: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut b = golden("ivf_lists.hex");
    patch(&mut b);
    let n = b.len();
    let footer = IvfFooter::decode(&b[n - IvfFooter::LEN..]);
    let dir = footer.map_or(24, |f| f.directory_len());
    let crc = crc32c::crc32c(&b[n - IvfFooter::LEN - dir..n - 8]);
    b[n - 8..n - 4].copy_from_slice(&crc.to_le_bytes());
    b
}

#[test]
fn a_checksummed_ivf_file_with_impossible_content_is_malformed() {
    let n = golden("ivf_lists.hex").len();
    let (dir, footer) = (n - IvfFooter::LEN - 24, n - IvfFooter::LEN);
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "list ends going back",
            forged_lists(|b| b[dir + 8..dir + 12].copy_from_slice(&1u32.to_le_bytes())),
        ),
        (
            "ends disagreeing with the entry count",
            forged_lists(|b| b[footer + 32..footer + 36].copy_from_slice(&2u32.to_le_bytes())),
        ),
        (
            "one subquantizer: entries of another length",
            forged_lists(|b| b[footer + 2] = 1),
        ),
        (
            "more subquantizers than dims",
            forged_lists(|b| b[footer + 2] = 3),
        ),
        (
            "codebook version 0",
            forged_lists(|b| b[footer + 8..footer + 16].copy_from_slice(&0u64.to_le_bytes())),
        ),
        (
            "dims over the limit",
            forged_lists(|b| {
                b[footer + 4..footer + 8]
                    .copy_from_slice(&(MAX_VECTOR_DIMS as u32 + 1).to_le_bytes())
            }),
        ),
        (
            "more entries than a Rowset holds",
            forged_lists(|b| b[footer + 32..footer + 36].copy_from_slice(&u32::MAX.to_le_bytes())),
        ),
        (
            "multi entries: entries of another length",
            forged_lists(|b| b[footer + 6] = 1),
        ),
        (
            "an unknown entry shape",
            forged_lists(|b| b[footer + 6] = 2),
        ),
        (
            "reserved footer bits set",
            forged_lists(|b| b[footer + 7] = 2),
        ),
        (
            "a length the directory does not describe",
            forged_lists(|b| b[footer + 4..footer + 8].copy_from_slice(&3u32.to_le_bytes())),
        ),
    ];
    for (what, b) in cases {
        malformed(IvfDirectory::decode_file(&b), what);
    }
    // More lists than the limit is refused from the footer alone, before reading a directory.
    let b = forged_lists(|b| {
        b[footer + 20..footer + 24].copy_from_slice(&(MAX_IVF_LISTS as u32 + 1).to_le_bytes())
    });
    malformed(
        IvfFooter::decode(&b[n - IvfFooter::LEN..]),
        "lists over the limit",
    );
    // Ordinals out of order inside a list, under a recomputed list CRC.
    let mut b = golden("ivf_lists.hex");
    b[64..68].copy_from_slice(&5u32.to_le_bytes());
    let crc = crc32c::crc32c(&b[64..76]);
    b[dir + 4..dir + 8].copy_from_slice(&crc.to_le_bytes());
    let b = forged_lists(|x| *x = b);
    malformed(IvfDirectory::decode_file(&b), "ordinals not increasing");
    // A list read from the wrong place fails its CRC, never decodes as another list.
    let good = golden("ivf_lists.hex");
    let d = IvfDirectory::decode_file(&good).unwrap();
    assert!(matches!(
        d.decode_list(2, &good[64..70]),
        Err(FormatError::BadCrc { .. })
    ));
    assert!(d.decode_list(0, &good[64..70]).is_err(), "a short read");
    malformed(d.decode_list(3, &[]), "no such list");
}

#[test]
fn the_ivf_writer_refuses_what_the_decoder_refuses_and_leaves_its_output_alone() {
    let mut w = IvfListsWriter::new(
        segment_header(),
        7,
        2,
        0,
        EntryShape::Single,
        3,
        sample_codebook().crc(),
        9,
        3,
    )
    .unwrap();
    let mut out = Vec::new();
    w.push(1, &[5, 0, 0, 0, 1, 1], &mut out).unwrap();
    let before = out.clone();
    malformed(
        w.push(0, &[6, 0, 0, 0, 1, 1], &mut out),
        "a list going back",
    );
    malformed(
        w.push(1, &[5, 0, 0, 0, 1, 1], &mut out),
        "a repeated ordinal",
    );
    malformed(
        w.push(1, &[7, 0, 0, 0, 1, 1, 6, 0, 0, 0, 1, 1], &mut out),
        "ordinals out of order in one piece",
    );
    malformed(w.push(2, &[1, 0, 0, 0, 1], &mut out), "a partial entry");
    malformed(w.push(3, &[], &mut out), "a list past the count");
    assert_eq!(out, before);
    w.push(1, &[6, 0, 0, 0, 2, 2], &mut out).unwrap();
    for (dims, nlist, version) in [
        (0, 1, 1),
        (2, 0, 1),
        (2, 1, 0),
        (2, MAX_IVF_LISTS as u32 + 1, 1),
    ] {
        malformed(
            IvfListsWriter::new(
                segment_header(),
                7,
                dims,
                0,
                EntryShape::Single,
                version,
                0,
                9,
                nlist,
            ),
            "bad writer parameters",
        );
    }
    let mut pack = segment_header();
    pack.pack_id = 1;
    malformed(
        IvfListsWriter::new(pack, 7, 2, 0, EntryShape::Single, 1, 0, 9, 1),
        "a Pack-like header",
    );
    malformed(
        IvfListsWriter::new(segment_header(), 7, 2, 3, EntryShape::Single, 1, 0, 9, 1),
        "more subquantizers than dims",
    );
}

fn floats(n: usize) -> impl Strategy<Value = Vec<f32>> {
    proptest::collection::vec(-100.0f32..100.0, n)
}

proptest! {
    /// SQ8 reproduces a value inside the trained range to within half a step, clamps one
    /// outside it to the range's nearest end, and the code distance is the distance to the
    /// dequantized vector.
    #[test]
    fn sq8_error_is_at_most_half_a_step_inside_the_range(
        (min, step, v, q) in (1usize..70).prop_flat_map(|d| (
            floats(d),
            proptest::collection::vec(0.0f32..2.0, d),
            proptest::collection::vec(-0.2f32..1.2, d),
            floats(d),
        )),
    ) {
        let dims = min.len();
        let c = Codebook::new(
            collection_header(), 1, 1, dims as u32, vec![0.0; dims], min.clone(), step.clone(),
        ).unwrap();
        // `v` as a fraction of each dimension's range, a little beyond it on both sides.
        let x: Vec<f32> = (0..dims).map(|d| min[d] + v[d] * 255.0 * step[d]).collect();
        let mut code = Vec::new();
        c.quantize(&x, &mut code);
        prop_assert_eq!(code.len(), dims);
        let back = c.dequantize(&code);
        for d in 0..dims {
            let hi = min[d] + 255.0 * step[d];
            let clamped = x[d].clamp(min[d], hi);
            // f32 rounding of the range ends adds a few ulps.
            let slack = 1e-4 * (1.0 + min[d].abs() + hi.abs());
            prop_assert!((back[d] - clamped).abs() <= step[d] / 2.0 + slack,
                "dim {}: x {} back {} step {}", d, x[d], back[d], step[d]);
            prop_assert!(back[d] >= min[d] - slack && back[d] <= hi + slack);
        }
        let exact = l2_squared(&q, &back);
        prop_assert!((c.code_distance(&q, &code) - exact).abs() <= 1e-3 * (1.0 + exact));
    }

    #[test]
    fn ivf_writer_output_always_decodes_to_what_was_pushed(
        dims in 1u32..4,
        pq in any::<bool>(),
        nlist in 1u32..6,
        entries in proptest::collection::btree_map(0u32..1000, (0u32..6, any::<u8>()), 0..120),
    ) {
        // SQ8 codes of `dims` bytes, or PQ codes of `dims` nibbles in blocks of 32.
        let m = if pq { dims as u16 } else { 0 };
        let len = if pq { code_len(dims as usize) } else { dims as usize };
        let mut lists = vec![Vec::new(); nlist as usize];
        for (o, (l, b)) in &entries {
            let mut code = vec![*b; len];
            if pq && dims % 2 == 1 {
                code[len - 1] &= 15;
            }
            lists[(*l % nlist) as usize].push((*o, code));
        }
        let mut w = IvfListsWriter::new(segment_header(), 1, dims, m, EntryShape::Single, 1, 0, 1, nlist).unwrap();
        let mut out = w.header_bytes().to_vec();
        for (l, list) in lists.iter().enumerate() {
            // In pieces of up to two entries.
            for piece in list.chunks(2) {
                let bytes: Vec<u8> = piece.iter()
                    .flat_map(|(o, c)| o.to_le_bytes().into_iter().chain(c.iter().copied()))
                    .collect();
                w.push(l as u32, &bytes, &mut out).unwrap();
            }
        }
        out.extend_from_slice(&w.finish());
        prop_assert_eq!(decode_lists(&out).unwrap(), lists);
    }

    #[test]
    fn decoding_arbitrary_bytes_never_panics(
        bytes in proptest::collection::vec(any::<u8>(), 0..400),
        flip in any::<prop::sample::Index>(),
    ) {
        let _ = Codebook::decode(&bytes);
        let _ = IvfDirectory::decode_file(&bytes);
        let _ = IvfFooter::decode(&bytes);
        let _ = IvfDirectory::decode(&bytes, &bytes, bytes.len() as u64);
        // And valid files with one byte changed, CRCs fixed up, reach the content checks.
        let mut lists = golden("ivf_lists.hex");
        let i = flip.index(lists.len() - 8);
        lists[i] = bytes.first().copied().unwrap_or(0xff);
        let n = lists.len();
        let crc = crc32c::crc32c(&lists[n - 24 - IvfFooter::LEN..n - 8]);
        lists[n - 8..n - 4].copy_from_slice(&crc.to_le_bytes());
        if let Ok(d) = IvfDirectory::decode_file(&lists) {
            for l in 0..d.footer.nlist {
                let (offset, len) = d.list_span(l);
                let _ = d.decode_list(l, &lists[offset as usize..offset as usize + len]);
            }
        }
        let mut cb = golden("codebook.hex");
        let i = flip.index(cb.len() - 4).max(FileHeader::LEN);
        cb[i] = bytes.first().copied().unwrap_or(0xff);
        let crc_at = cb.len() - 4;
        let crc = crc32c::crc32c(&cb[FileHeader::LEN..crc_at]);
        cb[crc_at..].copy_from_slice(&crc.to_le_bytes());
        if let Ok(c) = Codebook::decode(&cb) {
            let mut code = Vec::new();
            c.quantize(&[1.0, 2.0], &mut code);
            let _ = (c.assign(&[1.0, 2.0]), c.code_distance(&[1.0, 2.0], &code));
        }
    }
}

/// Recomputes every list CRC (by the possibly forged directory, where its spans fit) and the
/// footer CRC, so forged content reaches the content checks behind them.
fn fix_crcs(buf: &mut [u8]) {
    let n = buf.len();
    if n < FileHeader::LEN + IvfFooter::LEN {
        return;
    }
    let f = &buf[n - IvfFooter::LEN..];
    let dims = u32::from_le_bytes(f[4..8].try_into().unwrap()) as usize;
    let nlist = u32::from_le_bytes(f[20..24].try_into().unwrap()) as usize;
    let Some(dir_at) = (n - IvfFooter::LEN)
        .checked_sub(8 * nlist)
        .filter(|&d| d >= FileHeader::LEN)
    else {
        return;
    };
    let mut start = 0usize;
    for l in 0..nlist {
        let at = dir_at + 8 * l;
        let end = u32::from_le_bytes(buf[at..at + 4].try_into().unwrap()) as usize;
        let (a, b) = (
            FileHeader::LEN + start.saturating_mul(4 + dims),
            FileHeader::LEN + end.saturating_mul(4 + dims),
        );
        if a <= b && b <= dir_at {
            let crc = crc32c::crc32c(&buf[a..b]);
            buf[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
        }
        start = end;
    }
    let crc = crc32c::crc32c(&buf[dir_at..n - 8]);
    buf[n - 8..n - 4].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn ties_assign_to_the_lowest_list() {
    let c = Codebook::new(
        collection_header(),
        1,
        1,
        1,
        vec![2.0, 0.0, 2.0],
        vec![0.0],
        vec![1.0],
    )
    .unwrap();
    // Lists 0 and 2 are equally near 2.0.
    assert_eq!(c.assign(&[2.0]), 0);
    assert_eq!(c.nearest_lists(&[2.0], 3), vec![0, 2, 1]);
}

#[test]
fn an_sq8_range_spanning_most_of_f32_is_accepted_and_decodes_within_range() {
    // -3e38..3e38 overflows f32 as max - min, but each value it stands for is finite.
    let step = (6e38f64 / 255.0) as f32;
    let c = Codebook::new(
        collection_header(),
        1,
        1,
        1,
        vec![0.0],
        vec![-3e38],
        vec![step],
    )
    .unwrap();
    let mut code = Vec::new();
    c.quantize(&[3e38], &mut code);
    let back = c.dequantize(&code)[0];
    assert!(back.is_finite() && (back - 3e38).abs() <= step);
    assert_eq!(Codebook::decode(&c.encode().unwrap()).unwrap(), c);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_000))]
    /// Forged lists files, every CRC fixed up, are refused or decode with ordered lists.
    #[test]
    fn forged_lists_with_fixed_crcs_never_panic_and_keep_lists_ordered(
        dims in 1u32..4,
        nlist in 1u32..6,
        entries in proptest::collection::btree_map(0u32..50, (0u32..6, any::<u8>()), 0..20),
        patches in proptest::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..4),
    ) {
        let mut lists = vec![Vec::new(); nlist as usize];
        for (o, (l, b)) in &entries {
            lists[(*l % nlist) as usize].push((*o, vec![*b; dims as usize]));
        }
        let mut w = IvfListsWriter::new(segment_header(), 1, dims, 0, EntryShape::Single, 1, 0, 1, nlist).unwrap();
        let mut out = w.header_bytes().to_vec();
        for (l, list) in lists.iter().enumerate() {
            let bytes: Vec<u8> = list.iter()
                .flat_map(|(o, c)| o.to_le_bytes().into_iter().chain(c.iter().copied()))
                .collect();
            w.push(l as u32, &bytes, &mut out).unwrap();
        }
        out.extend_from_slice(&w.finish());
        for (i, b) in &patches {
            let at = FileHeader::LEN + i.index(out.len() - FileHeader::LEN);
            out[at] = *b;
        }
        fix_crcs(&mut out);
        if let Ok(d) = IvfDirectory::decode_file(&out) {
            for l in 0..d.footer.nlist {
                let (offset, len) = d.list_span(l);
                let list = d.decode_list(l, &out[offset as usize..offset as usize + len]).unwrap();
                let o: Vec<(u32, u16)> = list.entries().map(|(o, r, _)| (o, r)).collect();
                prop_assert!(o.windows(2).all(|w| w[0] < w[1]));
            }
        }
    }

    /// Forged Codebooks, CRC fixed up, are refused or decode to a Codebook that probes,
    /// quantizes and re-encodes to itself.
    #[test]
    fn forged_codebooks_with_a_fixed_crc_never_panic_and_round_trip(
        fixture in prop_oneof![Just("codebook.hex"), Just("codebook_pq.hex")],
        patches in proptest::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..6),
        q in proptest::collection::vec(-1e30f32..1e30, 2),
    ) {
        let mut cb = golden(fixture);
        for (i, b) in &patches {
            let at = FileHeader::LEN + i.index(cb.len() - 4 - FileHeader::LEN);
            cb[at] = *b;
        }
        let crc_at = cb.len() - 4;
        let crc = crc32c::crc32c(&cb[FileHeader::LEN..crc_at]);
        cb[crc_at..].copy_from_slice(&crc.to_le_bytes());
        if let Ok(c) = Codebook::decode(&cb) {
            prop_assert_eq!(c.crc(), crc);
            let q: Vec<f32> = q.iter().copied().cycle().take(c.dims() as usize).collect();
            let mut code = Vec::new();
            c.quantize(&q, &mut code);
            let _ = (c.assign(&q), c.nearest_lists(&q, 100), c.code_distance(&q, &code));
            prop_assert_eq!(Codebook::decode(&c.encode().unwrap()).unwrap(), c);
        }
    }
}

#[test]
fn codebooks_of_each_metric_round_trip_golden_bytes() {
    for (fixture, metric, id) in [
        ("codebook.hex", Metric::L2, 1),
        ("codebook_inner_product.hex", Metric::InnerProduct, 2),
        ("codebook_cosine.hex", Metric::Cosine, 3),
    ] {
        let bytes = golden(fixture);
        assert_eq!(bytes[66], id, "{fixture}: the metric byte");
        let c = sample_codebook().with_metric(metric);
        assert_eq!(c.encode().unwrap(), bytes, "{fixture}");
        let back = Codebook::decode(&bytes).unwrap();
        assert_eq!((back.metric(), back.crc()), (metric, c.crc()), "{fixture}");
        assert_eq!(Metric::from_id(id), Some(metric));
    }
    assert_ne!(
        sample_codebook().crc(),
        sample_codebook().with_metric(Metric::Cosine).crc(),
        "the metric is part of the Codebook's identity"
    );
    assert_eq!(Metric::from_id(0), None);
    assert_eq!(Metric::from_id(4), None);
}

#[test]
fn each_metric_prepares_and_measures_vectors_smaller_nearer() {
    let (q, near, far) = ([1.0f32, 0.0], [2.0f32, 0.1], [-1.0f32, 0.0]);
    for m in [Metric::L2, Metric::InnerProduct, Metric::Cosine] {
        let p = |v: &[f32]| m.prepare(v).unwrap().into_owned();
        let (q, near, far) = (p(&q), p(&near), p(&far));
        assert!(m.distance(&q, &near) < m.distance(&q, &far), "{m:?}");
    }
    assert_eq!(Metric::L2.distance(&[1.0, 2.0], &[3.0, 2.0]), 4.0);
    assert_eq!(
        Metric::InnerProduct.distance(&[1.0, 2.0], &[3.0, 2.0]),
        -7.0
    );
    // Cosine compares directions: a vector and its multiple are at distance 0.
    let c = Metric::Cosine;
    let (a, b) = (
        c.prepare(&[3.0, 4.0]).unwrap(),
        c.prepare(&[30.0, 40.0]).unwrap(),
    );
    assert!(c.distance(&a, &b).abs() < 1e-6);
    assert_eq!(&a[..], &[0.6, 0.8]);
    // A zero, overflowing or non-finite vector cannot be prepared.
    assert!(c.prepare(&[0.0, 0.0]).is_none());
    assert!(
        c.prepare(&[f32::MAX, f32::MAX]).is_some(),
        "the norm is taken in f64"
    );
    for m in [Metric::L2, Metric::InnerProduct, Metric::Cosine] {
        assert!(m.prepare(&[1.0, f32::NAN]).is_none(), "{m:?}");
    }
    assert!(Metric::L2.prepare(&[0.0, 0.0]).is_some());
    assert!(Metric::InnerProduct.prepare(&[0.0, 0.0]).is_some());
}

proptest! {
    /// Under every metric the code distance is the metric's distance to the dequantized
    /// vector, and lists are assigned by the metric.
    #[test]
    fn code_distance_and_assignment_follow_the_metric(
        m in prop_oneof![Just(Metric::L2), Just(Metric::InnerProduct), Just(Metric::Cosine)],
        v in proptest::collection::vec(-1.0f32..1.0, 4),
        q in proptest::collection::vec(-1.0f32..1.0, 4),
        centroids in proptest::collection::vec(-1.0f32..1.0, 12),
    ) {
        let c = Codebook::new(
            collection_header(), 1, 1, 4, centroids, vec![-1.0; 4], vec![2.0 / 255.0; 4],
        ).unwrap().with_metric(m);
        prop_assume!(m.prepare(&v).is_some() && m.prepare(&q).is_some());
        let (v, q) = (m.prepare(&v).unwrap(), m.prepare(&q).unwrap());
        let mut code = Vec::new();
        c.quantize(&v, &mut code);
        let exact = m.distance(&q, &c.dequantize(&code));
        prop_assert!((c.code_distance(&q, &code) - exact).abs() <= 1e-4 * (1.0 + exact.abs()));
        let argmin = |f: &dyn Fn(u32) -> f32| (0..c.nlist())
            .map(f)
            .enumerate()
            .min_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)))
            .unwrap()
            .0 as u32;
        let by_metric = |x: &[f32], l: u32| match m {
            Metric::InnerProduct => -c.centroid(l).iter().zip(x).map(|(a, b)| a * b).sum::<f32>(),
            _ => l2_squared(x, c.centroid(l)),
        };
        prop_assert_eq!(c.nearest_lists(&q, 1)[0], argmin(&|l| by_metric(&q, l)));
        let best = (0..c.nlist())
            .map(|l| by_metric(&v, l))
            .enumerate()
            .min_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)))
            .unwrap()
            .0 as u32;
        prop_assert_eq!(c.assign(&v), best);
    }
}

#[test]
fn inner_product_ties_at_zero_do_not_depend_on_the_sign_of_zero() {
    let ip = Metric::InnerProduct;
    // -1 × 0.0 sums to -0.0; -1 × -0.0 to 0.0: both are a zero product.
    let (a, b) = (ip.distance(&[-1.0], &[0.0]), ip.distance(&[-1.0], &[-0.0]));
    assert_eq!(a.total_cmp(&b), std::cmp::Ordering::Equal, "{a} vs {b}");
    let c = Codebook::new(
        collection_header(),
        1,
        1,
        1,
        vec![0.0],
        vec![0.0],
        vec![0.0],
    )
    .unwrap()
    .with_metric(ip);
    let (x, y) = (
        c.code_distance(&[-1.0], &[0]),
        c.code_distance(&[1.0], &[0]),
    );
    assert_eq!(x.total_cmp(&y), std::cmp::Ordering::Equal, "{x} vs {y}");
}

proptest! {
    /// The kernels sum in independent lanes plus a remainder: every length up to a few lanes
    /// agrees with an f64 reference within f32 rounding.
    #[test]
    fn distances_agree_with_an_f64_reference_at_every_length(
        (q, v) in (0usize..=70).prop_flat_map(|n| (floats(n), floats(n)))
    ) {
        let close = |got: f32, want: f64, magnitude: f64| {
            let tol = 2.0 * q.len() as f64 * f64::from(f32::EPSILON) * magnitude;
            assert!((f64::from(got) - want).abs() <= tol, "{got} vs {want} at len {}", q.len());
        };
        let terms = |f: fn(f64, f64) -> f64| -> (f64, f64) {
            q.iter().zip(&v).map(|(a, b)| f(f64::from(*a), f64::from(*b)))
                .fold((0.0, 0.0), |(s, m), t| (s + t, m + t.abs()))
        };
        let (l2, l2_mag) = terms(|a, b| (a - b) * (a - b));
        let (dot, dot_mag) = terms(|a, b| a * b);
        close(l2_squared(&q, &v), l2, l2_mag);
        close(Metric::L2.distance(&q, &v), l2, l2_mag);
        close(Metric::InnerProduct.distance(&q, &v), -dot, dot_mag);
        close(Metric::Cosine.distance(&q, &v), 1.0 - dot, dot_mag + 1.0);
    }
}

/// From `GROUPED_LISTS` lists, `assign` compares only the centroids of the nearest groups
/// (thoth-ng-7oh). On vectors lying near the centroids it agrees with comparing every
/// centroid on nearly all of them, by either distance, and a miss still takes a centroid
/// nearly as near. Below that, it compares every centroid (the proptest above).
#[test]
fn grouped_assignment_agrees_with_comparing_every_centroid_on_nearly_every_vector() {
    let (dims, nlist) = (16, GROUPED_LISTS);
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut rnd = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0
    };
    let centroids: Vec<f32> = (0..nlist * dims).map(|_| rnd()).collect();
    let c = Coarse::new(centroids, dims);
    let vectors: Vec<Vec<f32>> = (0..4000)
        .map(|i| {
            let near = c.centroid((i * 7919 % nlist) as u32).to_vec();
            near.iter().map(|v| v + 0.3 * rnd()).collect()
        })
        .collect();
    for l2 in [true, false] {
        let mut agree = 0;
        for v in &vectors {
            let (got, best) = (c.assign(v, l2), c.nearest(v, 1, l2)[0]);
            if got == best {
                agree += 1;
            } else if l2 {
                let (g, b) = (
                    l2_squared(v, c.centroid(got)),
                    l2_squared(v, c.centroid(best)),
                );
                assert!(g <= 1.5 * b, "a miss at {g} against {b}");
            }
        }
        println!("l2 {l2}: {agree} of {} as every centroid", vectors.len());
        assert!(agree >= vectors.len() * 95 / 100, "l2 {l2}: {agree}");
    }
    // Equal centroids: the lowest list.
    assert_eq!(
        Coarse::new(vec![1.0; 2 * nlist], 2).assign(&[0.0, 0.0], true),
        0
    );
    // Every inner product NaN (infinities of both signs): still a list, the lowest.
    let nan = Coarse::new(vec![f32::MAX, -f32::MAX, f32::MAX, -f32::MAX], 2);
    assert_eq!(nan.assign(&[f32::MAX, f32::MAX], false), 0);
}

/// `assign_batch` blocks vectors against centroids (thoth-ng-a9z) but gives every vector the
/// list `assign` does, bit for bit: flat and grouped, by either distance, on near ties (equal
/// centroids), non-finite vectors, and batches that end in a partial tile.
#[test]
fn a_batch_of_vectors_gets_the_lists_assign_gives_each() {
    let dims = 16;
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let mut rnd = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0
    };
    for nlist in [300, GROUPED_LISTS + 37] {
        let mut centroids: Vec<f32> = (0..nlist * dims).map(|_| rnd()).collect();
        // Lists 5 and 9 share a centroid, as do 200 and 7: ties go to the lower list.
        centroids.copy_within(5 * dims..6 * dims, 9 * dims);
        centroids.copy_within(200 * dims..201 * dims, 7 * dims);
        let c = Coarse::new(centroids, dims);
        let mut vs: Vec<f32> = Vec::new();
        for i in 0..1000 {
            let near = c.centroid((i * 7919 % nlist) as u32).to_vec();
            vs.extend(near.iter().map(|v| v + 0.3 * rnd()));
        }
        vs.extend(c.centroid(9).to_vec());
        vs.extend([f32::NAN; 16]);
        vs.extend([f32::INFINITY; 16]);
        vs.extend((0..16).map(|d| if d % 2 == 0 { f32::MAX } else { -f32::MAX }));
        for l2 in [true, false] {
            for n in [1, 63, 64, 65, vs.len() / dims] {
                let mut got = vec![7];
                c.assign_batch(&vs[..n * dims], l2, &mut got);
                let want: Vec<u32> = vs[..n * dims]
                    .chunks_exact(dims)
                    .map(|v| c.assign(v, l2))
                    .collect();
                assert_eq!(
                    (got[0], &got[1..]),
                    (7, &want[..]),
                    "{nlist} lists, l2 {l2}, {n}"
                );
            }
        }
    }
}

/// The Codebook of `codebook_pq.hex`: 3 dims, 2 lists, PQ of 2 subspaces (dimension 0 and
/// dimensions 1, 2), centroid `c`'s value at dimension `d` being `c × [1, -1, 0.5][d]`.
fn sample_pq_codebook() -> Codebook {
    let scale = [1.0f32, -1.0, 0.5];
    let pq: Vec<f32> = (0..3)
        .flat_map(|d| (0..16).map(move |c| c as f32 * scale[d]))
        .collect();
    let pq = Pq::new(3, 2, pq).unwrap();
    Codebook::new_pq(
        collection_header(),
        7,
        4,
        3,
        vec![0.0, 0.0, 0.0, 10.0, 10.0, 10.0],
        pq,
    )
    .unwrap()
}

#[test]
fn a_pq_codebook_and_its_lists_round_trip_golden_bytes() {
    let bytes = golden("codebook_pq.hex");
    let c = sample_pq_codebook();
    assert_eq!(c.encode().unwrap(), bytes);
    assert_eq!(Codebook::decode(&bytes).unwrap(), c);
    assert_eq!(
        (c.subquantizers(), c.code_len(), c.crc()),
        (2, 1, 0x602b_e532)
    );
    // Dimension 0 is centroid 3's; dimensions 1, 2 are (-5, 2.5), centroid 5's: two nibbles.
    let mut code = Vec::new();
    c.quantize(&[3.2, -5.1, 2.4], &mut code);
    assert_eq!(code, vec![0x53]);
    assert_eq!(c.dequantize(&code), vec![3.0, -5.0, 2.5]);
    let mut w = IvfListsWriter::new(
        segment_header(),
        7,
        3,
        2,
        EntryShape::Single,
        4,
        c.crc(),
        9,
        3,
    )
    .unwrap();
    let mut out = w.header_bytes().to_vec();
    // List 0 in two pieces: the writer holds a PQ list until the next one starts.
    w.push(0, &[0, 0, 0, 0, 0x21], &mut out).unwrap();
    w.push(0, &[4, 0, 0, 0, 0x53], &mut out).unwrap();
    assert_eq!(out.len(), FileHeader::LEN, "list 0 is still held");
    w.push(2, &[2, 0, 0, 0, 0x0f], &mut out).unwrap();
    out.extend_from_slice(&w.finish());
    let lists = golden("ivf_lists_pq.hex");
    assert_eq!(out, lists);
    assert_eq!(
        decode_lists(&lists).unwrap(),
        vec![
            vec![(0, vec![0x21]), (4, vec![0x53])],
            vec![],
            vec![(2, vec![0x0f])]
        ]
    );
    let f = IvfFooter::decode(&lists[lists.len() - IvfFooter::LEN..]).unwrap();
    assert_eq!(
        (
            f.subquantizers,
            f.entry_len(),
            f.list_len(2),
            f.codebook_crc
        ),
        (2, 5, 4 * 2 + 32, c.crc())
    );
    // An 8-bit PQ file from before o1qu.4 (flag bit 1 clear) is refused, not misread.
    let mut old = lists.clone();
    let flags = old.len() - IvfFooter::LEN + 7;
    old[flags] &= !2;
    let (at, end) = (old.len() - IvfFooter::LEN - 8 * 3 - 8, old.len() - 8);
    let crc = crc32c::crc32c(&old[at..end]);
    old[end..end + 4].copy_from_slice(&crc.to_le_bytes());
    let e = IvfDirectory::decode_file(&old).unwrap_err();
    assert!(e.to_string().contains("8-bit PQ"), "{e}");
    let mut old = golden("codebook_pq.hex");
    old[FileHeader::LEN + 3] &= !2;
    let crc_at = old.len() - 4;
    let crc = crc32c::crc32c(&old[FileHeader::LEN..crc_at]);
    old[crc_at..].copy_from_slice(&crc.to_le_bytes());
    let e = Codebook::decode(&old).unwrap_err();
    assert!(e.to_string().contains("8-bit PQ"), "{e}");
    // The SQ8 layout keeps decoding beside it: subquantizers 0.
    assert_eq!(
        Codebook::decode(&golden("codebook.hex"))
            .unwrap()
            .subquantizers(),
        0
    );
}

/// A blocked list's distances, 32 codes at a time, are each code's own distance, under every
/// metric, for a list spanning a partial block.
#[test]
fn list_distances_are_each_codes_prepared_distance() {
    let (dims, m, n) = (8usize, 5usize, 70u32);
    let mut x = 9u64;
    let mut next = move || {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    };
    let pq = Pq::new(dims, m, (0..16 * dims).map(|_| next()).collect()).unwrap();
    let vectors: Vec<Vec<f32>> = (0..n)
        .map(|_| (0..dims).map(|_| next()).collect())
        .collect();
    let q: Vec<f32> = (0..dims).map(|_| next()).collect();
    for metric in [Metric::L2, Metric::InnerProduct, Metric::Cosine] {
        let c = Codebook::new_pq(
            collection_header(),
            1,
            1,
            dims as u32,
            vec![0.0; dims],
            pq.clone(),
        )
        .unwrap()
        .with_metric(metric);
        let mut entries = Vec::new();
        for (o, v) in vectors.iter().enumerate() {
            entries.extend_from_slice(&(o as u32).to_le_bytes());
            c.quantize(v, &mut entries);
        }
        let mut w = IvfListsWriter::new(
            segment_header(),
            1,
            dims as u32,
            m as u16,
            EntryShape::Single,
            1,
            c.crc(),
            1,
            1,
        )
        .unwrap();
        let mut file = w.header_bytes().to_vec();
        w.push(0, &entries, &mut file).unwrap();
        file.extend_from_slice(&w.finish());
        let d = IvfDirectory::decode_file(&file).unwrap();
        let (offset, len) = d.list_span(0);
        let list = d
            .decode_list(0, &file[offset as usize..offset as usize + len])
            .unwrap();
        let p = c.prepare(&q);
        let mut got = Vec::new();
        c.list_distances(&p, &list, &mut got);
        let want: Vec<f32> = list
            .entries()
            .map(|(_, _, code)| c.prepared_distance(&p, &code))
            .collect();
        assert_eq!((got.len(), &got), (n as usize, &want), "{metric:?}");
    }
}

#[test]
fn a_pq_codebook_refuses_what_the_decoder_refuses() {
    let pq = |dims, m, v: f32| Pq::new(dims, m, vec![v; 16 * dims]);
    assert!(pq(3, 0, 0.0).is_none(), "no subspace");
    assert!(pq(3, 4, 0.0).is_none(), "more subspaces than dims");
    assert!(
        Pq::new(3, 2, vec![0.0; 15 * 3]).is_none(),
        "short centroids"
    );
    let h = collection_header();
    malformed(
        Codebook::new_pq(h, 1, 1, 3, vec![0.0; 3], pq(3, 2, f32::NAN).unwrap()),
        "a NaN PQ centroid",
    );
    malformed(
        Codebook::new_pq(h, 1, 1, 2, vec![0.0; 2], pq(3, 2, 0.0).unwrap()),
        "PQ of other dims",
    );
    // A NaN PQ centroid under a fixed CRC: byte 112 is the first PQ float.
    let mut b = golden("codebook_pq.hex");
    b[112..116].copy_from_slice(&f32::NAN.to_le_bytes());
    let crc_at = b.len() - 4;
    let crc = crc32c::crc32c(&b[FileHeader::LEN..crc_at]);
    b[crc_at..].copy_from_slice(&crc.to_le_bytes());
    malformed(Codebook::decode(&b), "a NaN PQ centroid on disk");
}

/// `dims` values, `m` subspaces and centroids in -1..1.
fn pq_case() -> impl Strategy<Value = (Pq, Vec<f32>, Vec<f32>)> {
    (1usize..20)
        .prop_flat_map(|dims| (Just(dims), 1..=dims))
        .prop_flat_map(|(dims, m)| {
            (
                proptest::collection::vec(-1.0f32..1.0, 16 * dims)
                    .prop_map(move |c| Pq::new(dims, m, c).unwrap()),
                proptest::collection::vec(-1.0f32..1.0, dims),
                proptest::collection::vec(-1.0f32..1.0, dims),
            )
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    /// A code is the nearest centroid per subspace: no other code decodes nearer, a decoded
    /// code encodes back to itself, and under every metric the ADC distance is the metric's
    /// distance to the decoded vector, within the byte table's rounding.
    #[test]
    fn pq_codes_are_nearest_round_trip_and_adc_equals_brute_force_for_every_metric(
        (pq, v, q) in pq_case(),
        other in proptest::collection::vec(any::<u8>(), 20),
        metric in prop_oneof![Just(Metric::L2), Just(Metric::InnerProduct), Just(Metric::Cosine)],
    ) {
        let (dims, m) = (pq.dims(), pq.m());
        let mut code = Vec::new();
        pq.encode(&v, &mut code);
        prop_assert_eq!(code.len(), pq.code_len());
        let back = pq.decode(&code);
        prop_assert_eq!(back.len(), dims);
        let alt = pq.decode(&other[..pq.code_len()]);
        prop_assert!(l2_squared(&v, &back) <= l2_squared(&v, &alt) + 1e-5);
        let mut again = Vec::new();
        pq.encode(&back, &mut again);
        prop_assert_eq!(pq.decode(&again), back.clone());
        let c = Codebook::new_pq(collection_header(), 1, 1, dims as u32, vec![0.0; dims], pq.clone())
            .unwrap()
            .with_metric(metric);
        prop_assume!(metric.prepare(&q).is_some());
        let q = metric.prepare(&q).unwrap();
        // The byte table's rounding (`Lut`): half a step per subspace, a step being the widest
        // row's span over 255.
        let term = if metric == Metric::L2 { Term::L2 } else { Term::Dot };
        let span = |r: &[f32; 16]| r.iter().fold(f32::MIN, |a, &b| a.max(b))
            - r.iter().fold(f32::MAX, |a, &b| a.min(b));
        let step = pq.table(&q, term).iter().map(span).fold(0.0, f32::max) / 255.0;
        let tolerance = |exact: f32| m as f32 * step / 2.0 + 1e-4 * (1.0 + exact.abs());
        let exact = metric.distance(&q, &back);
        let prepared = c.prepare(&q);
        for code in [&code[..], &other[..pq.code_len()]] {
            let exact = metric.distance(&q, &c.dequantize(code));
            let got = c.prepared_distance(&prepared, code);
            prop_assert!((got - exact).abs() <= tolerance(exact), "{} vs {}", got, exact);
        }
        prop_assert!((c.code_distance(&q, &code) - exact).abs() <= tolerance(exact));
    }
}

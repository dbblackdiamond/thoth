//! IVF/SQ8 files: the Codebook and a Segment's lists. Golden fixtures pin both layouts (F2);
//! the rest are the decoders' refusals of corrupt and forged files, and SQ8's error bound.
mod common;
use common::golden;
use proptest::prelude::*;
use thoth_format::limits::{MAX_IVF_LISTS, MAX_VECTOR_DIMS};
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

/// The lists of `ivf_lists.hex`: list 0 holds ordinals 0 and 4, list 1 none, list 2 ordinal 2.
fn sample_lists() -> Vec<u8> {
    let mut w = IvfListsWriter::new(segment_header(), 7, 2, 3, 9, 3).unwrap();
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
            list.entries().map(|(o, c)| (o, c.to_vec())).collect()
        })
        .collect())
}

#[test]
fn a_codebook_round_trips_golden_bytes() {
    let bytes = golden("codebook.hex");
    assert_eq!(sample_codebook().encode().unwrap(), bytes);
    let c = Codebook::decode(&bytes).unwrap();
    assert_eq!(c, sample_codebook());
    assert_eq!((c.dims(), c.nlist(), c.version, c.field_id), (2, 2, 3, 7));
    assert_eq!(c.metric, Metric::L2);
    assert_eq!(c.centroid(1), &[10.0, 10.0]);
}

#[test]
fn ivf_lists_round_trip_golden_bytes_and_read_one_list_at_a_time() {
    let bytes = golden("ivf_lists.hex");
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
            dims: 2,
            codebook_version: 3,
            rowset_id: 9,
            nlist: 3,
            entry_count: 3,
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
        vec![(2, &[255u8, 0][..])]
    );
}

#[test]
fn every_bit_flip_and_truncation_of_either_file_is_refused() {
    let codebook = golden("codebook.hex");
    let lists = golden("ivf_lists.hex");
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
    // Body offsets: metric 66, reserved 67, dims 68, version 72, nlist 80, reserved 84,
    // centroids 88, sq_min 104, sq_step 112.
    let nan = f32::NAN.to_le_bytes();
    let cases: &[(&str, Patches)] = &[
        ("an unknown metric", &[(66, &[2])]),
        ("a reserved byte set", &[(67, &[1])]),
        ("a reserved word set", &[(84, &[1])]),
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
    // A Codebook belongs to the Collection.
    let mut shard_owned = sample_codebook();
    shard_owned.header.origin_shard_id = 3;
    malformed(shard_owned.encode(), "a Shard-owned codebook");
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
    let (dir, footer) = (n - 40 - 24, n - 40);
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "list ends going back",
            forged_lists(|b| b[dir + 8..dir + 12].copy_from_slice(&1u32.to_le_bytes())),
        ),
        (
            "ends disagreeing with the entry count",
            forged_lists(|b| b[footer + 28..footer + 32].copy_from_slice(&2u32.to_le_bytes())),
        ),
        (
            "a reserved footer word set",
            forged_lists(|b| b[footer + 2] = 1),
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
            forged_lists(|b| b[footer + 28..footer + 32].copy_from_slice(&u32::MAX.to_le_bytes())),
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
        b[footer + 24..footer + 28].copy_from_slice(&(MAX_IVF_LISTS as u32 + 1).to_le_bytes())
    });
    malformed(IvfFooter::decode(&b[n - 40..]), "lists over the limit");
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
    let mut w = IvfListsWriter::new(segment_header(), 7, 2, 3, 9, 3).unwrap();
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
            IvfListsWriter::new(segment_header(), 7, dims, version, 9, nlist),
            "bad writer parameters",
        );
    }
    let mut pack = segment_header();
    pack.pack_id = 1;
    malformed(
        IvfListsWriter::new(pack, 7, 2, 1, 9, 1),
        "a Pack-like header",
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
        (min, step, v, q) in (1usize..16).prop_flat_map(|d| (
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
        nlist in 1u32..6,
        entries in proptest::collection::btree_map(0u32..1000, (0u32..6, any::<u8>()), 0..40),
    ) {
        let mut lists = vec![Vec::new(); nlist as usize];
        for (o, (l, b)) in &entries {
            lists[(*l % nlist) as usize].push((*o, vec![*b; dims as usize]));
        }
        let mut w = IvfListsWriter::new(segment_header(), 1, dims, 1, 1, nlist).unwrap();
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
        let crc = crc32c::crc32c(&lists[n - 64..n - 8]);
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

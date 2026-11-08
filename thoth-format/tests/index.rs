//! Index files: the BM25 text index, equality bitmaps and numeric docvalues. Golden fixtures pin
//! each layout (F2); the rest checks that every piece a reader decodes refuses forged and
//! corrupt bytes without panicking, and that encoders refuse what decoders would.
mod common;
use common::golden;
use proptest::prelude::*;
use roaring::RoaringBitmap;
use thoth_format::*;

fn header(first_seq: u64) -> FileHeader {
    FileHeader {
        tenant_id: 0x11,
        collection_id: 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff,
        origin_shard_id: 3,
        pack_id: 0,
        first_seq,
        block_codec: 0,
    }
}

fn footer(
    field_id: u16,
    block_size: u32,
    rowset_len: u64,
    doc_count: u64,
    sum_len: u64,
) -> IndexFooter {
    IndexFooter {
        field_id,
        block_size,
        rowset_id: 9,
        rowset_len,
        doc_count,
        sum_len,
        ..Default::default()
    }
}

fn p(ordinal: u32, tf: u32, len: u32) -> Posting {
    Posting { ordinal, tf, len }
}

/// Documents 0 "cat dog" (dog unindexed here), 2 "cat cat eel", 3 "cat": two terms, one page
/// each. "cat" is two tiers in blocks of at most 2: documents 2 and 3 in tier 0, whose block
/// fills first, and document 0 in tier 1.
fn sample_text() -> Vec<u8> {
    let postings = [p(0, 1, 2), p(2, 2, 3), p(3, 1, 1)];
    let cat = encode_postings(&postings, |p| usize::from(p.ordinal == 0), 2, 4).unwrap();
    let eel = encode_postings(&[p(2, 1, 3)], |_| 0, 2, 4).unwrap();
    let terms: [(&[u8], &TermPayload); 2] = [(b"cat", &cat), (b"eel", &eel)];
    encode_term_index(
        FileKind::TextIndex,
        header(1000),
        footer(1, 2, 4, 3, 6),
        1,
        &terms,
    )
    .unwrap()
}

fn bitmap(ordinals: &[u32]) -> RoaringBitmap {
    ordinals.iter().copied().collect()
}

fn sample_equality() -> Vec<u8> {
    let blue = encode_bitmap(&bitmap(&[1]), 4).unwrap();
    let red = encode_bitmap(&bitmap(&[0, 3]), 4).unwrap();
    let terms: [(&[u8], &TermPayload); 2] = [(b"blue", &blue), (b"red", &red)];
    encode_term_index(
        FileKind::EqualityIndex,
        header(1000),
        footer(2, 0, 4, 3, 0),
        4096,
        &terms,
    )
    .unwrap()
}

fn sample_numeric() -> Vec<u8> {
    encode_numeric_index(
        header(1000),
        footer(3, 2, 4, 4, 0),
        vec![
            (Number::Float(2.5), 2),
            (Number::Int(7), 3),
            (Number::Int(-5), 1),
            (Number::Int(7), 0),
            (Number::Int(7), 0),
        ],
    )
    .unwrap()
}

fn tail(bytes: &[u8], kind: FileKind) -> IndexFooter {
    IndexFooter::decode(
        &bytes[bytes.len() - IndexFooter::LEN..],
        bytes.len() as u64,
        kind,
    )
    .unwrap()
}

fn lexicon(bytes: &[u8], f: &IndexFooter) -> Lexicon {
    let dir = &bytes[f.dir_offset as usize..][..f.dir_len as usize];
    Lexicon::decode(dir, f).unwrap()
}

fn page(bytes: &[u8], lex: &Lexicon, i: usize, rowset_len: u64) -> LexiconPage {
    let r = &lex.pages[i];
    let _ = rowset_len;
    lex.decode_page(i, &bytes[r.offset as usize..][..r.len as usize])
        .unwrap()
}

/// A tier's frontier and postings.
type TierPostings = (Vec<(u32, u32)>, Vec<Posting>);

/// Every tier of `entry`, its postings read block by block the way a cursor reads them.
fn tiers(bytes: &[u8], entry: &TermEntry, block_size: u32, rowset_len: u64) -> Vec<TierPostings> {
    let payload = &bytes[entry.offset as usize..][..entry.len as usize];
    let n = tail_len(payload, entry).unwrap();
    let tiers = decode_tiers(&payload[payload.len() - n..], entry, block_size, rowset_len).unwrap();
    let mut out = Vec::new();
    for t in tiers {
        let (mut got, mut prev) = (Vec::new(), None);
        for (i, (s, &at)) in t.skips.iter().zip(&t.starts).enumerate() {
            let block = &payload[at as usize..][..s.len as usize];
            let docs = block_postings(t.count, block_size, i);
            got.extend(decode_postings_block(block, s, docs, prev).unwrap());
            prev = Some(s.last_ordinal);
        }
        out.push((t.frontier, got));
    }
    out
}

/// Every posting of `entry` in ordinal order, whatever its tier.
fn postings(bytes: &[u8], entry: &TermEntry, block_size: u32, rowset_len: u64) -> Vec<Posting> {
    let mut all: Vec<Posting> = tiers(bytes, entry, block_size, rowset_len)
        .into_iter()
        .flat_map(|(_, t)| t)
        .collect();
    all.sort_by_key(|p| p.ordinal);
    all
}

#[test]
fn a_text_index_round_trips_golden_bytes() {
    let bytes = golden("text_index.hex");
    assert_eq!(sample_text(), bytes);
    let f = verify_index_file(&bytes, FileKind::TextIndex).unwrap();
    assert_eq!((f.doc_count, f.sum_len, f.entry_count), (3, 6, 2));
    let lex = lexicon(&bytes, &f);
    assert_eq!(lex.pages.len(), 2);
    assert_eq!(lex.page_for(b"ant"), None);
    assert_eq!(lex.page_for(b"cat"), Some(0));
    assert_eq!(lex.page_for(b"dog"), Some(0));
    assert_eq!(lex.page_for(b"zebra"), Some(1));
    let cat = page(&bytes, &lex, 0, 4).get(b"cat").unwrap();
    assert_eq!(page(&bytes, &lex, 0, 4).get(b"dog"), None);
    assert_eq!(
        tiers(&bytes, &cat, 2, 4),
        [
            (vec![(1, 1), (2, 3)], vec![p(2, 2, 3), p(3, 1, 1)]),
            (vec![(1, 2)], vec![p(0, 1, 2)])
        ]
    );
    let eel = page(&bytes, &lex, 1, 4).get(b"eel").unwrap();
    assert_eq!(postings(&bytes, &eel, 2, 4), [p(2, 1, 3)]);
}

#[test]
fn an_equality_index_round_trips_golden_bytes() {
    let bytes = golden("equality_index.hex");
    assert_eq!(sample_equality(), bytes);
    let f = verify_index_file(&bytes, FileKind::EqualityIndex).unwrap();
    let lex = lexicon(&bytes, &f);
    let pg = page(&bytes, &lex, 0, 4);
    assert_eq!(pg.keys(), [b"blue".to_vec(), b"red".to_vec()]);
    let red = pg.get(b"red").unwrap();
    let got = decode_bitmap(&bytes[red.offset as usize..][..red.len as usize], &red, 4).unwrap();
    assert_eq!(got, bitmap(&[0, 3]));
}

#[test]
fn a_numeric_index_round_trips_golden_bytes() {
    let bytes = golden("numeric_index.hex");
    assert_eq!(sample_numeric(), bytes);
    let f = verify_index_file(&bytes, FileKind::NumericIndex).unwrap();
    assert_eq!(f.entry_count, 4, "the duplicate (7, 0) is merged");
    let dir = NumericDirectory::decode(&bytes[f.dir_offset as usize..][..f.dir_len as usize], &f)
        .unwrap();
    let all: Vec<(Number, u32)> = dir
        .blocks
        .iter()
        .flat_map(|b| {
            decode_numeric_block(&bytes[b.offset as usize..][..b.byte_len() as usize], b, 4)
                .unwrap()
        })
        .collect();
    assert_eq!(
        all,
        [
            (Number::Int(-5), 1),
            (Number::Int(7), 0),
            (Number::Int(7), 3),
            (Number::Float(2.5), 2)
        ]
    );
}

#[test]
fn every_single_bit_flip_and_truncation_of_an_index_file_is_refused() {
    for (bytes, kind) in [
        (sample_text(), FileKind::TextIndex),
        (sample_equality(), FileKind::EqualityIndex),
        (sample_numeric(), FileKind::NumericIndex),
    ] {
        for i in 0..bytes.len() {
            for bit in 0..8 {
                let mut b = bytes.clone();
                b[i] ^= 1 << bit;
                assert!(
                    verify_index_file(&b, kind).is_err(),
                    "{kind:?} byte {i} bit {bit}"
                );
            }
        }
        for n in 0..bytes.len() {
            assert!(
                verify_index_file(&bytes[..n], kind).is_err(),
                "{kind:?} cut at {n}"
            );
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(verify_index_file(&longer, kind).is_err());
    }
}

/// Rewrites a footer field and its CRC: a forged footer, structurally checked.
fn forge_footer(bytes: &[u8], kind: FileKind, edit: impl FnOnce(&mut IndexFooter)) -> Vec<u8> {
    let mut f = tail(bytes, kind);
    edit(&mut f);
    let mut b = bytes[..bytes.len() - IndexFooter::LEN].to_vec();
    b.extend_from_slice(&f.encode());
    b
}

#[test]
fn forged_footers_are_malformed() {
    let text = sample_text();
    type Edit = Box<dyn Fn(&mut IndexFooter)>;
    let cases: Vec<(&str, Edit)> = vec![
        ("positions flag", Box::new(|f| f.flags = 1)),
        ("block size 0", Box::new(|f| f.block_size = 0)),
        ("huge block size", Box::new(|f| f.block_size = u32::MAX)),
        ("doc_count beyond rowset", Box::new(|f| f.doc_count = 5)),
        ("huge rowset", Box::new(|f| f.rowset_len = u64::MAX)),
        ("sum_len below doc_count", Box::new(|f| f.sum_len = 1)),
        ("dir overflow", Box::new(|f| f.dir_offset = u64::MAX - 10)),
        ("pages before header", Box::new(|f| f.pages_offset = 3)),
        (
            "pages after dir",
            Box::new(|f| f.pages_offset = f.dir_offset + 1),
        ),
        ("terms count", Box::new(|f| f.entry_count += 1)),
        ("dir crc", Box::new(|f| f.dir_crc ^= 1)),
    ];
    for (what, edit) in cases {
        let b = forge_footer(&text, FileKind::TextIndex, edit);
        let e = verify_index_file(&b, FileKind::TextIndex).unwrap_err();
        assert!(
            matches!(e, FormatError::Malformed(_) | FormatError::BadCrc { .. }),
            "{what}: {e:?}"
        );
    }
    // Kinds keep their own constraints.
    let eq = forge_footer(&sample_equality(), FileKind::EqualityIndex, |f| {
        f.block_size = 4
    });
    assert!(verify_index_file(&eq, FileKind::EqualityIndex).is_err());
    assert!(verify_index_file(&sample_text(), FileKind::EqualityIndex).is_err());
}

/// A lexicon page: front-coded `(shared, suffix)` keys and `(len, count, crc)` entries.
fn page_bytes(keys: &[(u8, &[u8])], entries: &[(u32, u32, u32)]) -> Vec<u8> {
    let mut out = Vec::new();
    for (shared, suffix) in keys {
        out.push(*shared);
        out.push(suffix.len() as u8);
        out.extend_from_slice(suffix);
    }
    for (len, count, crc) in entries {
        for v in [len, count, crc] {
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
    out
}

/// A forged equality index with every CRC right: `payloads`, then `pages` as
/// `(first_key, term_count, first_payload, bytes)`, its directory and footer.
fn assemble(doc_count: u64, payloads: &[u8], pages: &[(&[u8], u32, u64, Vec<u8>)]) -> Vec<u8> {
    let mut out = header(1000).encode(FileKind::EqualityIndex).to_vec();
    out.extend_from_slice(payloads);
    let mut f = footer(2, 0, 4, doc_count, 0);
    f.pages_offset = out.len() as u64;
    let mut dir = (pages.len() as u32).to_le_bytes().to_vec();
    for (key, terms, first_payload, bytes) in pages {
        out.extend_from_slice(bytes);
        dir.extend_from_slice(&(key.len() as u16).to_le_bytes());
        dir.extend_from_slice(key);
        dir.extend_from_slice(&terms.to_le_bytes());
        dir.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        dir.extend_from_slice(&crc32c::crc32c(bytes).to_le_bytes());
        dir.extend_from_slice(&first_payload.to_le_bytes());
        f.entry_count += u64::from(*terms);
    }
    f.dir_offset = out.len() as u64;
    f.dir_len = dir.len() as u32;
    f.dir_crc = crc32c::crc32c(&dir);
    out.extend_from_slice(&dir);
    out.extend_from_slice(&f.encode());
    out
}

fn malformed(bytes: &[u8], what: &str) {
    let e = verify_index_file(bytes, FileKind::EqualityIndex).unwrap_err();
    assert!(matches!(e, FormatError::Malformed(_)), "{what}: {e:?}");
}

#[test]
fn forged_lexicon_structures_are_malformed() {
    let (a, b, c) = (
        encode_bitmap(&bitmap(&[0]), 4).unwrap(),
        encode_bitmap(&bitmap(&[1, 2]), 4).unwrap(),
        encode_bitmap(&bitmap(&[3]), 4).unwrap(),
    );
    let e = |p: &TermPayload| (p.bytes.len() as u32, p.count, p.crc);
    let payloads = [&a.bytes[..], &b.bytes, &c.bytes].concat();
    let (pa, pb) = (64, 64 + a.bytes.len() as u64);
    let pc = pb + b.bytes.len() as u64;
    // Valid: page 0 holds cat, cow; page 1 holds eel.
    let valid = |p0: Vec<u8>, p1: Vec<u8>| {
        assemble(4, &payloads, &[(b"cat", 2, pa, p0), (b"eel", 1, pc, p1)])
    };
    let p0 = page_bytes(&[(0, b"cat"), (1, b"ow")], &[e(&a), e(&b)]);
    let p1 = page_bytes(&[(0, b"eel")], &[e(&c)]);
    verify_index_file(&valid(p0.clone(), p1.clone()), FileKind::EqualityIndex).unwrap();
    // A page whose keys reach the next page's first key.
    let late = page_bytes(&[(0, b"cat"), (0, b"emu")], &[e(&a), e(&b)]);
    malformed(&valid(late, p1.clone()), "keys past the next page");
    // The first page's payloads start after the header.
    malformed(
        &assemble(
            4,
            &payloads,
            &[(b"cat", 2, pa + 1, p0.clone()), (b"eel", 1, pc, p1.clone())],
        ),
        "first payload not at 64",
    );
    // A junk byte before the payloads, every offset after it consistent: only the rule that
    // the first page's payloads start at byte 64 refuses it.
    let shifted = [&[0u8][..], &payloads].concat();
    malformed(
        &assemble(
            4,
            &shifted,
            &[
                (b"cat", 2, pa + 1, p0.clone()),
                (b"eel", 1, pc + 1, p1.clone()),
            ],
        ),
        "an unreferenced byte before the first payload",
    );
    // Payloads without any page.
    malformed(&assemble(4, &payloads, &[]), "payloads without a lexicon");
    // An entry's count disagreeing with its bitmap's cardinality.
    let wrong = page_bytes(
        &[(0, b"cat"), (1, b"ow")],
        &[e(&a), (b.bytes.len() as u32, 1, b.crc)],
    );
    malformed(&valid(wrong, p1.clone()), "bitmap cardinality");
    // A count above the field's documents (it would make IDF negative).
    malformed(
        &assemble(
            1,
            &payloads,
            &[(b"cat", 2, pa, p0.clone()), (b"eel", 1, pc, p1.clone())],
        ),
        "count above doc_count",
    );
    // Key encodings: a prefix longer than the previous key, a shorter prefix than shared, a
    // key that does not increase, an empty suffix, a first key other than the directory's.
    for (what, keys) in [
        (
            "shared beyond the previous key",
            vec![(0, &b"cat"[..]), (4, b"x")],
        ),
        (
            "not the longest shared prefix",
            vec![(0, b"cat"), (0, b"cow")],
        ),
        ("not increasing", vec![(0, b"cat"), (2, b"a")]),
        ("empty suffix", vec![(0, b"cat"), (3, b"")]),
        ("first key with a prefix", vec![(1, b"cat"), (1, b"ow")]),
        ("another first key", vec![(0, b"cap"), (2, b"t")]),
    ] {
        let page = page_bytes(&keys, &[e(&a), e(&b)]);
        malformed(&valid(page, p1.clone()), what);
    }
    // More terms than the page's bytes could hold.
    let few = page_bytes(&[(0, b"cat")], &[e(&a)]);
    malformed(
        &assemble(4, &payloads, &[(b"cat", 1_000_000, pa, few)]),
        "a term count no page could hold",
    );
}

/// A term's tail as [`PostingsWriter::finish`] lays it out: `(count, frontier)` per tier, then
/// `(tier, last_ordinal, max_tf, min_len, block)` per block in payload order.
fn forge_tail(tiers: &[(u32, &[(u32, u32)])], blocks: &[(u8, u32, u32, u32, &[u8])]) -> Vec<u8> {
    let mut t = vec![tiers.len() as u8];
    for (count, frontier) in tiers {
        t.extend_from_slice(&count.to_le_bytes());
        t.extend_from_slice(&(frontier.len() as u32).to_le_bytes());
        for (tf, len) in *frontier {
            t.extend_from_slice(&tf.to_le_bytes());
            t.extend_from_slice(&len.to_le_bytes());
        }
    }
    for (tier, last, max_tf, min_len, block) in blocks {
        t.push(*tier);
        for v in [
            *last,
            *max_tf,
            *min_len,
            block.len() as u32,
            crc32c::crc32c(block),
        ] {
            t.extend_from_slice(&v.to_le_bytes());
        }
    }
    t.extend_from_slice(&(t.len() as u32 + 4).to_le_bytes());
    t
}

/// `blocks | tail` with the entry a lexicon would hold for it.
fn forged_payload(blocks: &[&[u8]], tail: &[u8], count: u32) -> (Vec<u8>, TermEntry) {
    let payload = [blocks.concat(), tail.to_vec()].concat();
    let entry = TermEntry {
        offset: 0,
        len: payload.len() as u32,
        count,
        crc: crc32c::crc32c(tail),
    };
    (payload, entry)
}

#[test]
fn forged_postings_are_malformed() {
    // A frontier wide enough for every block below, so the blocks' own checks are reached.
    const WIDE: &[(u32, u32)] = &[(1, 1), (40, 40)];
    let one = |block: &[u8], last: u32, max_tf: u32, min_len: u32, docs: u32| {
        let tail = forge_tail(&[(docs, WIDE)], &[(0, last, max_tf, min_len, block)]);
        let (payload, e) = forged_payload(&[block], &tail, docs);
        let tiers = decode_tiers(&payload[block.len()..], &e, 4, 100)?;
        decode_postings_block(
            &payload[..block.len()],
            &tiers[0].skips[0],
            docs as usize,
            None,
        )
    };
    // A forged count or tail length never sizes a read beyond the payload.
    let huge = TermEntry {
        offset: 0,
        len: 60,
        count: 64 << 20,
        crc: 0,
    };
    assert_eq!(tail_read_len(&huge, 1), 60);
    assert!(tail_len(&[0xff; 60], &huge).is_err());
    assert!(tail_len(&[1, 2, 3], &huge).is_err());
    // Valid: ordinal 5 tf 1 len 2, then gap 3, tf 2 len 2.
    assert_eq!(
        one(&[5, 1, 2, 3, 2, 2], 8, 2, 2, 2).unwrap(),
        [p(5, 1, 2), p(8, 2, 2)]
    );
    for (what, block, last, max_tf, min_len, docs) in [
        ("zero gap", vec![5, 1, 2, 0, 2, 2], 5, 2, 2, 2),
        ("tf 0", vec![5, 0, 2], 5, 0, 2, 1),
        ("len below tf", vec![5, 3, 2], 5, 3, 2, 1),
        ("overlong varint", vec![0x85, 0x00, 1, 2], 5, 1, 2, 1),
        (
            "varint overflow",
            vec![0xff, 0xff, 0xff, 0xff, 0x7f, 1, 2],
            5,
            1,
            2,
            1,
        ),
        ("last ordinal", vec![5, 1, 2], 6, 1, 2, 1),
        ("max tf", vec![5, 1, 2], 5, 2, 2, 1),
        ("min len", vec![5, 1, 2], 5, 1, 1, 1),
        ("trailing", vec![5, 1, 2, 9], 5, 1, 2, 1),
        ("beyond rowset", vec![100, 1, 2], 100, 1, 2, 1),
        (
            "ordinal overflow",
            vec![0xfe, 0xff, 0xff, 0xff, 0x0f, 1, 2, 5, 1, 2],
            3,
            1,
            2,
            2,
        ),
    ] {
        let e = one(&block, last, max_tf, min_len, docs).unwrap_err();
        assert!(matches!(e, FormatError::Malformed(_)), "{what}: {e:?}");
    }
    // Tails: two tiers of one block each, documents 1 and 2.
    let (a, b): (&[u8], &[u8]) = (&[1, 1, 2], &[2, 2, 3]);
    let fa: &[(u32, u32)] = &[(1, 2)];
    let fb: &[(u32, u32)] = &[(2, 3)];
    let good = forge_tail(&[(1, fb), (1, fa)], &[(1, 1, 1, 2, a), (0, 2, 2, 3, b)]);
    let verify_with = |blocks: &[&[u8]], tail: &[u8], count: u32| {
        let (bytes, e) = forged_payload(blocks, tail, count);
        let t = TermPayload {
            bytes,
            count,
            crc: e.crc,
        };
        let f = footer(1, 4, 8, 8, 16);
        encode_term_index(FileKind::TextIndex, header(1000), f, 4096, &[(b"cat", &t)]).map(drop)
    };
    let verify = |tail: &[u8], count: u32| verify_with(&[a, b], tail, count);
    verify(&good, 2).unwrap();
    let shared: &[u8] = &[2, 1, 2];
    let both = forge_tail(
        &[(1, fb), (1, fa)],
        &[(1, 2, 1, 2, shared), (0, 2, 2, 3, b)],
    );
    let e = verify_with(&[shared, b], &both, 2).unwrap_err();
    assert_eq!(e, FormatError::Malformed("postings tiers share a document"));
    let mut trailing = good.clone();
    trailing.insert(good.len() - 4, 0);
    let n = trailing.len() - 4;
    let len = trailing.len() as u32;
    trailing[n..].copy_from_slice(&len.to_le_bytes());
    for (what, tail, count) in [
        (
            "no tier",
            forge_tail(&[], &[(0, 1, 1, 2, a), (0, 2, 2, 3, b)]),
            2,
        ),
        (
            "five tiers",
            forge_tail(&[(1, fa); 5], &[(0, 1, 1, 2, a)]),
            5,
        ),
        (
            "empty tier",
            forge_tail(&[(2, fa), (0, fb)], &[(0, 1, 1, 2, a), (0, 2, 2, 3, b)]),
            2,
        ),
        (
            "no frontier",
            forge_tail(&[(1, &[]), (1, fa)], &[(1, 1, 1, 2, a), (0, 2, 2, 3, b)]),
            2,
        ),
        (
            "frontier tf 0",
            forge_tail(
                &[(1, &[(0, 3)]), (1, fa)],
                &[(1, 1, 1, 2, a), (0, 2, 2, 3, b)],
            ),
            2,
        ),
        (
            "frontier len below tf",
            forge_tail(
                &[(1, &[(4, 3)]), (1, fa)],
                &[(1, 1, 1, 2, a), (0, 2, 2, 3, b)],
            ),
            2,
        ),
        (
            "frontier out of order",
            forge_tail(
                &[(1, &[(2, 3), (1, 4)]), (1, fa)],
                &[(1, 1, 1, 2, a), (0, 2, 2, 3, b)],
            ),
            2,
        ),
        (
            "frontier inexact",
            forge_tail(
                &[(1, &[(2, 3), (3, 4)]), (1, fa)],
                &[(1, 1, 1, 2, a), (0, 2, 2, 3, b)],
            ),
            2,
        ),
        (
            "block beyond its frontier",
            forge_tail(
                &[(1, fb), (1, &[(1, 3)])],
                &[(1, 1, 1, 2, a), (0, 2, 2, 3, b)],
            ),
            2,
        ),
        (
            "tier of none",
            forge_tail(&[(1, fb), (1, fa)], &[(2, 1, 1, 2, a), (0, 2, 2, 3, b)]),
            2,
        ),
        (
            "blocks of one tier",
            forge_tail(&[(1, fb), (1, fa)], &[(1, 1, 1, 2, a), (1, 2, 2, 3, b)]),
            2,
        ),
        ("count off", good.clone(), 3),
        ("trailing", trailing, 2),
    ] {
        let e = verify(&tail, count).unwrap_err();
        assert!(matches!(e, FormatError::Malformed(_)), "{what}: {e:?}");
    }
}

#[test]
fn encoders_refuse_what_decoders_would_and_writers_stay_unchanged() {
    for (what, postings) in [
        ("unordered", vec![p(3, 1, 1), p(2, 1, 1)]),
        ("duplicate", vec![p(3, 1, 1), p(3, 1, 1)]),
        ("tf 0", vec![p(1, 0, 1)]),
        ("len below tf", vec![p(1, 2, 1)]),
        ("beyond rowset", vec![p(4, 1, 1)]),
        ("empty", vec![]),
    ] {
        assert!(encode_postings(&postings, |_| 0, 2, 4).is_err(), "{what}");
    }
    assert!(
        encode_postings(&[p(1, 1, 1)], |_| MAX_TIERS, 2, 4).is_err(),
        "tier out of range"
    );
    assert!(encode_bitmap(&RoaringBitmap::new(), 4).is_err());
    assert!(encode_bitmap(&bitmap(&[4]), 4).is_err());
    for bad in [Number::Float(f64::NAN), Number::Float(-0.0)] {
        assert!(encode_numeric_index(header(1), footer(3, 2, 4, 1, 0), vec![(bad, 0)]).is_err());
    }
    assert!(
        encode_numeric_index(header(1), footer(3, 2, 4, 1, 0), vec![(Number::Int(1), 4)]).is_err()
    );
    let mut w = TermIndexWriter::new(
        FileKind::EqualityIndex,
        header(1),
        footer(2, 0, 4, 1, 0),
        4096,
    )
    .unwrap();
    let one = encode_bitmap(&bitmap(&[1]), 4).unwrap();
    let mut out = w.header_bytes().to_vec();
    let mut pages = Vec::new();
    w.add(b"m", &one.info().unwrap(), &mut pages).unwrap();
    out.extend_from_slice(&one.bytes);
    for (what, key) in [
        ("equal key", b"m".to_vec()),
        ("smaller key", b"a".to_vec()),
        ("empty key", vec![]),
        ("long key", vec![b'z'; 256]),
    ] {
        assert!(
            w.add(&key, &one.info().unwrap(), &mut pages).is_err(),
            "{what}"
        );
    }
    let mut big = one.info().unwrap();
    big.count = 5;
    assert!(
        w.add(b"z", &big, &mut pages).is_err(),
        "count beyond the Rowset"
    );
    w.add(b"n", &one.info().unwrap(), &mut pages).unwrap();
    out.extend_from_slice(&one.bytes);
    let tail = w.finish(&mut pages).unwrap();
    let bytes = [out, pages, tail].concat();
    let f = verify_index_file(&bytes, FileKind::EqualityIndex).unwrap();
    assert_eq!(f.entry_count, 2, "refused terms left no trace");
    let mut pack = header(1);
    pack.pack_id = 1;
    assert!(TermIndexWriter::new(FileKind::TextIndex, pack, footer(1, 2, 4, 0, 0), 64).is_err());
}

#[test]
fn an_empty_index_has_no_pages_and_round_trips() {
    for kind in [FileKind::TextIndex, FileKind::EqualityIndex] {
        let bs = if kind == FileKind::TextIndex { 128 } else { 0 };
        let b = encode_term_index(kind, header(1), footer(1, bs, 0, 0, 0), 64, &[]).unwrap();
        let f = verify_index_file(&b, kind).unwrap();
        assert_eq!(f.entry_count, 0);
    }
    let b = encode_numeric_index(header(1), footer(3, 2, 0, 0, 0), vec![]).unwrap();
    assert_eq!(
        verify_index_file(&b, FileKind::NumericIndex)
            .unwrap()
            .entry_count,
        0
    );
}

#[test]
fn numbers_compare_exactly_across_integers_and_floats() {
    use std::cmp::Ordering::*;
    let cases = [
        (Number::Int(3), Number::Float(3.0), Some(Equal)),
        (Number::Int(3), Number::Float(3.5), Some(Less)),
        (Number::Int(-3), Number::Float(-3.5), Some(Greater)),
        (
            Number::Int(i64::MAX),
            Number::Float((1u64 << 63) as f64),
            Some(Less),
        ),
        (
            Number::Int(i64::MIN),
            Number::Float(-((1u64 << 63) as f64)),
            Some(Equal),
        ),
        (
            Number::Int(i64::MIN),
            Number::Float(f64::NEG_INFINITY),
            Some(Greater),
        ),
        (
            Number::Int(1 << 53 | 1),
            Number::Float((1u64 << 53) as f64),
            Some(Greater),
        ),
        (Number::Int(0), Number::Float(f64::NAN), None),
        (Number::Float(0.0), Number::Float(-0.0), Some(Equal)),
    ];
    for (a, b, want) in cases {
        assert_eq!(a.cmp_exact(b), want, "{a:?} vs {b:?}");
        assert_eq!(b.cmp_exact(a), want.map(|o| o.reverse()), "{b:?} vs {a:?}");
    }
}

/// Recomputes the CRC that guards a piece, so mutations reach the structural checks.
fn checksummed(mut bytes: Vec<u8>, at: usize, flip: u8) -> (Vec<u8>, u32) {
    if !bytes.is_empty() {
        let i = at % bytes.len();
        bytes[i] ^= flip.max(1);
    }
    let crc = crc32c::crc32c(&bytes);
    (bytes, crc)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn postings_round_trip_through_their_tiers_and_blocks(
        docs in proptest::collection::btree_map(0u32..5_000, (1u32..40, 0u32..60, 0..MAX_TIERS), 1..400),
        block_size in 1u32..200,
    ) {
        let want: Vec<Posting> = docs.iter().map(|(&o, &(tf, extra, _))| p(o, tf, tf + extra)).collect();
        let payload = encode_postings(&want, |p| docs[&p.ordinal].2, block_size, 5_000).unwrap();
        let entry = TermEntry { offset: 0, len: payload.bytes.len() as u32, count: payload.count, crc: payload.crc };
        prop_assert_eq!(postings(&payload.bytes, &entry, block_size, 5_000), want.clone());
        // Each tier holds its postings, in order, and the frontier no other of them beats.
        let mut used: Vec<usize> = docs.values().map(|v| v.2).collect();
        used.sort_unstable();
        used.dedup();
        let got = tiers(&payload.bytes, &entry, block_size, 5_000);
        prop_assert_eq!(got.len(), used.len());
        for ((frontier, got), tier) in got.into_iter().zip(used) {
            let of: Vec<Posting> = want.iter().copied().filter(|p| docs[&p.ordinal].2 == tier).collect();
            prop_assert_eq!(&got, &of);
            let beaten = |q: &Posting| of.iter().any(|r| r.tf >= q.tf && r.len <= q.len && (r.tf, r.len) != (q.tf, q.len));
            let mut points: Vec<(u32, u32)> = of.iter().filter(|q| !beaten(q)).map(|q| (q.tf, q.len)).collect();
            points.sort_unstable();
            points.dedup();
            prop_assert_eq!(frontier, points);
        }
    }

    #[test]
    fn every_term_is_found_on_its_page_and_absent_terms_are_not(
        terms in proptest::collection::btree_set("[a-z]{1,12}", 1..300),
        probes in proptest::collection::vec("[a-z]{1,12}", 0..50),
        page_bytes in 1u32..2_000,
    ) {
        let payloads: Vec<TermPayload> = (0..terms.len()).map(|i| encode_bitmap(&bitmap(&[i as u32]), 1000).unwrap()).collect();
        let entries: Vec<(&[u8], &TermPayload)> = terms.iter().map(|t| t.as_bytes()).zip(&payloads).collect();
        let bytes = encode_term_index(FileKind::EqualityIndex, header(1), footer(2, 0, 1000, 1, 0), page_bytes, &entries).unwrap();
        let f = verify_index_file(&bytes, FileKind::EqualityIndex).unwrap();
        let lex = lexicon(&bytes, &f);
        let pages: Vec<LexiconPage> = (0..lex.pages.len()).map(|i| page(&bytes, &lex, i, 1000)).collect();
        let keys: Vec<Vec<u8>> = pages.iter().flat_map(|p| p.keys()).collect();
        prop_assert_eq!(keys, terms.iter().map(|t| t.as_bytes().to_vec()).collect::<Vec<_>>());
        let find = |t: &str| {
            let i = lex.page_for(t.as_bytes())?;
            let e = pages[i].get(t.as_bytes())?;
            Some(decode_bitmap(&bytes[e.offset as usize..][..e.len as usize], &e, 1000).unwrap())
        };
        for (i, t) in terms.iter().enumerate() {
            prop_assert_eq!(find(t), Some(bitmap(&[i as u32])));
        }
        for t in probes.iter().filter(|t| !terms.contains(*t)) {
            prop_assert_eq!(find(t), None);
        }
    }

    #[test]
    fn numeric_entries_round_trip_sorted(
        ints in proptest::collection::vec((any::<i64>(), 0u32..50), 0..60),
        floats in proptest::collection::vec((any::<f64>(), 0u32..50), 0..60),
        block_size in 1u32..8,
    ) {
        let mut entries: Vec<(Number, u32)> = ints.iter().map(|&(i, o)| (Number::Int(i), o)).collect();
        entries.extend(floats.iter().filter(|(f, _)| !f.is_nan()).map(|&(f, o)| (Number::Float(if f == 0.0 { 0.0 } else { f }), o)));
        let bytes = encode_numeric_index(header(1), footer(3, block_size, 50, 1, 0), entries.clone()).unwrap();
        let f = verify_index_file(&bytes, FileKind::NumericIndex).unwrap();
        let dir = NumericDirectory::decode(&bytes[f.dir_offset as usize..][..f.dir_len as usize], &f).unwrap();
        let got: Vec<(Number, u32)> = dir.blocks.iter().flat_map(|b| decode_numeric_block(&bytes[b.offset as usize..][..b.byte_len() as usize], b, 50).unwrap()).collect();
        let key = |n: &Number| match n { Number::Int(i) => (0, *i as f64, *i), Number::Float(x) => (1, *x, 0) };
        let mut want = entries;
        want.sort_by(|a, b| key(&a.0).partial_cmp(&key(&b.0)).unwrap().then(a.1.cmp(&b.1)));
        want.dedup();
        prop_assert_eq!(got, want);
    }

    /// Every decoder a reader calls, given checksummed mutations of valid pieces and arbitrary
    /// bytes: an error or a value, never a panic.
    #[test]
    fn checksummed_forged_pieces_never_panic(at in any::<usize>(), flip in any::<u8>(), junk in proptest::collection::vec(any::<u8>(), 0..200)) {
        for (bytes, kind) in [(sample_text(), FileKind::TextIndex), (sample_equality(), FileKind::EqualityIndex), (sample_numeric(), FileKind::NumericIndex)] {
            let f = tail(&bytes, kind);
            let dir = bytes[f.dir_offset as usize..][..f.dir_len as usize].to_vec();
            for d in [checksummed(dir.clone(), at, flip), checksummed(junk.clone(), 0, 0)] {
                let mut f2 = f;
                f2.dir_len = d.0.len() as u32;
                f2.dir_crc = d.1;
                let _ = Lexicon::decode(&d.0, &f2);
                let _ = NumericDirectory::decode(&d.0, &f2);
            }
            let mut forged_footer = bytes[bytes.len() - IndexFooter::LEN..].to_vec();
            let i = at % (IndexFooter::LEN - 8);
            forged_footer[i] ^= flip.max(1);
            let crc = crc32c::crc32c(&forged_footer[..IndexFooter::LEN - 8]);
            forged_footer[IndexFooter::LEN - 8..IndexFooter::LEN - 4].copy_from_slice(&crc.to_le_bytes());
            let _ = IndexFooter::decode(&forged_footer, bytes.len() as u64, kind);
            if kind == FileKind::NumericIndex {
                let nd = NumericDirectory::decode(&dir, &f).unwrap();
                for b in &nd.blocks {
                    let block = bytes[b.offset as usize..][..b.byte_len() as usize].to_vec();
                    for (data, crc) in [checksummed(block, at, flip), checksummed(junk.clone(), 0, 0)] {
                        let r = NumericBlockRef { crc, count: (data.len() / 12) as u32, ..*b };
                        let _ = decode_numeric_block(&data, &r, f.rowset_len);
                    }
                }
                continue;
            }
            let lex = lexicon(&bytes, &f);
            for i in 0..lex.pages.len() {
                let r = &lex.pages[i];
                let pg = bytes[r.offset as usize..][..r.len as usize].to_vec();
                for (data, crc) in [checksummed(pg, at, flip), checksummed(junk.clone(), 0, 0)] {
                    let mut l = lex.clone();
                    l.pages[i].len = data.len() as u32;
                    l.pages[i].crc = crc;
                    if let Ok(page) = l.decode_page(i, &data) {
                        let _ = page.get(b"cat");
                        let _ = page.keys();
                    }
                }
                for e in page(&bytes, &lex, i, f.rowset_len).entries() {
                    let payload = bytes[e.offset as usize..][..e.len as usize].to_vec();
                    for (data, _) in [checksummed(payload, at, flip), checksummed(junk.clone(), 0, 0)] {
                        if kind == FileKind::EqualityIndex {
                            let e2 = TermEntry { len: data.len() as u32, crc: crc32c::crc32c(&data), ..*e };
                            let _ = decode_bitmap(&data, &e2, f.rowset_len);
                            continue;
                        }
                        let e2 = TermEntry { len: data.len() as u32, ..*e };
                        let Ok(n) = tail_len(&data, &e2) else { continue };
                        let t = &data[data.len() - n..];
                        let e3 = TermEntry { crc: crc32c::crc32c(t), ..e2 };
                        for tier in decode_tiers(t, &e3, f.block_size, f.rowset_len).unwrap_or_default() {
                            for (j, (s, &at)) in tier.skips.iter().zip(&tier.starts).enumerate() {
                                let at = at as usize;
                                let end = (at + s.len as usize).min(data.len());
                                let s2 = SkipEntry { crc: crc32c::crc32c(&data[at..end]), len: (end - at) as u32, ..*s };
                                let _ = decode_postings_block(&data[at..end], &s2, block_postings(tier.count, f.block_size, j), None);
                            }
                        }
                    }
                }
            }
        }
    }
}

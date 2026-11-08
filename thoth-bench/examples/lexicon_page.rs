//! What a lexicon cache miss costs past its read (thoth-ng-q9o): decoding one 16 KiB lexicon
//! page, and a lookup in a decoded page, over the soak's vocabulary and over random words:
//! `cargo run --release -p thoth-bench --example lexicon_page`. Prints one `RESULT` line per
//! vocabulary.
use std::hint::black_box;
use std::time::Instant;
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_format::{
    encode_bitmap, encode_term_index, FileHeader, FileKind, IndexFooter, Lexicon, LexiconPage,
};

/// The default `text_index.lexicon_page_bytes`.
const PAGE_BYTES: u32 = 16 * 1024;
const WORDS: usize = 50_000;
const ROUNDS: usize = 20;

fn run(name: &str, mut words: Vec<String>) {
    words.sort();
    words.dedup();
    let header = FileHeader {
        tenant_id: 1,
        collection_id: 1,
        origin_shard_id: 1,
        pack_id: 0,
        first_seq: 1,
        block_codec: 0,
    };
    let footer = IndexFooter {
        field_id: 1,
        rowset_id: 1,
        rowset_len: 1,
        doc_count: 1,
        ..Default::default()
    };
    let one = encode_bitmap(&[0u32].into_iter().collect(), 1).unwrap();
    let terms: Vec<(&[u8], _)> = words.iter().map(|w| (w.as_bytes(), &one)).collect();
    let bytes =
        encode_term_index(FileKind::EqualityIndex, header, footer, PAGE_BYTES, &terms).unwrap();
    let f = IndexFooter::decode(
        &bytes[bytes.len() - IndexFooter::LEN..],
        bytes.len() as u64,
        FileKind::EqualityIndex,
    )
    .unwrap();
    let lex = Lexicon::decode(&bytes[f.dir_offset as usize..][..f.dir_len as usize], &f).unwrap();
    let raw: Vec<&[u8]> = lex
        .pages
        .iter()
        .map(|p| &bytes[p.offset as usize..][..p.len as usize])
        .collect();
    let decode = |i: usize| -> LexiconPage { lex.decode_page(i, raw[i]).unwrap() };
    let t = Instant::now();
    for _ in 0..ROUNDS {
        for i in 0..raw.len() {
            black_box(decode(i));
        }
    }
    let decode_us = t.elapsed().as_secs_f64() * 1e6 / (ROUNDS * raw.len()) as f64;
    let pages: Vec<LexiconPage> = (0..raw.len()).map(decode).collect();
    // Every word, and as many absent ones beside them, each looked up on its own page.
    let probes: Vec<(usize, Vec<u8>)> = words
        .iter()
        .flat_map(|w| [w.clone().into_bytes(), format!("{w}~").into_bytes()])
        .map(|k| (lex.page_for(&k).unwrap(), k))
        .collect();
    let t = Instant::now();
    let mut found = 0;
    for _ in 0..ROUNDS {
        for (i, k) in &probes {
            found += usize::from(black_box(pages[*i].get(k)).is_some());
        }
    }
    let get_ns = t.elapsed().as_secs_f64() * 1e9 / (ROUNDS * probes.len()) as f64;
    assert_eq!(found, ROUNDS * words.len());
    let heap: usize = pages
        .iter()
        .map(|p| p.allocations().iter().sum::<usize>())
        .sum();
    println!(
        "RESULT vocab={name} terms={} pages={} terms_per_page={:.0} decode_us_per_page={decode_us:.1} \
         get_ns={get_ns:.1} heap_bytes_per_page={:.0}",
        words.len(),
        raw.len(),
        words.len() as f64 / raw.len() as f64,
        heap as f64 / raw.len() as f64,
    );
}

fn main() {
    let soak = Dataset::new(42, WORDS, 1.0, 16, 16);
    let mut x = 42;
    let mut soak_words: Vec<String> = Vec::new();
    while soak_words.len() < WORDS * 20 {
        soak_words.push(soak.word(&mut x).to_owned());
    }
    run("soak", soak_words);
    let random = (0..WORDS)
        .map(|_| {
            x = splitmix(x);
            let len = 3 + (x % 10) as usize;
            (0..len)
                .map(|j| (b'a' + ((x >> (5 * j)) % 26) as u8) as char)
                .collect()
        })
        .collect();
    run("random", random);
}

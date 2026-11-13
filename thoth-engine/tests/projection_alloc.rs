//! A Segment build of a pathological record holds no more than the worker share it is charged
//! (thoth-ng-ds2.29, ds2.69). Its own test binary: it counts every allocation through a global
//! allocator.
mod common;
use common::derived::*;
use common::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{Deriver, Step};
use thoth_engine::search::{AnalyzerConfig, IndexDefinition, Searcher};
use thoth_format::{PayloadEncoding, Projected, Put, RecordBody};

struct Peak;
static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
unsafe impl GlobalAlloc for Peak {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let n = NOW.fetch_add(l.size(), Relaxed) + l.size();
        PEAK.fetch_max(n, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        NOW.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static A: Peak = Peak;

/// The default chunk size, and one Pack for whatever the test appends.
fn config() -> EngineConfig {
    let mut c = derived_config(64);
    c.projection.chunk_bytes = EngineConfig::default().projection.chunk_bytes;
    c.log.seal_size_bytes = 1 << 30;
    c
}

fn put(pk: Vec<u8>, payload: Vec<u8>) -> RecordBody {
    RecordBody::Put(Put {
        pk,
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload,
    })
}

/// Builds the one Segment of `small` Puts `{1: 4000 bytes of text}`, then one Put
/// `{0: [0; n], 1: "title"}` (one byte per array item), indexed by `definitions`; returns the
/// bytes the step held at its peak beyond what was live before it, and the large Put's field 0
/// row.
fn build(
    c: &EngineConfig,
    small: usize,
    n: usize,
    definitions: Vec<IndexDefinition>,
) -> (usize, String) {
    build_of(c, small, n, &[0x00], definitions)
}

/// [`build`], with each of the large Put's `n` array items the CBOR `item`.
fn build_of(
    c: &EngineConfig,
    small: usize,
    n: usize,
    item: &[u8],
    definitions: Vec<IndexDefinition>,
) -> (usize, String) {
    // One build at a time: the counts are global.
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let h = harness_with(c.clone());
    let shard = h.open_real();
    for b in 0..small.div_ceil(1000) {
        let puts = (b * 1000..small.min(b * 1000 + 1000))
            .map(|i| {
                let mut text = vec![0xa1, 0x01, 0x79, 0x0f, 0xa0];
                text.resize(text.len() + 4000, b'a' + (i % 26) as u8);
                put(format!("s{i}").into_bytes(), text)
            })
            .collect();
        append(&shard, &format!("small{b}"), puts).unwrap();
    }
    let mut payload = vec![0xa2, 0x00, 0x9a];
    payload.extend_from_slice(&(n as u32).to_be_bytes());
    payload.extend(item.iter().cycle().take(n * item.len()));
    payload.extend_from_slice(&[0x01, 0x65]);
    payload.extend_from_slice(b"title");
    append(&shard, "op", vec![put(b"k".to_vec(), payload)]).unwrap();
    seal_now(&h, &shard);
    let large = shard.committed_seq() - 1;
    let searcher = Searcher::new(&shard, definitions, &h.config).unwrap();
    let pool = shard.index_build_pool();
    let mut d = Deriver::new(&shard, pool, searcher.builders(), h.config.clone()).unwrap();
    let base = NOW.load(Relaxed);
    PEAK.store(base, Relaxed);
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    let extra = PEAK.load(Relaxed) - base;
    let pin = shard.pin();
    let chunk = pin.manifest().projections.last().unwrap();
    let p = shard.derived_files().field(chunk, 0).unwrap().unwrap();
    let row = match p.get(large).unwrap() {
        Projected::Multi(vs) => format!("{} values", vs.len()),
        other => format!("{other:?}"),
    };
    (extra, row)
}

fn report(c: &EngineConfig, what: &str, extra: usize, row: &str) {
    eprintln!(
        "{what}: peak {} MiB beyond the live heap, share {} MiB, chunk {} MiB: {row}",
        extra >> 20,
        c.memory.index_build_worker_bytes >> 20,
        c.projection.chunk_bytes >> 20,
    );
}

/// Projected, each item is a type byte, a 4-byte end and 8 data bytes, and decoding the
/// payload first builds a `Value` per item: 50 times an 8 MiB payload before ds2.29. One that
/// fits a chunk is projected within the share; a larger one gets invalid rows instead.
#[test]
fn projecting_an_array_of_small_ints_holds_at_most_the_worker_share() {
    let c = config();
    let share = c.memory.index_build_worker_bytes as usize;
    for (n, expected) in [
        (140_000, "140000 values".to_string()),
        (8 << 20, "Invalid".to_string()),
    ] {
        let (extra, row) = build(&c, 0, n, vec![]);
        report(&c, &format!("{n} items"), extra, &row);
        assert_eq!(row, expected);
        assert!(extra <= share, "{n} items: {} MiB held", extra >> 20);
    }
}

/// A maximal record, after Puts that nearly fill a chunk, is held once (its read buffer becomes
/// its payload), beside the chunk but never the chunk's encoding: within the share. Before
/// ds2.69 the read held the block and the decoded Put, and the Put flushed the chunk: 2x the
/// record and twice the chunk, 127 MiB alone and 158 MiB after the chunk (94 MiB with the
/// record read once but the chunk still written beside it).
#[test]
fn a_maximal_record_after_a_nearly_full_chunk_is_built_within_the_worker_share() {
    let c = config();
    let share = c.memory.index_build_worker_bytes as usize;
    let maximal = (64 << 20) - (64 << 10);
    for (small, n) in [(0, maximal), (3900, maximal), (3900, 8 << 20)] {
        let (extra, row) = build(&c, small, n, vec![]);
        report(&c, &format!("{small} Puts, then {n} items"), extra, &row);
        assert_eq!(row, "Invalid");
        assert!(extra <= share, "{small} then {n}: {} MiB held", extra >> 20);
    }
}

/// An index on a short field of a large payload decodes that field only: before ds2.69 each
/// build decoded the whole payload into a `Value` tree, 408 MiB for an 8 MiB array beside a
/// text index on the title (3.2 GiB at 64 MiB).
#[test]
fn indexing_a_short_field_beside_a_large_array_holds_at_most_the_worker_share() {
    let c = config();
    let share = c.memory.index_build_worker_bytes as usize;
    for (what, definition) in [
        ("text", IndexDefinition::text(1, AnalyzerConfig::default())),
        ("filter", IndexDefinition::filter(1)),
    ] {
        let (extra, row) = build(&c, 0, 8 << 20, vec![definition]);
        report(&c, &format!("{what} index on the title"), extra, &row);
        assert!(extra <= share, "{what}: {} MiB held", extra >> 20);
    }
}

/// A filter index on a field of millions of small items takes them one at a time, spilling
/// mid-Put whenever its memory is half full. Before ds2.71 it built every item as a `Value`
/// (32 B each, uncharged), then pushed them all before spilling, one entry per push past half
/// its share (quadratic), and failed over its share on every retry: the Shard's builds stalled.
#[test]
fn a_filter_index_on_millions_of_small_items_is_built_within_the_worker_share() {
    let c = config();
    let share = c.memory.index_build_worker_bytes as usize;
    let n = 8 << 20;
    let (extra, row) = build(&c, 0, n, vec![IndexDefinition::filter(0)]);
    report(&c, &format!("filter index on {n} items"), extra, &row);
    assert!(extra <= share, "{n} items: {} MiB held", extra >> 20);
}

/// A text index on a field of millions of short strings analyses them one at a time as they
/// are decoded; their term counts are charged as they grow. Before ds2.71 each analysis built
/// every string as a `Value` first (32 B each, uncharged, per analysis thread).
#[test]
fn a_text_index_on_millions_of_short_strings_is_built_within_the_worker_share() {
    let c = config();
    let share = c.memory.index_build_worker_bytes as usize;
    // "fox": 4 bytes an item.
    let n = 2 << 20;
    let definitions = vec![IndexDefinition::text(0, AnalyzerConfig::default())];
    let (extra, row) = build_of(&c, 0, n, b"\x63fox", definitions);
    report(&c, &format!("text index on {n} strings"), extra, &row);
    assert!(extra <= share, "{n} strings: {} MiB held", extra >> 20);
}

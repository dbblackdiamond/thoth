//! A Projection build of a pathological record holds no more than the worker share it is
//! charged (thoth-ng-ds2.29). Its own test binary: it counts every allocation through a global
//! allocator.
mod common;
use common::derived::*;
use common::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{Deriver, Step};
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

/// Builds the Segment of one Put `{0: [0; n], 1: "title"}`, one byte per array item; returns
/// the bytes the step held at its peak beyond what was live before it, and field 0's row.
fn build(c: &EngineConfig, n: usize) -> (usize, String) {
    let h = harness_with(c.clone());
    let shard = h.open_real();
    let mut payload = vec![0xa2, 0x00, 0x9a];
    payload.extend_from_slice(&(n as u32).to_be_bytes());
    payload.resize(payload.len() + n, 0x00);
    payload.extend_from_slice(&[0x01, 0x65]);
    payload.extend_from_slice(b"title");
    let put = RecordBody::Put(Put {
        pk: b"k".to_vec(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload,
    });
    append(&shard, "op", vec![put]).unwrap();
    seal_now(&h, &shard);
    let mut d = Deriver::new(&shard, shard.index_build_pool(), vec![], h.config.clone()).unwrap();
    let base = NOW.load(Relaxed);
    PEAK.store(base, Relaxed);
    assert!(matches!(d.step().unwrap(), Step::Built { .. }));
    let extra = PEAK.load(Relaxed) - base;
    let pin = shard.pin();
    let chunk = &pin.manifest().projections[0];
    let p = shard.derived_files().field(chunk, 0).unwrap().unwrap();
    let row = match p.get(chunk.first_put_seq).unwrap() {
        Projected::Multi(vs) => format!("{} values", vs.len()),
        other => format!("{other:?}"),
    };
    (extra, row)
}

/// Projected, each item is a type byte, a 4-byte end and 8 data bytes, and decoding the
/// payload first builds a `Value` per item: 50 times an 8 MiB payload before ds2.29. One that
/// fits a chunk is projected within the share; a larger one gets invalid rows instead.
#[test]
fn projecting_an_array_of_small_ints_holds_at_most_the_worker_share() {
    let mut c = derived_config(64);
    c.projection.chunk_bytes = EngineConfig::default().projection.chunk_bytes;
    let share = c.memory.index_build_worker_bytes as usize;
    for (n, expected) in [
        (140_000, "140000 values".to_string()),
        (8 << 20, "Invalid".to_string()),
    ] {
        let (extra, row) = build(&c, n);
        eprintln!(
            "{n} items: peak {} MiB beyond the live heap, share {} MiB, chunk {} MiB: {row}",
            extra >> 20,
            share >> 20,
            c.projection.chunk_bytes >> 20,
        );
        assert_eq!(row, expected);
        assert!(extra <= share, "{n} items: {} MiB held", extra >> 20);
    }
}

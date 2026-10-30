//! Validating a payload at ingest holds a bounded multiple of its size (ds2.5-follow review 1).
//! Its own test binary: it counts every allocation through a global allocator.
mod common;
use common::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use thoth_format::{PayloadEncoding, Put, RecordBody};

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

/// `{0: [0, 0, …]}`: 8 MiB of input, one byte per array item. The refusal is cheap, but a
/// valid payload of this shape is decoded into a `Value` tree inside `prepare`, before any
/// ingest budget is taken.
#[test]
fn validating_a_payload_holds_a_bounded_multiple_of_its_size() {
    let h = harness();
    let shard = h.open_real();
    let n = 8 << 20;
    let mut payload = vec![0xa1, 0x00, 0x9a];
    payload.extend_from_slice(&(n as u32).to_be_bytes());
    payload.resize(payload.len() + n, 0x00);
    let put = RecordBody::Put(Put {
        pk: b"k".to_vec(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload,
    });
    let base = NOW.load(Relaxed);
    PEAK.store(base, Relaxed);
    append(&shard, "op", vec![put]).unwrap();
    let extra = PEAK.load(Relaxed) - base;
    eprintln!(
        "peak extra during append: {} MiB for an 8 MiB payload",
        extra >> 20
    );
    assert!(
        extra < 64 << 20,
        "{} MiB held for an 8 MiB payload",
        extra >> 20
    );
}

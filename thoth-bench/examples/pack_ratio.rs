//! What lz4 (and zstd 3) save on compaction's Pack blocks (thoth-ng-dcg): Put frames cut into
//! blocks as `PackBuilder` cuts them (64 KiB min, 256 KiB max), each block compressed alone, and
//! each frame alone for comparison, and the payloads and the rest of the frames (the f16 vector,
//! mostly) apart. `soak N`: the soak's documents. `cohere FBIN TEXTS N`: rows of a Cohere
//! `base.fbin` with the texts of `TEXTS` (each `u32 len | utf8`, little-endian, made from
//! `corpus.jsonl` beforehand).
use std::io::Read;
use thoth_bench::dataset::Dataset;
use thoth_format::{encode_payload, InlineVector, LogRecord, PayloadEncoding, Put, RecordBody};

#[derive(Default)]
struct Sum {
    raw: u64,
    lz4: u64,
    zstd: u64,
}

impl Sum {
    fn add(&mut self, raw: &[u8]) {
        self.raw += raw.len() as u64;
        self.lz4 += lz4_flex::block::compress(raw).len().min(raw.len()) as u64;
        self.zstd += zstd::bulk::compress(raw, 3).unwrap().len().min(raw.len()) as u64;
    }

    fn print(&self, what: &str) {
        let saved = |n: u64| 100.0 * (1.0 - n as f64 / self.raw as f64);
        println!(
            "{what:>24}: {:>12} B raw, lz4 saves {:.1}%, zstd3 {:.1}%",
            self.raw,
            saved(self.lz4),
            saved(self.zstd)
        );
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let docs: Box<dyn Iterator<Item = (String, Vec<f32>)>> = match args[0].as_str() {
        "soak" => {
            let n: u64 = args[1].parse().unwrap();
            let data = Dataset::new(42, 50_000, 1.0, 1024, 16);
            Box::new((0..n).map(move |d| {
                let x = 42 ^ d.wrapping_mul(0xA24B_AED4_963E_E407);
                (
                    data.text(&mut { x }, 1000),
                    data.vector(&mut (x ^ 0x5EC7_5EC7)),
                )
            }))
        }
        _ => {
            let fbin = thoth_bench::vectors::Fbin::open(args[1].as_ref()).unwrap();
            let mut texts = std::io::BufReader::new(std::fs::File::open(&args[2]).unwrap());
            let n: usize = args[3].parse().unwrap();
            Box::new((0..n).map(move |i| {
                let mut len = [0u8; 4];
                texts.read_exact(&mut len).unwrap();
                let mut t = vec![0u8; u32::from_le_bytes(len) as usize];
                texts.read_exact(&mut t).unwrap();
                (String::from_utf8(t).unwrap(), fbin.row(i).to_vec())
            }))
        }
    };
    let mut sums: [Sum; 4] = Default::default();
    let mut parts: [Vec<u8>; 3] = Default::default();
    let flush = |sums: &mut [Sum; 4], parts: &mut [Vec<u8>; 3]| {
        for (sum, part) in sums.iter_mut().zip(parts.iter_mut()) {
            sum.add(part);
            part.clear();
        }
    };
    for (i, (text, vector)) in docs.enumerate() {
        let payload = encode_payload(&[(1, ciborium::Value::Text(text))]);
        let mut frame = Vec::new();
        LogRecord {
            seq: i as u64 + 1,
            body: RecordBody::Put(Put {
                pk: format!("doc-{i:010}").into_bytes(),
                vectors: vec![InlineVector::f32(4, vector)],
                payload_encoding: PayloadEncoding::Cbor,
                payload: payload.clone(),
            }),
        }
        .encode(&mut frame)
        .unwrap();
        sums[3].add(&frame);
        if parts[0].len() + frame.len() > 256 << 10 {
            flush(&mut sums, &mut parts);
        }
        parts[0].extend_from_slice(&frame);
        // The payload ends the frame (F7).
        parts[1].extend_from_slice(&payload);
        parts[2].extend_from_slice(&frame[..frame.len() - payload.len()]);
        if parts[0].len() >= 64 << 10 {
            flush(&mut sums, &mut parts);
        }
    }
    flush(&mut sums, &mut parts);
    for (sum, what) in sums.iter().zip([
        "64 KiB blocks",
        "payloads, per block",
        "rest (vector), per block",
        "each frame alone",
    ]) {
        sum.print(what);
    }
}

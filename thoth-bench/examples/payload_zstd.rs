//! What a zstd payload_encoding would cost and save (thoth-ng-9gv): each Put's CBOR payload
//! compressed alone, as prepare() would on the caller's thread, and payloads concatenated into
//! 64 KiB blocks for comparison, at zstd levels 1 and 3. Prints the ratio, compress and
//! decompress MB/s, and microseconds per Put. `soak N`: the soak's payloads (1000 B of Zipfian
//! text, as `soak.rs` builds them). `lines N`: the first N lines of stdin, one text each.
use std::io::BufRead;
use std::time::Instant;
use thoth_bench::dataset::Dataset;
use thoth_format::encode_payload;

fn payload(text: String, doc: u64) -> Vec<u8> {
    encode_payload(&[
        (1, ciborium::Value::Text(text)),
        (2, ciborium::Value::Integer((doc / 1000).into())),
        (3, ciborium::Value::Integer(0.into())),
    ])
}

/// Compresses each unit with a reused context, then decompresses each, timing both passes.
fn measure(what: &str, units: &[Vec<u8>], level: i32) {
    let raw: usize = units.iter().map(Vec::len).sum();
    let mut c = zstd::bulk::Compressor::new(level).unwrap();
    let t = Instant::now();
    let packed: Vec<Vec<u8>> = units.iter().map(|u| c.compress(u).unwrap()).collect();
    let ct = t.elapsed().as_secs_f64();
    let stored: usize = packed.iter().map(Vec::len).sum();
    let mut d = zstd::bulk::Decompressor::new().unwrap();
    let t = Instant::now();
    let mut back = 0;
    for (p, u) in packed.iter().zip(units) {
        back += d.decompress(p, u.len()).unwrap().len();
    }
    let dt = t.elapsed().as_secs_f64();
    assert_eq!(back, raw, "every unit decompresses whole");
    let mb = raw as f64 / 1e6;
    println!(
        "{what:>16} zstd-{level}: {} units, {raw} B raw, ratio {:.3}, compress {:.0} MB/s \
         ({:.2} us/unit), decompress {:.0} MB/s ({:.2} us/unit)",
        units.len(),
        stored as f64 / raw as f64,
        mb / ct,
        ct * 1e6 / units.len() as f64,
        mb / dt,
        dt * 1e6 / units.len() as f64,
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let n: usize = args[1].parse().unwrap();
    let payloads: Vec<Vec<u8>> = match args[0].as_str() {
        "soak" => {
            let data = Dataset::new(42, 50_000, 1.0, 16, 4);
            (0..n as u64)
                .map(|d| {
                    let mut x = 42 ^ d.wrapping_mul(0xA24B_AED4_963E_E407);
                    payload(data.text(&mut x, 1000), d)
                })
                .collect()
        }
        _ => (std::io::stdin().lock().lines())
            .take(n)
            .enumerate()
            .map(|(d, l)| payload(l.unwrap(), d as u64))
            .collect(),
    };
    let mut blocks = vec![Vec::new()];
    for p in &payloads {
        if blocks.last().unwrap().len() >= 64 << 10 {
            blocks.push(Vec::new());
        }
        blocks.last_mut().unwrap().extend_from_slice(p);
    }
    for level in [1, 3] {
        measure("per Put", &payloads, level);
        measure("64 KiB blocks", &blocks, level);
    }
}

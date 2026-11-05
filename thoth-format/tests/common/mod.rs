//! Loads hand-annotated hex fixtures: `#` starts a comment, whitespace is ignored.
use std::path::PathBuf;

#[allow(dead_code)]
pub fn golden(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let digits: String = text
        .lines()
        .map(|l| l.split('#').next().unwrap())
        .flat_map(|l| l.chars().filter(|c| !c.is_whitespace()))
        .collect();
    assert!(
        digits.len().is_multiple_of(2),
        "{name}: odd number of hex digits"
    );
    (0..digits.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&digits[i..i + 2], 16).unwrap_or_else(|e| panic!("{name}: {e}"))
        })
        .collect()
}

/// Builds a frame with correct CRCs around arbitrary `tag | seq | body` bytes, so tests and
/// fuzzing reach the content checks that sit behind the CRCs.
#[allow(dead_code)]
pub fn forge_frame(tag: u8, seq: u64, body: &[u8]) -> Vec<u8> {
    let mut inner = vec![tag];
    inner.extend_from_slice(&seq.to_le_bytes());
    inner.extend_from_slice(body);
    let len = (inner.len() as u32).to_le_bytes();
    let len_crc = crc32c::crc32c(&len);
    let crc = crc32c::crc32c(&inner);
    [&len[..], &len_crc.to_le_bytes(), &crc.to_le_bytes(), &inner].concat()
}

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

/// Where a raw-vector Projection's fields place its meta CRC, and its row length: `None` if
/// they place either outside `b`.
#[allow(dead_code)]
pub fn vector_meta_end(b: &[u8]) -> Option<(usize, usize)> {
    const HEADER: usize = 64;
    let u32_at = |at: usize| {
        b.get(at..at + 4)
            .map(|x| u32::from_le_bytes(x.try_into().unwrap()) as usize)
    };
    let meta_end = HEADER + 36 + u32_at(HEADER + 28)? + u32_at(HEADER + 32)?;
    (meta_end + 4 <= b.len()).then_some((meta_end, 4 * u32_at(HEADER + 4)?))
}

/// Recomputes a raw-vector Projection's meta CRC and every row's CRC (an all-zero row, a dense
/// absent one, stays zero) wherever its fields place them, so a forged file reaches the checks
/// behind the CRCs.
#[allow(dead_code)]
pub fn reseal_vectors(b: &mut [u8]) {
    let Some((meta_end, row)) = vector_meta_end(b) else {
        return;
    };
    let crc = crc32c::crc32c(&b[64..meta_end]);
    b[meta_end..meta_end + 4].copy_from_slice(&crc.to_le_bytes());
    for r in b[meta_end + 4..].chunks_exact_mut(row + 4) {
        if r.iter().any(|&x| x != 0) {
            let crc = crc32c::crc32c(&r[..row]);
            r[row..].copy_from_slice(&crc.to_le_bytes());
        }
    }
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

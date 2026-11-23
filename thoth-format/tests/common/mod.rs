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

/// A Put frame of `head` (`pk_len u16 | pk | count u8 | entries`), its head CRC, then `rest`
/// (values, payload encoding and payload), every CRC correct, so a forgery reaches the content
/// checks behind them.
#[allow(dead_code)]
pub fn forge_put(seq: u64, head: &[u8], rest: &[u8]) -> Vec<u8> {
    let mut covered = vec![0x02];
    covered.extend_from_slice(&seq.to_le_bytes());
    covered.extend_from_slice(head);
    let crc = crc32c::crc32c(&covered).to_le_bytes();
    forge_frame(0x02, seq, &[head, &crc, rest].concat())
}

/// Recomputes a field Projection's granule CRCs and meta CRC from its own counts, so a forgery
/// reaches the checks behind them. False, changing nothing, when the counts do not describe a
/// file of exactly this length (the decoders then see a bad CRC or a short file).
#[allow(dead_code)]
pub fn reseal_projection(b: &mut [u8]) -> bool {
    let word = |at: usize| u64::from(u32::from_le_bytes(b[64 + at..68 + at].try_into().unwrap()));
    if b.len() < 108 {
        return false;
    }
    let (rows, values, data, present, granule) = (word(20), word(24), word(28), word(32), word(36));
    let columns = 5 * (rows + values) + data;
    let table = 104 + present;
    let Some(at) = columns
        .checked_div(granule)
        .map(|_| table + 4 * columns.div_ceil(granule) + 4)
        .filter(|at| at + columns == b.len() as u64)
    else {
        return false;
    };
    let (table, at) = (table as usize, at as usize);
    let (meta, cols) = b.split_at_mut(at);
    for (g, crc) in cols
        .chunks(granule as usize)
        .zip(meta[table..].as_chunks_mut::<4>().0)
    {
        *crc = crc32c::crc32c(g).to_le_bytes();
    }
    let crc = crc32c::crc32c(&meta[64..at - 4]);
    meta[at - 4..].copy_from_slice(&crc.to_le_bytes());
    true
}

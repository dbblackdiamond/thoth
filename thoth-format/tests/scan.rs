//! Positional recovery: an invalid frame with no valid frame after it is a torn tail; a valid
//! frame after an invalid one is corruption.
mod common;
use common::golden;
use thoth_format::*;

const FIXTURES: [&str; 3] = [
    "record_batch_start.hex",
    "record_put.hex",
    "record_batch_commit.hex",
];

fn log() -> (Vec<u8>, Vec<usize>) {
    let mut buf = Vec::new();
    let mut offsets = Vec::new();
    for f in FIXTURES {
        offsets.push(buf.len());
        buf.extend_from_slice(&golden(f));
    }
    (buf, offsets)
}

fn scan(buf: &[u8]) -> (Vec<(usize, u64)>, FrameScan) {
    let mut seen = Vec::new();
    let result = scan_frames(buf, |offset, record| seen.push((offset, record.seq)));
    (seen, result)
}

#[test]
fn a_clean_log_scans_to_its_end() {
    let (buf, offsets) = log();
    let (seen, result) = scan(&buf);
    assert_eq!(
        seen,
        vec![(offsets[0], 1000), (offsets[1], 1001), (offsets[2], 1006)]
    );
    assert_eq!(
        result,
        FrameScan {
            valid_len: buf.len(),
            tail: Tail::Clean
        }
    );
    assert_eq!(
        scan(&[]).1,
        FrameScan {
            valid_len: 0,
            tail: Tail::Clean
        }
    );
}

#[test]
fn a_torn_last_frame_is_a_torn_tail_at_every_cut() {
    let (buf, offsets) = log();
    for cut in offsets[2] + 1..buf.len() {
        let (seen, result) = scan(&buf[..cut]);
        assert_eq!(seen.len(), 2, "cut {cut}");
        assert_eq!(
            result,
            FrameScan {
                valid_len: offsets[2],
                tail: Tail::Torn
            },
            "cut {cut}"
        );
    }
}

#[test]
fn a_zero_filled_tail_is_torn() {
    // Filesystems may extend the size before the data lands, leaving zeros after a power cut.
    let (mut buf, _) = log();
    let valid = buf.len();
    buf.resize(valid + 4096, 0);
    assert_eq!(
        scan(&buf).1,
        FrameScan {
            valid_len: valid,
            tail: Tail::Torn
        }
    );
}

#[test]
fn garbage_after_the_last_frame_is_torn() {
    let (mut buf, _) = log();
    let valid = buf.len();
    buf.extend((0..300u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8));
    assert_eq!(
        scan(&buf).1,
        FrameScan {
            valid_len: valid,
            tail: Tail::Torn
        }
    );
}

#[test]
fn a_corrupt_frame_followed_by_valid_frames_is_corruption() {
    let (mut buf, offsets) = log();
    buf[offsets[1] + 20] ^= 0x01; // inside the Put's body
    let (seen, result) = scan(&buf);
    assert_eq!(seen.len(), 1, "nothing past the corrupt frame is delivered");
    match result.tail {
        Tail::Corrupt { next_valid, error } => {
            assert_eq!(next_valid, offsets[2]);
            assert!(matches!(error, FormatError::BadCrc { .. }));
        }
        other => panic!("expected corruption, got {other:?}"),
    }
    assert_eq!(result.valid_len, offsets[1]);
}

#[test]
fn a_frame_whose_crcs_pass_after_damage_is_corruption_even_if_it_fails_to_decode() {
    // ds2.31: content failing after both CRCs is a writer bug, never a torn write (F5).
    let (mut buf, offsets) = log();
    buf.truncate(offsets[2] + 5);
    let at = buf.len();
    let body = [0u8; 20]; // tag 0 is no record kind
    let len = (body.len() as u32).to_le_bytes();
    buf.extend_from_slice(&len);
    buf.extend_from_slice(&crc32c::crc32c(&len).to_le_bytes());
    buf.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
    buf.extend_from_slice(&body);
    assert!(LogRecord::decode(&buf[at..]).is_err());
    let result = scan(&buf).1;
    assert_eq!(result.valid_len, offsets[2]);
    assert!(
        matches!(result.tail, Tail::Corrupt { next_valid, .. } if next_valid == at),
        "{result:?}"
    );
}

#[test]
fn a_corrupt_length_mid_log_is_corruption_not_a_torn_tail() {
    let (mut buf, offsets) = log();
    buf[offsets[1] + 1] ^= 0x10; // grow the Put's length past the end of the log
    let result = scan(&buf).1;
    assert!(
        matches!(result.tail, Tail::Corrupt { next_valid, .. } if next_valid == offsets[2]),
        "{result:?}"
    );
}

#[test]
fn whole_frames_takes_the_frames_that_fit_and_refuses_a_damaged_one() {
    let (buf, offsets) = log();
    assert_eq!(whole_frames(&buf), Ok(buf.len()));
    // A cut anywhere keeps exactly the frames before it: a read of an unblocked Pack's block may
    // end mid-frame.
    for cut in 0..buf.len() {
        let whole = offsets.iter().copied().filter(|&o| o <= cut).max().unwrap();
        assert_eq!(whole_frames(&buf[..cut]), Ok(whole), "cut {cut}");
    }
    // A bit flip inside a frame that fits is an error, never a shorter run.
    for i in 0..buf.len() {
        let mut bad = buf.clone();
        bad[i] ^= 0x01;
        assert!(whole_frames(&bad).is_err(), "flip at {i}");
    }
}

//! Record and batch limits are enforced at the API boundary, before anything is appended.
mod common;
use common::*;
use thoth_engine::log::AppendError;
use thoth_format::limits::*;
use thoth_format::{FormatError, RecordBody};

type Case = (
    &'static str,
    Vec<u8>,
    Vec<RecordBody>,
    fn(&AppendError) -> bool,
);

#[test]
fn over_limit_batches_are_refused_with_typed_errors_and_append_nothing() {
    let h = harness();
    let shard = h.open_real();
    let half = vec![0u8; MAX_BATCH_BYTES / 2 + 1];
    let cases: Vec<Case> = vec![
        (
            "pk",
            b"op".to_vec(),
            vec![put(&"k".repeat(MAX_PK_BYTES + 1), b"")],
            |e| matches!(e, AppendError::Refused(FormatError::PkTooLarge { .. })),
        ),
        (
            "delete pk",
            b"op".to_vec(),
            vec![delete(&"k".repeat(MAX_PK_BYTES + 1))],
            |e| matches!(e, AppendError::Refused(FormatError::PkTooLarge { .. })),
        ),
        (
            "record",
            b"op".to_vec(),
            vec![put("a", &vec![0u8; MAX_RECORD_BYTES + 1])],
            |e| matches!(e, AppendError::Refused(FormatError::RecordTooLarge { .. })),
        ),
        (
            "batch bytes",
            b"op".to_vec(),
            vec![put("a", &half), put("b", &half)],
            |e| matches!(e, AppendError::BatchBytesTooLarge { .. }),
        ),
        (
            "batch records",
            b"op".to_vec(),
            vec![delete("a"); MAX_BATCH_RECORDS + 1],
            |e| matches!(e, AppendError::Refused(FormatError::BatchTooLarge { .. })),
        ),
        ("empty op id", vec![], vec![delete("a")], |e| {
            matches!(e, AppendError::EmptyOpId)
        }),
        (
            "op id",
            vec![b'o'; MAX_OP_ID_BYTES + 1],
            vec![delete("a")],
            |e| matches!(e, AppendError::Refused(FormatError::OpIdTooLarge { .. })),
        ),
        (
            "framing",
            b"op".to_vec(),
            vec![RecordBody::BatchCommit(thoth_format::BatchCommit {
                op_id: vec![],
                actual_count: 0,
                batch_crc32c: 0,
                committed_at_ms: 0,
            })],
            |e| matches!(e, AppendError::NotAMutation),
        ),
    ];
    for (case, op_id, mutations, expected) in cases {
        let err = block_on(shard.append_batch(op_id, mutations)).unwrap_err();
        assert!(expected(&err), "{case}: {err}");
    }
    assert_eq!(shard.committed_seq(), 0);

    // Exactly at the limits is accepted.
    let at_limit = vec![delete(&"k".repeat(MAX_PK_BYTES)); MAX_BATCH_RECORDS];
    let ack = block_on(shard.append_batch(vec![b'o'; MAX_OP_ID_BYTES], at_limit)).unwrap();
    assert_eq!(ack.last_seq, MAX_BATCH_RECORDS as u64 + 2);
}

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
                entry: None,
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

fn raw_put(pk: &str, payload: Vec<u8>) -> RecordBody {
    RecordBody::Put(thoth_format::Put {
        pk: pk.as_bytes().to_vec(),
        vectors: vec![],
        payload_encoding: thoth_format::PayloadEncoding::Cbor,
        payload,
    })
}

#[test]
fn a_payload_that_is_not_one_cbor_map_keyed_by_field_id_is_refused_and_appends_nothing() {
    let h = harness();
    let shard = h.open_real();
    let valid = thoth_format::encode_payload(&[(3, ciborium::Value::Bool(true))]);
    let cases: [(&str, Vec<u8>); 5] = [
        ("not CBOR", vec![0xff]),
        ("empty", vec![]),
        ("not a map", vec![0x01]),
        ("a text key", vec![0xa1, 0x61, b'k', 0x01]),
        ("trailing bytes", [&valid[..], &[0x00]].concat()),
    ];
    for (case, payload) in cases {
        // Behind a valid Put, so the refusal is about this one.
        let batch = vec![raw_put("ok", valid.clone()), raw_put("bad", payload)];
        match block_on(shard.append_batch(b"op".to_vec(), batch)) {
            Err(AppendError::Refused(
                FormatError::InvalidPayload(_) | FormatError::TrailingBytes(_),
            )) => {}
            other => panic!("{case}: {other:?}"),
        }
    }
    assert_eq!(shard.committed_seq(), 0, "nothing was appended");
    // A record over its limit is refused for its size before its payload is decoded.
    let huge = raw_put("big", vec![0xff; MAX_RECORD_BYTES + 1]);
    assert!(matches!(
        block_on(shard.append_batch(b"op".to_vec(), vec![huge])),
        Err(AppendError::Refused(FormatError::RecordTooLarge { .. }))
    ));
    block_on(shard.append_batch(b"op".to_vec(), vec![raw_put("ok", valid)])).unwrap();
}

fn hostile_raw(payload: Vec<u8>) -> RecordBody {
    RecordBody::Put(thoth_format::Put {
        pk: b"k".to_vec(),
        vectors: vec![],
        payload_encoding: thoth_format::PayloadEncoding::Cbor,
        payload,
    })
}

/// Hostile shapes: deep nesting, an array claiming 2^64 items, an indefinite map never closed,
/// key bounds. Each is refused (or accepted, for key 65535 and a bignum 3) without a panic.
#[test]
fn hostile_payload_shapes_are_refused_without_panicking() {
    let h = harness();
    let shard = h.open_real();
    let mut deep = vec![0xa1, 0x00];
    deep.extend(std::iter::repeat_n(0x81, 100_000));
    deep.push(0x00);
    let mut huge_claim = vec![0xa1, 0x00, 0x9b];
    huge_claim.extend_from_slice(&u64::MAX.to_be_bytes());
    let cases: Vec<(&str, Vec<u8>, bool)> = vec![
        ("deep nesting", deep, false),
        ("array claiming 2^64 items", huge_claim, false),
        ("indefinite map never closed", vec![0xbf, 0x00, 0x00], false),
        ("key 65535", vec![0xa1, 0x19, 0xff, 0xff, 0x00], true),
        (
            "key 65536",
            vec![0xa1, 0x1a, 0x00, 0x01, 0x00, 0x00, 0x00],
            false,
        ),
        ("key -1", vec![0xa1, 0x20, 0x00], false),
        ("float key", vec![0xa1, 0xf9, 0x3c, 0x00, 0x00], false),
        // A bignum that fits is field 3 for validation and for the Projection decode alike.
        ("bignum key 3", vec![0xa1, 0xc2, 0x41, 0x03, 0x00], true),
        // A tag on the map or on a key is no map keyed by field id, for both paths.
        ("tagged map", vec![0xc0, 0xa0], false),
        ("tagged key", vec![0xa1, 0xc0, 0x03, 0x00], false),
        ("tagged value", vec![0xa1, 0x03, 0xc0, 0x00], true),
    ];
    for (i, (what, payload, ok)) in cases.into_iter().enumerate() {
        let r = append(&shard, &format!("op-{i}"), vec![hostile_raw(payload)]);
        assert_eq!(r.is_ok(), ok, "{what}: {r:?}");
    }
}

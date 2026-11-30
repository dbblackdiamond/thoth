//! A Replica's role and Primary term (clustering design 9.1, 9.3): the Primary term marker,
//! the refusals of a Secondary Replica and of a lower Primary term, and both surviving a
//! restart.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::TAG;
use common::*;
use std::time::Duration;
use thoth_engine::log::{AppendError, RESERVED_OP_ID_PREFIX};
use thoth_engine::manifest::{DeleteJobState, ReplicaRole, ReplicaState};
use thoth_engine::search::{Filter, FilterValue};
use thoth_engine::visibility::{
    submit_delete_job, VisibilityError, VisibilityStep, VisibilityWorker,
};
use thoth_format::{encode_payload, PayloadEncoding, Put, RecordBody};

fn primary(primary_term: u64) -> ReplicaState {
    ReplicaState {
        role: ReplicaRole::PrimaryReplica,
        primary_term,
    }
}

fn secondary(primary_term: u64) -> ReplicaState {
    ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term,
    }
}

fn marker_op(primary_term: u64) -> Vec<u8> {
    [
        RESERVED_OP_ID_PREFIX,
        format!("primary-term-{primary_term}").as_bytes(),
    ]
    .concat()
}

fn marker(primary_term: u64) -> Vec<RecordBody> {
    vec![RecordBody::PrimaryTermMarker { primary_term }]
}

#[test]
fn a_new_primary_term_starts_with_its_marker_once_and_a_log_holding_markers_replays() {
    let h = harness();
    {
        let shard = h.open_real();
        assert_eq!(
            shard.replica(),
            primary(0),
            "never told: the Primary Replica"
        );
        block_on(shard.set_replica(primary(1))).unwrap();
        append(&shard, "a", vec![put("pk-a", b"1")]).unwrap();
        // Demoted and named again under the same Primary term: no second marker.
        block_on(shard.set_replica(secondary(1))).unwrap();
        block_on(shard.set_replica(primary(1))).unwrap();
        seal_now(&h, &shard);
        block_on(shard.set_replica(primary(2))).unwrap();
        append(&shard, "b", vec![put("pk-b", b"2")]).unwrap();
    }
    // The first marker is in a Pack, the second in the active log.
    let shard = h.open_real();
    let batches = committed(&shard);
    let got: Vec<_> = batches
        .iter()
        .map(|b| (b.op_id.clone(), b.mutations.clone()))
        .collect();
    let want = vec![
        (marker_op(1), marker(1)),
        (b"a".to_vec(), vec![put("pk-a", b"1")]),
        (marker_op(2), marker(2)),
        (b"b".to_vec(), vec![put("pk-b", b"2")]),
    ];
    assert_eq!(got, want);
    // The visibility worker and compaction read through them, and compaction keeps them.
    flush_for_compaction(&shard, &h.config);
    let pack = shard.packs()[0].pack_id;
    shard.compact_packs(&[pack]).unwrap();
    assert_eq!(committed(&shard), batches);
    assert!(shard.get(b"pk-a").unwrap().is_some());
    assert!(shard.get(b"pk-b").unwrap().is_some());
}

fn red(pk: &str) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.into(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[(TAG, Value::Text("red".into()))]),
    })
}

fn red_filter() -> Filter {
    Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    }
}

/// Steps until idle; returns the steps.
fn run(w: &mut VisibilityWorker, shard: &thoth_engine::log::Shard) -> Vec<VisibilityStep> {
    let mut steps = Vec::new();
    while steps.last() != Some(&VisibilityStep::Idle) {
        assert!(steps.len() < 100, "never idle: {steps:?}");
        steps.push(w.step(shard).unwrap());
    }
    steps
}

#[test]
fn a_secondary_replica_refuses_client_appends_and_its_visibility_worker_appends_nothing() {
    let h = harness();
    let shard = h.open_real();
    append(&shard, "a", vec![red("pk-a"), red("pk-b")]).unwrap();
    block_on(submit_delete_job(&shard, &h.config, 1, &red_filter())).unwrap();
    block_on(shard.set_replica(secondary(1))).unwrap();

    let refused = |r: Result<_, AppendError>| matches!(r, Err(AppendError::NotPrimaryReplica));
    assert!(refused(append(&shard, "b", vec![put("pk-c", b"3")])));
    let within = shard.append_batch_within(b"b".to_vec(), vec![put("pk-c", b"3")], Duration::ZERO);
    assert!(refused(block_on(within).map(|a| a.ack)));
    let job = block_on(submit_delete_job(&shard, &h.config, 2, &red_filter()));
    assert!(
        matches!(
            job,
            Err(VisibilityError::Append(AppendError::NotPrimaryReplica))
        ),
        "{job:?}"
    );

    // The worker applies the log, and resolves nothing of the pending job.
    let committed = shard.committed_seq();
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    run(&mut w, &shard);
    assert_eq!(w.step(&shard).unwrap(), VisibilityStep::Idle);
    assert_eq!(shard.committed_seq(), committed, "no record appended");
    let m = shard.pin().manifest().clone();
    assert_eq!(m.derived_checkpoints.visibility_seq, committed);
    assert_eq!(m.visibility.pending_jobs.len(), 1);
    assert_eq!(m.visibility.pending_jobs[0].chunks, 0);
    assert!(shard.get(b"pk-a").unwrap().is_some());

    // Named the Primary Replica under a higher Primary term, it resolves the job.
    block_on(shard.set_replica(primary(2))).unwrap();
    run(&mut w, &shard);
    let state = shard
        .pin()
        .manifest()
        .visibility
        .delete_job(1)
        .unwrap()
        .state;
    assert_eq!(state, DeleteJobState::Completed);
    assert!(shard.get(b"pk-a").unwrap().is_none());
}

#[test]
fn an_append_under_a_primary_term_below_the_replicas_is_refused() {
    let h = harness();
    let shard = h.open_real();
    block_on(shard.set_replica(primary(3))).unwrap();
    let under = |primary_term: u64, op_id: &str| {
        let mutations = vec![put(op_id, b"v")];
        let appended = shard.append_batch_under(
            primary_term,
            op_id.as_bytes().to_vec(),
            mutations,
            Duration::ZERO,
        );
        block_on(appended).map(|a| a.ack)
    };
    let stale = under(2, "a");
    assert!(
        matches!(
            stale,
            Err(AppendError::StalePrimaryTerm {
                primary_term: 2,
                current: 3
            })
        ),
        "{stale:?}"
    );
    under(3, "a").unwrap();
    // A higher one is a caller whose Catalog is ahead of this Replica's: not refused (CL5).
    under(4, "b").unwrap();
    let ops: Vec<_> = committed(&shard).into_iter().map(|b| b.op_id).collect();
    assert_eq!(ops, [marker_op(3), b"a".to_vec(), b"b".to_vec()]);
}

#[test]
fn the_role_and_the_primary_term_survive_a_restart() {
    let h = harness();
    {
        let shard = h.open_real();
        block_on(shard.set_replica(secondary(4))).unwrap();
    }
    let shard = h.open_real();
    assert_eq!(shard.replica(), secondary(4));
    assert!(matches!(
        append(&shard, "a", vec![put("pk", b"v")]),
        Err(AppendError::NotPrimaryReplica)
    ));
    let lower = block_on(shard.set_replica(primary(3)));
    assert!(
        matches!(
            lower,
            Err(AppendError::StalePrimaryTerm {
                primary_term: 3,
                current: 4
            })
        ),
        "{lower:?}"
    );
    block_on(shard.set_replica(primary(5))).unwrap();
    drop(shard);
    let shard = h.open_real();
    assert_eq!(shard.replica(), primary(5));
    append(&shard, "a", vec![put("pk", b"v")]).unwrap();
}

#[test]
fn a_shard_written_before_replicas_opens_as_the_primary_replica_at_term_0() {
    let h = harness();
    drop(h.open_real());
    // Rewrite the committed manifest without `replica`, as manifests were before it.
    let current = std::fs::read_to_string(h.root.join("CURRENT")).unwrap();
    let path = h.root.join(current.trim());
    let file = std::fs::read(&path).unwrap();
    let mut body: ciborium::Value = ciborium::from_reader(&file[16..]).unwrap();
    let fields = body.as_map_mut().unwrap();
    let before = fields.len();
    fields.retain(|(k, _)| k.as_text() != Some("replica"));
    assert_eq!(fields.len(), before - 1, "the manifest held `replica`");
    let mut encoded = Vec::new();
    ciborium::into_writer(&body, &mut encoded).unwrap();
    let len = (encoded.len() as u32).to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len), &encoded);
    let out = [&file[..8], &len, &crc.to_le_bytes(), &encoded].concat();
    std::fs::write(&path, out).unwrap();

    let shard = h.open_real();
    assert_eq!(shard.replica(), primary(0));
    append(&shard, "a", vec![put("pk", b"v")]).unwrap();
    let ops: Vec<_> = committed(&shard).into_iter().map(|b| b.op_id).collect();
    assert_eq!(ops, [b"a".to_vec()], "term 0 has no marker");
}

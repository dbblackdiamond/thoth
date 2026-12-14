//! A Replica's role and Primary term (clustering design 9.1, 9.3): the Primary term marker,
//! the refusals of a Secondary Replica and of a lower Primary term, the writer's fence on a
//! demotion, and both surviving a restart.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::TAG;
use common::*;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::clock::{Clock, ManualClock};
use thoth_engine::fs::{FaultFs, RealFs};
use thoth_engine::log::{AppendError, Engine, Shard, ShardIdentity, RESERVED_OP_ID_PREFIX};
use thoth_engine::manifest::{DeleteJobState, ReplicaRole, ReplicaState};
use thoth_engine::search::{Filter, FilterValue};
use thoth_engine::visibility::{
    submit_delete_job, submit_delete_job_within, VisibilityError, VisibilityStep, VisibilityWorker,
};
use thoth_format::{encode_payload, PayloadEncoding, Put, RecordBody};

fn primary(primary_term: u64) -> ReplicaState {
    ReplicaState {
        role: ReplicaRole::PrimaryReplica,
        primary_term,
        ..Default::default()
    }
}

fn secondary(primary_term: u64) -> ReplicaState {
    ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term,
        ..Default::default()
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

const LONG: Duration = Duration::from_secs(60);

#[test]
fn batches_held_in_backpressure_across_a_demotion_are_refused_at_the_writer() {
    let mut config = small_config();
    config.log.group_commit_max_backlog_batches = 1;
    config.validate().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("directories"), config.clone()).unwrap();
    let clock = Arc::new(thoth_engine::clock::ManualClock::new(1_700_000_000_000));
    let open = |shard_id, fs| {
        let root = dir.path().join(format!("shard-{shard_id}"));
        let identity = ShardIdentity {
            shard_id,
            ..IDENTITY
        };
        Arc::new(
            engine
                .open_shard(fs, &root, identity, clock.clone())
                .unwrap(),
        )
    };
    let a = open(1, unsynced_fs());
    let (gate_fs, gate) = GateFs::unsynced();
    let b = open(2, gate_fs);
    append(&a, "a", vec![red("pk-a")]).unwrap();
    // B's Batch, held in its sync, holds the Engine's one backlog unit.
    gate.close();
    let b_batch = {
        let b = Arc::clone(&b);
        std::thread::spawn(move || append(&b, "b", vec![put("pk-b", b"2")]))
    };
    gate.wait_for_blocked(1);
    // A client Batch and a Delete job command pass A's entry checks as the Primary Replica,
    // then wait for that unit across A's demotion.
    let client = {
        let a = Arc::clone(&a);
        std::thread::spawn(move || {
            let held = a.append_batch_within(b"held".to_vec(), vec![put("pk-held", b"3")], LONG);
            block_on(held)
        })
    };
    let job = {
        let (a, config) = (Arc::clone(&a), config.clone());
        std::thread::spawn(move || {
            block_on(submit_delete_job_within(
                &a,
                &config,
                1,
                &red_filter(),
                LONG,
            ))
        })
    };
    eventually("both wait for the backlog", || engine.backlog_queued() == 2);
    let last = block_on(a.set_replica(secondary(0))).unwrap();
    assert_eq!(last, a.committed_seq());
    gate.open(false);
    b_batch.join().unwrap().unwrap();
    let client = client.join().unwrap();
    assert!(
        matches!(client, Err(AppendError::NotPrimaryReplica)),
        "{client:?}"
    );
    let job = job.join().unwrap();
    assert!(
        matches!(
            job,
            Err(VisibilityError::Append(AppendError::NotPrimaryReplica))
        ),
        "{job:?}"
    );
    assert_eq!(
        a.committed_seq(),
        last,
        "nothing committed past the demotion"
    );
    // Neither Op id is remembered: named the Primary Replica again, as a source whose
    // hand-over is not made resumes, it appends them anew.
    assert_eq!(block_on(a.set_replica(primary(0))).unwrap(), last);
    let again = a.append_batch_within(b"held".to_vec(), vec![put("pk-held", b"3")], LONG);
    let again = block_on(again).unwrap();
    assert_eq!((again.ack.first_seq, again.deduped), (last + 1, false));
    block_on(submit_delete_job(&a, &config, 1, &red_filter())).unwrap();
}

#[test]
fn a_demotion_under_appends_returns_the_last_committed_seq_and_nothing_commits_past_it() {
    let h = harness();
    let shard = Arc::new(h.open(unsynced_fs()));
    // Clients and Delete job commands append until the demotion refuses them.
    let mut appenders: Vec<_> = (0..4)
        .map(|t| {
            let shard = Arc::clone(&shard);
            std::thread::spawn(move || {
                let mut acks = Vec::new();
                loop {
                    let op = format!("t{t}-{}", acks.len());
                    let batch = vec![put(&op, b"v")];
                    match block_on(shard.append_batch_within(op.into_bytes(), batch, LONG)) {
                        Ok(appended) => acks.push(appended.ack),
                        Err(e) => break (acks, e),
                    }
                }
            })
        })
        .collect();
    appenders.push({
        let (shard, config) = (Arc::clone(&shard), h.config.clone());
        std::thread::spawn(move || {
            let mut acks = Vec::new();
            loop {
                let job_id = acks.len() as u64 + 1;
                match block_on(submit_delete_job(&shard, &config, job_id, &red_filter())) {
                    Ok(ack) => acks.push(ack),
                    Err(VisibilityError::Append(e)) => break (acks, e),
                    Err(e) => panic!("{e}"),
                }
            }
        })
    });
    eventually("appends under way", || shard.committed_seq() > 300);
    let last = block_on(shard.set_replica(secondary(0))).unwrap();
    let mut acked = 0;
    for t in appenders {
        let (acks, refused) = t.join().unwrap();
        assert!(
            matches!(refused, AppendError::NotPrimaryReplica),
            "{refused:?}"
        );
        assert!(!acks.is_empty());
        let past = acks.iter().find(|a| a.last_seq > last);
        assert_eq!(past, None, "acknowledged past the demotion's Seq {last}");
        acked += acks.len();
    }
    assert_eq!(shard.committed_seq(), last);
    let batches = committed(&shard);
    assert_eq!(
        batches.len(),
        acked,
        "every committed Batch was acknowledged"
    );
    assert_eq!(batches.last().unwrap().last_seq, last);
}

#[test]
fn an_append_under_a_lower_primary_term_that_reaches_the_writer_after_a_new_one_is_refused() {
    let h = harness();
    let (gate_fs, gate) = GateFs::unsynced();
    let shard = Arc::new(h.open(gate_fs));
    block_on(shard.set_replica(primary(1))).unwrap();
    // Primary term 2's marker commits, and the writer with it; the publish waits at the gate.
    gate.close();
    gate.allow(1);
    let promotion = {
        let shard = Arc::clone(&shard);
        std::thread::spawn(move || block_on(shard.set_replica(primary(2))))
    };
    gate.wait_for_blocked(1);
    assert_eq!(shard.replica(), primary(1), "the entry checks pass term 1");
    // Written, it would wait at the gate for its sync.
    let stale = {
        let shard = Arc::clone(&shard);
        std::thread::spawn(move || {
            let batch = vec![put("pk", b"v")];
            block_on(shard.append_batch_under(1, b"stale".to_vec(), batch, LONG)).map(|a| a.ack)
        })
    };
    let stale = join_within(stale, "the stale append refused before its sync");
    assert!(
        matches!(
            stale,
            Err(AppendError::StalePrimaryTerm {
                primary_term: 1,
                current: 2
            })
        ),
        "{stale:?}"
    );
    gate.open(false);
    let last = promotion.join().unwrap().unwrap();
    assert_eq!(last, shard.committed_seq());
    let ops: Vec<_> = committed(&shard).into_iter().map(|b| b.op_id).collect();
    assert_eq!(ops, [marker_op(1), marker_op(2)]);
}

#[test]
fn a_crash_between_the_fence_and_the_publish_reopens_either_role_with_the_log_ending_at_the_fence()
{
    let mut roles = Vec::new();
    for point in [
        "replica.fenced",
        "manifest.synced",
        "manifest.dir_synced",
        "current.synced",
        "current.renamed",
        "current.dir_synced",
    ] {
        let h = harness();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let shard = h.open(fault.clone());
        for i in 0..3 {
            append(
                &shard,
                &format!("op-{i}"),
                vec![put(&format!("pk-{i}"), b"v")],
            )
            .unwrap();
        }
        let last = shard.committed_seq();
        fault.arm_crash_point(point);
        let demoted = block_on(shard.set_replica(secondary(0)));
        assert!(fault.crashed() && demoted.is_err(), "{point}: {demoted:?}");
        // The manifest this process holds is the Primary Replica's; the writer refuses.
        let after = append(&shard, "after", vec![put("pk-after", b"v")]);
        assert!(
            matches!(after, Err(AppendError::NotPrimaryReplica)),
            "{point}: {after:?}"
        );
        drop(shard);
        let shard = h.open(fault.recover());
        let role = shard.replica();
        assert!(
            role == primary(0) || role == secondary(0),
            "{point}: {role:?}"
        );
        roles.push(role);
        assert_eq!(shard.committed_seq(), last, "{point}");
        let ops: Vec<_> = committed(&shard).into_iter().map(|b| b.op_id).collect();
        assert_eq!(ops, [b"op-0", b"op-1", b"op-2"], "{point}");
        // The demotion made again returns the same Seq.
        assert_eq!(block_on(shard.set_replica(secondary(0))).unwrap(), last);
    }
    assert!(roles.contains(&primary(0)) && roles.contains(&secondary(0)));
}

/// CL12: a lease a grantor grants the Primary Replica runs out `length` past the stamp it was
/// renewed from, on the Shard's clock, unless a later renewal extends it; an earlier stamp
/// shortens nothing, and a Replica asked for no lease needs none.
#[test]
fn a_lease_runs_out_without_renewal_and_a_renewal_extends_it() {
    let h = harness();
    let shard = h.open_real();
    let (a, b, length) = (1, 2, Duration::from_secs(4));
    let (ms, epoch) = (Duration::from_millis(1), h.clock.monotonic_epoch());
    assert!(
        shard.leased_by([]),
        "an In-sync set of the Primary Replica alone"
    );
    assert!(!shard.leased_by([a]), "none renewed yet");
    assert_eq!(shard.silent_for(a), Duration::ZERO, "silent since its open");
    let stamp = h.clock.monotonic_ms();
    shard.renew_lease(a, epoch, stamp, length);
    assert!(shard.leased_by([a]));
    assert!(!shard.leased_by([a, b]), "each grantor's");
    h.clock.advance(length - ms);
    assert!(shard.leased_by([a]));
    h.clock.advance(ms);
    assert!(!shard.leased_by([a]), "run out, not renewed");
    h.clock.advance(Duration::from_secs(1));
    assert_eq!(shard.silent_for(a), Duration::from_secs(1));
    // A stamp too old to extend it, or ahead of the clock, extends nothing, but is heard.
    shard.renew_lease(a, epoch, stamp, length);
    shard.renew_lease(a, epoch, h.clock.monotonic_ms() + 1, length);
    assert!(!shard.leased_by([a]));
    assert_eq!(shard.silent_for(a), Duration::ZERO);
    shard.renew_lease(a, epoch, h.clock.monotonic_ms(), length);
    assert!(shard.leased_by([a]), "renewed");
    assert_eq!(shard.silent_for(a), Duration::ZERO);
    shard.renew_lease(a, epoch, stamp, length);
    h.clock.advance(length - ms);
    assert!(shard.leased_by([a]), "an earlier stamp shortens nothing");
    h.clock.advance(ms);
    assert!(!shard.leased_by([a]));
}

/// CL12: a Replica named the Primary Replica first waits out the last lease it granted as a
/// Secondary Replica, its length and the drift bound past it on its own clock, granting none
/// meanwhile; restarted, it counts one granted at its open, as it may have granted one just
/// before. The Primary Replica grants none; a Secondary Replica again grants.
#[test]
fn a_replica_restarted_then_named_the_primary_replica_waits_out_the_lease_it_may_have_granted() {
    let (h, span, ms) = (harness(), Duration::from_secs(5), Duration::from_millis(1));
    let promoted = |shard: &Arc<thoth_engine::log::Shard>| {
        let shard = Arc::clone(shard);
        std::thread::spawn(move || {
            shard.wait_out_lease(span, || false);
            block_on(shard.set_replica(primary(2))).unwrap();
        })
    };
    let waits = |promotion: &std::thread::JoinHandle<()>| {
        std::thread::sleep(Duration::from_millis(50));
        !promotion.is_finished()
    };
    {
        let shard = h.open_real();
        block_on(shard.set_replica(secondary(1))).unwrap();
        h.clock.advance(Duration::from_secs(1));
        assert!(shard.grant_lease());
    }
    h.clock.advance(Duration::from_secs(1));
    let shard = Arc::new(h.open_real());
    let (epoch, stamp) = (h.clock.monotonic_epoch(), h.clock.monotonic_ms());
    shard.renew_lease(9, epoch, stamp, Duration::from_secs(3600));
    let promotion = promoted(&shard);
    h.clock.advance(span - ms);
    assert!(
        waits(&promotion),
        "the lease granted before the restart may hold"
    );
    assert!(!shard.grant_lease(), "none granted while it waits");
    h.clock.advance(ms);
    promotion.join().unwrap();
    assert_eq!(shard.replica(), primary(2));
    assert!(!shard.grant_lease(), "the Primary Replica grants none");
    // It holds no lease of before, and counts those it lacks from its promotion.
    assert!(!shard.leased_by([9]));
    h.clock.advance(Duration::from_secs(1));
    assert_eq!(shard.silent_for(9), Duration::from_secs(1));
    // A Secondary Replica again: it grants, and a promotion waits from the last grant.
    block_on(shard.set_replica(secondary(2))).unwrap();
    h.clock.advance(Duration::from_secs(10));
    assert!(shard.grant_lease());
    h.clock.advance(Duration::from_secs(1));
    let promotion = {
        let shard = Arc::clone(&shard);
        std::thread::spawn(move || {
            shard.wait_out_lease(span, || false);
        })
    };
    h.clock.advance(span - Duration::from_secs(1) - ms);
    assert!(waits(&promotion), "the lease granted last may hold");
    h.clock.advance(ms);
    promotion.join().unwrap();
}

/// CL12 (thoth-ng-6xc9.91): a promotion's wait ends at once, and says so, once the Replica its
/// last lease went to gives it up, answering nothing more; on the clock alone, it says not.
#[test]
fn a_promotion_s_wait_ends_once_the_replica_granted_its_lease_gives_it_up() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (h, span) = (harness(), Duration::from_secs(5));
    let shard = Arc::new(h.open_real());
    block_on(shard.set_replica(secondary(1))).unwrap();
    assert!(shard.grant_lease());
    let given_up = Arc::new(AtomicBool::new(false));
    let promotion = {
        let (shard, given_up) = (Arc::clone(&shard), Arc::clone(&given_up));
        std::thread::spawn(move || shard.wait_out_lease(span, || given_up.load(Ordering::SeqCst)))
    };
    std::thread::sleep(Duration::from_millis(50));
    assert!(!promotion.is_finished(), "the lease granted may hold");
    assert!(!shard.grant_lease(), "none granted while it waits");
    given_up.store(true, Ordering::SeqCst);
    for _ in 0..100 {
        if promotion.is_finished() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(promotion.is_finished(), "the clock has not moved: given up");
    assert!(promotion.join().unwrap());
    h.clock.advance(span);
    assert!(
        !shard.wait_out_lease(span, || false),
        "run out, not given up"
    );
}

/// CL12: a lease runs on the Shard's monotonic clock, so a step back of the wall clock does
/// not stretch a Primary Replica's lease, nor a step forward count its grantor silent.
#[test]
fn a_step_of_the_wall_clock_neither_stretches_a_lease_nor_silences_its_grantor() {
    let (h, a, length) = (harness(), 1, Duration::from_secs(4));
    let (shard, ms, hour) = (h.open_real(), Duration::from_millis(1), 3_600_000);
    shard.renew_lease(a, h.clock.monotonic_epoch(), h.clock.monotonic_ms(), length);
    h.clock.advance(length - ms);
    h.clock.set(h.clock.now_ms() - hour);
    assert!(shard.leased_by([a]));
    h.clock.advance(ms);
    assert!(!shard.leased_by([a]), "the wall clock stepped back");
    h.clock.set(h.clock.now_ms() + 2 * hour);
    assert_eq!(
        shard.silent_for(a),
        Duration::ZERO,
        "the wall clock stepped forward"
    );
}

/// CL12: a Secondary Replica named the Primary Replica waits out its last grant on its
/// monotonic clock, so a step forward of the wall clock does not shorten the wait.
#[test]
fn a_step_forward_of_the_wall_clock_does_not_shorten_a_promotion_s_wait() {
    let (h, span, ms) = (harness(), Duration::from_secs(5), Duration::from_millis(1));
    let shard = Arc::new(h.open_real());
    block_on(shard.set_replica(secondary(1))).unwrap();
    assert!(shard.grant_lease());
    let promotion = {
        let shard = Arc::clone(&shard);
        std::thread::spawn(move || {
            shard.wait_out_lease(span, || false);
        })
    };
    h.clock.set(h.clock.now_ms() + 86_400_000);
    h.clock.advance(span - ms);
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !promotion.is_finished(),
        "the wall clock stepped a day forward"
    );
    h.clock.advance(ms);
    promotion.join().unwrap();
}

/// CL12: a stamp is a reading of one process's monotonic clock, so one read before its Node
/// restarted renews no lease after, though it lands in the new clock's past.
#[test]
fn a_stamp_read_before_a_restart_renews_no_lease_after_it() {
    let (h, a, length) = (harness(), 1, Duration::from_secs(4));
    drop(h.open_real());
    let before = (h.clock.monotonic_epoch(), h.clock.monotonic_ms());
    // Had the stamp been the restarted clock's, the lease would hold 3 s more.
    let restarted = Arc::new(ManualClock::new(before.1 + 1_000));
    let config = h.config.clone();
    let shard = Shard::open(
        Arc::new(RealFs),
        &h.root,
        IDENTITY,
        config,
        restarted.clone(),
    );
    let shard = shard.unwrap();
    shard.renew_lease(a, before.0, before.1, length);
    assert!(!shard.leased_by([a]), "a stamp from before the restart");
    let now = (restarted.monotonic_epoch(), restarted.monotonic_ms());
    shard.renew_lease(a, now.0, now.1, length);
    assert!(shard.leased_by([a]));
}

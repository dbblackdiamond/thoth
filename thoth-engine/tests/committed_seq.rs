//! A committed Seq held behind the durable one (clustering design 9.1 CL6, 9.2): under an
//! outside commit no directory, worker, seal, search or get sees a Batch past the committed
//! Seq until it advances, the log ships through the durable Seq, a shipped append continues
//! from it, and a restart consumes nothing past the committed Seq it recorded.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use proptest::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::thread::JoinHandle;
use std::time::Duration;
use thoth_engine::fs::{FaultFs, OpKind};
use thoth_engine::log::{
    metric_names, Ack, AppendError, CompactionOutcome, LogError, Shard, RESERVED_OP_ID_PREFIX,
};
use thoth_engine::manifest::{ReplicaRole, ReplicaState};
use thoth_engine::search::{Filter, FilterValue, Query};
use thoth_engine::telemetry::Telemetry;
use thoth_engine::visibility::{VisibilityError, VisibilityStep, VisibilityWorker};
use thoth_format::{encode_payload, LogRecord, PayloadEncoding, Put, RecordBody};

fn outside(role: ReplicaRole, primary_term: u64) -> ReplicaState {
    ReplicaState {
        role,
        primary_term,
        outside_commit: true,
    }
}

/// An append waiting on a thread of its own.
type Held = JoinHandle<Result<Ack, AppendError>>;

/// Appends on a thread of its own, where the append waits for its commit; returns once the
/// Batch is durable, or the append has failed.
fn append_held(shard: &Arc<Shard>, op: &str, mutations: Vec<RecordBody>) -> Held {
    let durable = shard.durable_seq();
    let (s, op) = (Arc::clone(shard), op.to_owned());
    let t = std::thread::spawn(move || append(&s, &op, mutations));
    eventually("the Batch durable", || {
        shard.durable_seq() > durable || t.is_finished()
    });
    t
}

fn red(pk: &str) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.into(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[(TAG, Value::Text("red".into()))]),
    })
}

fn visibility_seq(shard: &Shard) -> u64 {
    shard.pin().manifest().derived_checkpoints.visibility_seq
}

fn last_packed(shard: &Shard) -> u64 {
    shard.packs().last().map_or(0, |p| p.last_seq)
}

/// The red documents a filter search finds, by Primary key.
fn reds(h: &Harness, shard: &Shard) -> Vec<Vec<u8>> {
    let s = searcher(h, shard);
    derive_all(&mut deriver_for(h, shard, &s), shard);
    let q = Query {
        filter: Some(Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text("red".into()),
        }),
        top_k: 100,
        ..Default::default()
    };
    let puts: HashMap<u64, Put> = puts_through(shard, u64::MAX).into_iter().collect();
    let hits = s.search(&shard.search_view(), &q).unwrap().hits;
    let mut pks: Vec<_> = hits
        .iter()
        .map(|h| puts[&h.doc_key.put_seq].pk.clone())
        .collect();
    pks.sort();
    pks
}

#[test]
fn an_outside_commit_holds_every_consumer_at_the_committed_seq_until_it_advances() {
    let h = harness_with(search_config(2));
    let shard = Arc::new(h.open_real());
    append(&shard, "a", vec![red("pk-a")]).unwrap();
    seal_now(&h, &shard);
    assert_eq!(reds(&h, &shard), [b"pk-a".to_vec()]);
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let committed = shard.committed_seq();

    let b = append_held(&shard, "b", vec![red("pk-b"), delete("pk-a")]);
    let durable = shard.durable_seq();
    assert!(durable > committed && !b.is_finished());
    assert_eq!(shard.committed_seq(), committed);
    // Neither directory took it: the get, and a replay of the committed log.
    assert!(shard.get(b"pk-b").unwrap().is_none());
    assert!(shard.get(b"pk-a").unwrap().is_some());
    assert_eq!(
        committed_from(&shard, 1).last().unwrap().last_seq,
        committed
    );
    // The visibility worker stops at it, an aged log does not seal, and compaction cannot
    // reserve the ids a seal of it would make.
    settle(&shard);
    assert_eq!(visibility_seq(&shard), committed);
    h.clock.advance(h.config.log.seal_age);
    shard.settle_seals().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(last_packed(&shard), committed);
    flush_for_compaction(&shard, &h.config);
    let refused = shard.compact_packs(&[shard.packs()[0].pack_id]);
    assert!(
        matches!(refused, Err(LogError::CompactionRefused(_))),
        "{refused:?}"
    );
    // Search sees the committed state only.
    assert_eq!(reds(&h, &shard), [b"pk-a".to_vec()]);
    // Log shipping is the one reader past it.
    let shipped = regroup_from(shard.ship_log(committed + 1, u64::MAX).unwrap(), committed);
    assert_eq!(shipped.len(), 1);
    assert_eq!(
        (shipped[0].op_id.as_slice(), shipped[0].last_seq),
        (&b"b"[..], durable)
    );

    // A Seq inside the Batch commits nothing; its end commits it, and every consumer follows.
    assert_eq!(
        block_on(shard.commit_through(durable - 1)).unwrap(),
        committed
    );
    assert_eq!(block_on(shard.commit_through(durable)).unwrap(), durable);
    let ack = join_within(b, "the append once committed").unwrap();
    assert_eq!(ack.last_seq, durable);
    assert!(shard.get(b"pk-b").unwrap().is_some());
    assert!(shard.get(b"pk-a").unwrap().is_none());
    settle(&shard);
    assert_eq!(visibility_seq(&shard), durable);
    seal_now(&h, &shard);
    assert_eq!(reds(&h, &shard), [b"pk-b".to_vec()]);

    // Leaving the outside commit commits what is durable, and it stays left across a restart.
    let c = append_held(&shard, "c", vec![red("pk-c")]);
    block_on(shard.set_replica(ReplicaState::default())).unwrap();
    let ack = join_within(c, "the append once the outside commit is left").unwrap();
    assert_eq!(shard.committed_seq(), ack.last_seq);
    append(&shard, "d", vec![red("pk-d")]).unwrap();
    assert_eq!(shard.committed_seq(), shard.durable_seq());
    drop(shard);
    let shard = h.open_real();
    assert!(!shard.replica().outside_commit);
    assert!(shard.get(b"pk-d").unwrap().is_some());
}

#[test]
fn a_crash_with_the_committed_seq_held_back_reopens_consuming_nothing_past_it() {
    // A power cut with nothing in flight, then at each step of a commit: before the directories
    // take it the reopen commits as before it, after it as the commit says. A commit publishes
    // no manifest (thoth-ng-6xc9.27): the publishes that record it are crashed in
    // `a_power_cut_after_an_acknowledged_commit_reopens_with_nothing_persisted_past_its_record`.
    for (point, recorded) in [
        (None, false),
        (Some("commit.taking"), false),
        (Some("commit.recorded"), true),
    ] {
        crash_while_held(point, recorded);
    }
}

fn crash_while_held(point: Option<&str>, recorded: bool) {
    let h = harness_with(derived_config(2));
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = Arc::new(h.open(fault.clone()));
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let a = append_held(&shard, "a", vec![put("pk-a", b"1")]);
    let a_last = block_on(shard.commit_through(u64::MAX)).unwrap();
    join_within(a, "a committed").unwrap();
    let b_mutations = vec![put("pk-b", b"2"), delete("pk-a")];
    let b = append_held(&shard, "b", b_mutations.clone());
    let b_last = shard.durable_seq();
    match point {
        Some(point) => fault.arm_crash_point(point),
        None => drop(fault.recover()),
    }
    // A commit the power cut fails fails the writer, which fails the append waiting on it.
    let failed = block_on(shard.commit_through(b_last));
    assert!(
        matches!(failed, Err(AppendError::Failed(_))),
        "{point:?}: {failed:?}"
    );
    let b = join_within(b, "the held append failed with its writer");
    assert!(matches!(b, Err(AppendError::Failed(_))), "{point:?}: {b:?}");
    drop(Arc::into_inner(shard).expect("no other holder"));

    let shard = Arc::new(h.open(fault.recover()));
    let want = if recorded { b_last } else { a_last };
    assert!(
        shard.replica().outside_commit,
        "{point:?}: kept with the role"
    );
    assert_eq!(
        shard.durable_seq(),
        b_last,
        "{point:?}: the log past it waits"
    );
    assert_eq!(shard.committed_seq(), want, "{point:?}");
    assert_eq!(shard.get(b"pk-b").unwrap().is_some(), recorded, "{point:?}");
    assert_eq!(shard.get(b"pk-a").unwrap().is_none(), recorded, "{point:?}");
    settle(&shard);
    assert_eq!(visibility_seq(&shard), want, "{point:?}");
    h.clock.advance(h.config.log.seal_age);
    shard.settle_seals().unwrap();
    assert!(last_packed(&shard) <= want, "{point:?}");
    if recorded {
        return;
    }
    // Its retry waits for the Batch already durable, and commits with it, appending nothing.
    let s = Arc::clone(&shard);
    let retry = std::thread::spawn(move || append(&s, "b", b_mutations));
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert!(
        !retry.is_finished(),
        "{point:?}: a retry waits for the held Batch"
    );
    assert_eq!(block_on(shard.commit_through(b_last)).unwrap(), b_last);
    let ack = join_within(retry, "the retry once committed").unwrap();
    assert_eq!(ack.last_seq, b_last, "{point:?}: deduplicated onto it");
    assert_eq!(shard.durable_seq(), b_last);
    assert!(shard.get(b"pk-b").unwrap().is_some());
    assert!(shard.get(b"pk-a").unwrap().is_none());
}

#[test]
fn closing_a_shard_fails_its_held_appends_and_the_reopen_holds_their_batches_again() {
    let h = harness();
    let shard = Arc::new(h.open_real());
    let held = outside(ReplicaRole::PrimaryReplica, 0);
    block_on(shard.set_replica(held)).unwrap();
    let committed = shard.committed_seq();
    let a = append_held(&shard, "a", vec![put("pk-a", b"1")]);
    let a_last = shard.durable_seq();
    // A promotion's Primary term marker is held as any Batch is; the promotion does not wait
    // for it (thoth-ng-6xc9.28).
    let promoted = outside(ReplicaRole::PrimaryReplica, 1);
    block_on(shard.set_replica(promoted)).unwrap();
    assert!(shard.durable_seq() > a_last, "the marker durable");
    let marked = shard.durable_seq();

    // As the Server closes a Shard: close it, then drop its handle once the calls in flight
    // release theirs. Every held append fails, and a later one is refused.
    let dropped = Arc::downgrade(&shard);
    shard.close();
    let late = append(&shard, "late", vec![put("pk-late", b"1")]);
    assert!(matches!(late, Err(AppendError::Closing)), "{late:?}");
    drop(shard);
    let a = join_within(a, "the held append fails as its Shard closes");
    assert!(matches!(a, Err(AppendError::Closing)), "{a:?}");
    assert!(
        dropped.upgrade().is_none(),
        "the Shard dropped, its writer stopped"
    );

    // Durable, undecided: the reopen holds both again, and a retry of the append waits for its
    // Batch, then resolves with it, appending nothing; the promotion made again appends no
    // other marker.
    let shard = Arc::new(h.open_real());
    assert_eq!(shard.replica(), promoted);
    assert_eq!(
        (shard.committed_seq(), shard.durable_seq()),
        (committed, marked)
    );
    assert!(shard.get(b"pk-a").unwrap().is_none());
    let s = Arc::clone(&shard);
    let retry = std::thread::spawn(move || append(&s, "a", vec![put("pk-a", b"1")]));
    block_on(shard.set_replica(promoted)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert!(!retry.is_finished());
    assert_eq!(block_on(shard.commit_through(marked)).unwrap(), marked);
    let ack = join_within(retry, "the retry once committed").unwrap();
    assert_eq!(ack.last_seq, a_last);
    assert_eq!(shard.durable_seq(), marked, "nothing appended twice");
    assert_eq!(shard.replica(), promoted);
    assert!(shard.get(b"pk-a").unwrap().is_some());
    assert!(shard.get(b"pk-late").unwrap().is_none());
}

#[test]
fn a_compaction_trigger_backs_off_while_batches_are_held_and_compacts_once_they_commit() {
    let mut config = derived_config(2);
    config.compaction.small_pack_count_trigger = 2;
    let h = harness_with(config);
    let shard = Arc::new(h.open_real());
    for op in ["a", "b"] {
        append(&shard, op, vec![put(&format!("pk-{op}"), b"1")]).unwrap();
        seal_now(&h, &shard);
    }
    flush_for_compaction(&shard, &h.config);
    let packs = |s: &Shard| -> Vec<u64> { s.packs().iter().map(|p| p.pack_id).collect() };
    let inputs = packs(&shard);
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let c = append_held(&shard, "c", vec![put("pk-c", b"1")]);
    // Each trigger backs off, not refused, its inputs sitting out no run.
    for _ in 0..2 {
        assert_eq!(shard.compact().unwrap(), CompactionOutcome::BackedOff);
    }
    assert_eq!(packs(&shard), inputs);
    block_on(shard.commit_through(shard.durable_seq())).unwrap();
    join_within(c, "c committed").unwrap();
    match shard.compact().unwrap() {
        CompactionOutcome::Compacted(report) => assert_eq!(report.inputs, inputs),
        other => panic!("the next trigger compacts: {other:?}"),
    }
}

#[test]
fn a_change_of_commit_mode_is_durable_before_any_batch_under_it() {
    for taking in [true, false] {
        let reached = change_commit_mode(taking, None);
        for point in ["replica.fenced", "manifest.synced", "current.renamed"] {
            assert!(reached.contains_key(point), "{point} reached: {reached:?}");
        }
        for (point, n) in reached {
            for k in 1..=n {
                change_commit_mode(taking, Some((&point, k)));
            }
        }
    }
}

/// Takes the outside commit (`taking`) or leaves it, the writer held in Batch `a`'s sync so
/// that the change queues ahead of Batch `b`; then a power cut at the `k`-th hit of a crash
/// point from there, or once both and the change are done. After taking it, the reopen holds `b`
/// uncommitted; after leaving it, nothing is consumed past the committed Seq. Returns the crash
/// points reached from there, with how often.
fn change_commit_mode(taking: bool, crash: Option<(&str, u64)>) -> BTreeMap<String, u64> {
    let what = format!("taking {taking}, crash {crash:?}");
    let h = harness_with(derived_config(2));
    let (gate_fs, gate) = GateFs::unsynced();
    let fault = Arc::new(FaultFs::new(gate_fs));
    let shard = Arc::new(h.open(fault.clone()));
    let (held, committing) = (
        outside(ReplicaRole::PrimaryReplica, 0),
        ReplicaState::default(),
    );
    let (from, to) = if taking {
        (committing, held)
    } else {
        (held, committing)
    };
    block_on(shard.set_replica(from)).unwrap();
    let b_last = shard.durable_seq() + 6;
    let appending = |op: &str| {
        let (s, op) = (Arc::clone(&shard), op.to_owned());
        std::thread::spawn(move || append(&s, &op, vec![put(&format!("pk-{op}"), b"1")]))
    };
    gate.close();
    let a = appending("a");
    gate.wait_for_blocked(1);
    let start = hits(&fault);
    let mut change = Box::pin(shard.set_replica(to));
    let polled = change
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(polled.is_pending(), "{what}: the change waits behind `a`");
    let b = appending("b");
    if let Some((point, k)) = crash {
        fault.arm_crash_point_at(point, start.get(point).copied().unwrap_or(0) + k);
    }
    gate.open(false);
    eventually("b durable, or the power cut", || {
        fault.crashed() || shard.durable_seq() >= b_last
    });
    let _ = block_on(change);
    let reached = reached_since(&fault, &start);
    let recovered = fault.recover();
    // A held append waits until its writer fails: a commit after the power cut fails it.
    let _ = block_on(shard.commit_through(u64::MAX));
    let _ = (join_within(a, "a decided"), join_within(b, "b decided"));
    drop(Arc::into_inner(shard).expect("no other holder"));

    let shard = h
        .try_open(recovered)
        .unwrap_or_else(|e| panic!("{what}: {e}"));
    let committed = shard.committed_seq();
    if taking && shard.durable_seq() >= b_last {
        assert!(shard.replica().outside_commit, "{what}: `b` was held");
        assert!(committed < b_last, "{what}: `b` committed at the reopen");
    }
    let b_seen = shard.get(b"pk-b").unwrap().is_some();
    assert_eq!(b_seen, committed >= b_last, "{what}: the PK directory");
    settle(&shard);
    assert!(
        visibility_seq(&shard) <= committed,
        "{what}: the visibility worker"
    );
    reached
}

/// How often each crash point was hit so far.
fn hits(f: &FaultFs) -> BTreeMap<String, u64> {
    let seen = f.crash_points_seen().into_iter();
    seen.map(|p| (p.clone(), f.crash_point_hits(&p))).collect()
}

/// The points from `start` on, with how often each was hit since.
fn reached_since(f: &FaultFs, start: &BTreeMap<String, u64>) -> BTreeMap<String, u64> {
    (hits(f).into_iter())
        .map(|(p, n)| (p.clone(), n - start.get(&p).copied().unwrap_or(0)))
        .filter(|(_, n)| *n > 0)
        .collect()
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

/// What persists past a commit the manifest has yet to record, in [`unrecorded_commit`].
#[derive(Debug, Clone, Copy)]
enum Persist {
    /// Nothing: the power is cut once the append is acknowledged.
    Nothing,
    /// The visibility worker publishes its generation through the commit.
    Visibility,
    /// The active log rotates, and is sealed into a Pack.
    Seal,
}

/// A commit takes effect at once and publishes no manifest, which records it later
/// (thoth-ng-6xc9.27). A power cut once a Batch is acknowledged so, with nothing run since, or
/// at each crash point of a visibility step or a seal through it, reopens consistent whether
/// the directories' journal kept the commit or lost it: kept, the reopen commits through it;
/// lost, through what the manifest or the active log recorded, nothing persisted past that, and
/// the Batch held again until its commit comes again, its retry resolving onto it.
#[test]
fn a_power_cut_after_an_acknowledged_commit_reopens_with_nothing_persisted_past_its_record() {
    for persist in [Persist::Nothing, Persist::Visibility, Persist::Seal] {
        for kept in [true, false] {
            let reached = unrecorded_commit(persist, None, kept);
            if let Persist::Visibility | Persist::Seal = persist {
                assert!(reached.contains_key("current.dir_synced"), "{reached:?}");
            }
            for (point, n) in reached {
                for k in 1..=n {
                    unrecorded_commit(persist, Some((&point, k)), kept);
                }
            }
        }
    }
}

/// Commits Batch `a` under an outside commit, acknowledged and recorded by the directories
/// alone, then runs `persist` with a power cut at the `k`-th hit of a crash point from there,
/// or after it; reopens with the directories `kept`, or as the manifest's record left them;
/// and checks the reopen. Returns the crash points `persist` reached, with how often.
fn unrecorded_commit(
    persist: Persist,
    crash: Option<(&str, u64)>,
    kept: bool,
) -> BTreeMap<String, u64> {
    let what = format!("{persist:?}, crash {crash:?}, directories kept {kept}");
    let h = harness_with(derived_config(2));
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = Arc::new(h.open(fault.clone()));
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let recorded = shard.committed_seq();
    let directories = h.root.join("derived").join("directories");
    let saved = h.root.with_file_name("directories-saved");
    copy_dir(&directories, &saved);
    let a = append_held(&shard, "a", vec![put("pk-a", b"1")]);
    let a_last = shard.durable_seq();
    assert_eq!(block_on(shard.commit_through(a_last)).unwrap(), a_last);
    let ack = join_within(a, "a acknowledged").unwrap();
    let manifest = shard.pin().manifest().derived_checkpoints.committed_seq;
    assert_eq!(
        manifest, recorded,
        "{what}: no publish on the commit's path"
    );

    let start = hits(&fault);
    if let Some((point, k)) = crash {
        fault.arm_crash_point_at(point, start.get(point).copied().unwrap_or(0) + k);
    }
    match persist {
        Persist::Nothing => {}
        Persist::Visibility => {
            let config = h.config.clone();
            let stepped = (|| {
                let mut w = VisibilityWorker::new(&shard, None, config)?;
                while w.step(&shard)? != VisibilityStep::Idle {}
                Ok::<_, VisibilityError>(())
            })();
            assert!(stepped.is_ok() || fault.crashed(), "{what}: {stepped:?}");
        }
        Persist::Seal => {
            h.clock.advance(h.config.log.seal_age);
            let sealed = shard.settle_seals();
            assert!(sealed.is_ok() || fault.crashed(), "{what}: {sealed:?}");
        }
    }
    let reached = reached_since(&fault, &start);
    let recovered = fault.recover();
    drop(Arc::into_inner(shard).expect("no other holder"));
    if !kept {
        // The power cut lost the directories' journal past the record (`PersistMode::Buffer`).
        std::fs::remove_dir_all(&directories).unwrap();
        copy_dir(&saved, &directories);
    }

    let shard = Arc::new(
        h.try_open(recovered)
            .unwrap_or_else(|e| panic!("{what}: {e}")),
    );
    let committed = shard.committed_seq();
    assert!(shard.replica().outside_commit, "{what}");
    assert_eq!(shard.durable_seq(), a_last, "{what}");
    assert!(
        committed == recorded || committed == a_last,
        "{what}: {committed}"
    );
    if kept {
        assert_eq!(committed, a_last, "{what}: the directories recorded it");
    }
    // Nothing persisted past the committed Seq, and nothing consumes past it from here.
    assert!(
        visibility_seq(&shard) <= committed,
        "{what}: a visibility generation"
    );
    assert!(last_packed(&shard) <= committed, "{what}: a Pack");
    let seen = shard.get(b"pk-a").unwrap().is_some();
    assert_eq!(seen, committed == a_last, "{what}: the PK directory");
    settle(&shard);
    assert_eq!(visibility_seq(&shard), committed, "{what}");
    h.clock.advance(h.config.log.seal_age);
    shard.settle_seals().unwrap();
    assert!(
        last_packed(&shard) <= committed,
        "{what}: a Pack sealed again"
    );
    if committed < a_last {
        let s = Arc::clone(&shard);
        let retry = std::thread::spawn(move || append(&s, "a", vec![put("pk-a", b"1")]));
        std::thread::sleep(Duration::from_millis(20));
        assert!(
            !retry.is_finished(),
            "{what}: a retry waits for the held Batch"
        );
        assert_eq!(block_on(shard.commit_through(a_last)).unwrap(), a_last);
        let again = join_within(retry, "the retry once committed").unwrap();
        assert_eq!(again, ack, "{what}: deduplicated onto it");
        assert_eq!(
            shard.durable_seq(),
            a_last,
            "{what}: nothing appended twice"
        );
        assert!(shard.get(b"pk-a").unwrap().is_some(), "{what}");
    }
    reached
}

#[test]
fn shipping_reads_through_the_durable_seq_and_a_shipped_append_continues_from_it() {
    let (hp, hs) = (harness(), harness());
    let source = Arc::new(hp.open_real());
    block_on(source.set_replica(outside(ReplicaRole::PrimaryReplica, 1))).unwrap();
    let to = hs.open_real();
    block_on(to.set_replica(outside(ReplicaRole::SecondaryReplica, 1))).unwrap();
    let marked = source.committed_seq();
    let a = append_held(&source, "a", vec![put("pk-a", b"1")]);
    let b = append_held(&source, "b", vec![put("pk-b", b"2")]);
    assert_eq!(source.committed_seq(), marked);

    // Its Primary term marker, committed, then the Batches its In-sync set has yet to take,
    // exactly those not yet committed.
    let first = source.ship_log(1, 1).unwrap();
    let a_last = first.last().unwrap().seq;
    assert!(a_last > marked);
    assert_eq!(block_on(to.append_shipped(first.clone())).unwrap(), a_last);
    assert_eq!((to.committed_seq(), to.durable_seq()), (0, a_last));
    // The next shipment continues from its durable Seq, not its committed one.
    let again = block_on(to.append_shipped(first));
    assert!(
        matches!(again, Err(AppendError::ShipRefused { next_seq, .. }) if next_seq == a_last + 1),
        "{again:?}"
    );
    let second = source.ship_log(a_last + 1, u64::MAX).unwrap();
    let b_last = second.last().unwrap().seq;
    assert_eq!(block_on(to.append_shipped(second)).unwrap(), b_last);
    assert!(to.get(b"pk-a").unwrap().is_none(), "held behind its commit");

    // The source commits what its In-sync set holds, and tells it on.
    assert_eq!(
        block_on(source.commit_through(to.durable_seq())).unwrap(),
        b_last
    );
    join_within(a, "a committed").unwrap();
    join_within(b, "b committed").unwrap();
    assert_eq!(
        block_on(to.commit_through(source.committed_seq())).unwrap(),
        b_last
    );
    for pk in [&b"pk-a"[..], b"pk-b"] {
        let at = |s: &Shard| s.get(pk).unwrap().map(|r| r.doc_key);
        assert!(at(&to).is_some());
        assert_eq!(at(&to), at(&source));
    }
    assert_eq!(committed(&to), committed(&source));
}

/// A Secondary Replica and its Primary Replica under the outside commit at Primary term 1, the
/// Secondary Replica holding a Batch, "a", durable and not committed: both, and the Seq it ends at.
fn a_held_on_a_secondary_replica() -> (Harness, Arc<Shard>, Harness, Arc<Shard>, u64) {
    let (hp, hs) = (harness(), harness());
    let source = Arc::new(hp.open_real());
    block_on(source.set_replica(outside(ReplicaRole::PrimaryReplica, 1))).unwrap();
    let to = Arc::new(hs.open_real());
    block_on(to.set_replica(outside(ReplicaRole::SecondaryReplica, 1))).unwrap();
    let _a = append_held(&source, "a", vec![put("pk-a", b"1")]);
    let shipped = source.ship_log(1, u64::MAX).unwrap();
    let a_last = shipped.last().unwrap().seq;
    assert_eq!(block_on(to.append_shipped(shipped)).unwrap(), a_last);
    assert_eq!((to.committed_seq(), to.durable_seq()), (0, a_last));
    (hp, source, hs, to, a_last)
}

/// A Secondary Replica named the Primary Replica under the outside commit takes the role at
/// once: its Primary term marker is durable and held behind the Batches it holds, as any Batch
/// is, until the outside commits it, with them and the next client Batch, and a retry of a held
/// Op id waits for it. Named it with no other Replica left in sync, out of the outside commit,
/// it commits them all at once (CL6, CL7, thoth-ng-6xc9.28).
#[test]
fn a_secondary_replica_named_the_primary_replica_takes_the_role_before_its_marker_commits() {
    for followed in [true, false] {
        let (_hp, _source, _hs, to, a_last) = a_held_on_a_secondary_replica();
        let named = ReplicaState {
            role: ReplicaRole::PrimaryReplica,
            primary_term: 2,
            outside_commit: followed,
        };
        let promoting = {
            let to = Arc::clone(&to);
            std::thread::spawn(move || block_on(to.set_replica(named)))
        };
        let last = join_within(promoting, "the promotion").unwrap();
        assert_eq!(to.replica(), named);
        assert_eq!(to.durable_seq(), last);
        assert!(last > a_last, "its marker durable");
        let to2 = Arc::clone(&to);
        let retry = std::thread::spawn(move || append(&to2, "a", vec![put("pk-a", b"1")]));
        if followed {
            assert_eq!(to.committed_seq(), 0, "held for the In-sync set");
            let b = append_held(&to, "b", vec![put("pk-b", b"2")]);
            assert!(!retry.is_finished() && !b.is_finished());
            let end = to.durable_seq();
            assert_eq!(block_on(to.commit_through(end)).unwrap(), end);
            join_within(b, "b once committed").unwrap();
        } else {
            assert_eq!(to.committed_seq(), last, "committed at once");
            append(&to, "b", vec![put("pk-b", b"2")]).unwrap();
        }
        let ack = join_within(retry, "the retry of the held Batch").unwrap();
        assert_eq!(ack.last_seq, a_last, "applied once");
        let ops: Vec<_> = committed(&to).into_iter().map(|b| b.op_id).collect();
        assert_eq!(ops, [marker(1), b"a".to_vec(), marker(2), b"b".to_vec()]);
    }
}

/// The Op id of the Primary term marker of `primary_term`.
fn marker(primary_term: u64) -> Vec<u8> {
    let name = format!("primary-term-{primary_term}");
    [RESERVED_OP_ID_PREFIX, name.as_bytes()].concat()
}

/// A Primary Replica under the outside commit at Primary term 1, its marker committed through
/// the first Seq returned, "a" through the second, then "b" and "c" durable and held for their
/// commit, ending at the last two, deposed: a Secondary Replica under Primary term 2. A Replica
/// following a new Primary Replica keeps what it holds past its committed Seq until it learns
/// where their logs part (thoth-ng-6xc9.8), so both appends are still held.
fn b_and_c_held_on_a_deposed_primary_replica(shard: &Arc<Shard>) -> ([Held; 2], [u64; 4]) {
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 1))).unwrap();
    let marked = shard.durable_seq();
    let a = append_held(shard, "a", vec![put("pk-a", b"1")]);
    let a_last = shard.durable_seq();
    block_on(shard.commit_through(a_last)).unwrap();
    join_within(a, "a once committed").unwrap();
    let b = append_held(shard, "b", vec![put("pk-b", b"2")]);
    let b_last = shard.durable_seq();
    let c = append_held(shard, "c", vec![put("pk-c", b"3")]);
    let c_last = shard.durable_seq();
    let deposed = block_on(shard.set_replica(outside(ReplicaRole::SecondaryReplica, 2)));
    assert_eq!(deposed.unwrap(), c_last);
    assert_eq!(shard.committed_seq(), a_last);
    assert!(!b.is_finished() && !c.is_finished(), "held still");
    ([b, c], [marked, a_last, b_last, c_last])
}

fn refused(cut: &Result<u64, AppendError>) -> bool {
    matches!(cut, Err(AppendError::ShipRefused { .. }))
}

/// Clustering design 9.3: a Secondary Replica's log is cut back to the end of the Batch given,
/// past its committed Seq, where it parts from its Primary Replica's. A deposed Primary Replica
/// cut to the end of "b" fails the append of "c", whose Op id is free again, and keeps "b" held
/// until it commits; named the Primary Replica again it appends "c" anew, and a reopen finds the
/// log so. A cut that would take a committed Batch, end inside a Batch or past the log, or cut a
/// Primary Replica's log, is refused, changing nothing (thoth-ng-6xc9.8).
#[test]
fn a_cut_back_leaves_the_log_at_the_given_seq_and_refuses_to_cut_a_committed_batch() {
    let h = harness();
    let shard = Arc::new(h.open_real());
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 1))).unwrap();
    let primary_cut = block_on(shard.cut_back(0));
    assert!(refused(&primary_cut), "{primary_cut:?}");
    drop(shard);

    let h = harness();
    let shard = Arc::new(h.open_real());
    let ([b, c], [marked, a_last, b_last, c_last]) =
        b_and_c_held_on_a_deposed_primary_replica(&shard);
    for through in [marked, b_last - 1, c_last + 3] {
        let cut = block_on(shard.cut_back(through));
        assert!(refused(&cut), "{through}: {cut:?}");
    }
    assert_eq!(
        (shard.committed_seq(), shard.durable_seq()),
        (a_last, c_last)
    );
    assert!(!b.is_finished() && !c.is_finished());

    assert_eq!(block_on(shard.cut_back(b_last)).unwrap(), b_last);
    let c = join_within(c, "the append cut");
    assert!(matches!(c, Err(AppendError::NotPrimaryReplica)), "{c:?}");
    assert_eq!(
        (shard.committed_seq(), shard.durable_seq()),
        (a_last, b_last)
    );
    assert!(shard.ship_log(b_last + 1, u64::MAX).unwrap().is_empty());
    assert!(!b.is_finished(), "held for its commit");
    assert_eq!(
        block_on(shard.cut_back(b_last)).unwrap(),
        b_last,
        "nothing more"
    );
    assert_eq!(block_on(shard.commit_through(b_last)).unwrap(), b_last);
    assert_eq!(join_within(b, "b once committed").unwrap().last_seq, b_last);
    // At the committed Seq, the end of the log: nothing to cut.
    assert_eq!(block_on(shard.cut_back(b_last)).unwrap(), b_last);

    let named = ReplicaState {
        role: ReplicaRole::PrimaryReplica,
        primary_term: 3,
        outside_commit: false,
    };
    block_on(shard.set_replica(named)).unwrap();
    let s = Arc::clone(&shard);
    let c = std::thread::spawn(move || append(&s, "c", vec![put("pk-c", b"3")]));
    let c = join_within(c, "c appended anew, its Op id free").unwrap();
    assert!(c.first_seq > b_last + 3, "past the marker: {c:?}");
    drop(shard);
    let shard = h.open_real();
    let ops: Vec<_> = committed(&shard).into_iter().map(|b| b.op_id).collect();
    let (a, b, c) = (b"a".to_vec(), b"b".to_vec(), b"c".to_vec());
    assert_eq!(ops, [marker(1), a, b, marker(3), c]);
}

/// A power cut at each step of a cut back: before the truncation, before its sync, and once it
/// is synced (`replica.cut`). The reopen finds the log whole, the Batches past the committed Seq
/// held again, or cut; the committed Seq where it was, nothing past it consumed; and the cut
/// made again leaves the log at the end of "b" (thoth-ng-6xc9.8).
#[test]
fn a_crash_at_each_step_of_a_cut_back_reopens_with_the_log_whole_or_cut() {
    for step in ["truncate", "sync", "replica.cut"] {
        let h = harness();
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let shard = Arc::new(h.open(fault.clone()));
        let (held, [_, a_last, b_last, c_last]) = b_and_c_held_on_a_deposed_primary_replica(&shard);
        match step {
            "truncate" => fault.crash_at(OpKind::SetLen, fault.op_count(OpKind::SetLen) + 1),
            "sync" => fault.crash_at(OpKind::SyncData, fault.op_count(OpKind::SyncData) + 1),
            point => fault.arm_crash_point(point),
        }
        let cut = block_on(shard.cut_back(b_last));
        assert!(fault.crashed() && cut.is_err(), "{step}: {cut:?}");
        for append in held {
            join_within(append, "a held append fails with the writer").unwrap_err();
        }
        drop(shard);
        let shard = h.open(fault.recover());
        let durable = if step == "replica.cut" {
            b_last
        } else {
            c_last
        };
        let seqs = (shard.committed_seq(), shard.durable_seq());
        assert_eq!(seqs, (a_last, durable), "{step}");
        assert_eq!(shard.replica(), outside(ReplicaRole::SecondaryReplica, 2));
        assert!(shard.get(b"pk-b").unwrap().is_none(), "{step}");
        assert_eq!(block_on(shard.cut_back(b_last)).unwrap(), b_last, "{step}");
        drop(shard);
        let shard = h.open_real();
        let seqs = (shard.committed_seq(), shard.durable_seq());
        assert_eq!(seqs, (a_last, b_last), "{step}");
    }
}

/// Waiting for a commit is never a stop in the writer's loop (clustering design 9.2): with the
/// committed Seq held back it appends and syncs every later Batch, its durable Seq passing the
/// committed one, and acknowledges each once the committed Seq reaches it, timing the wait.
#[test]
fn the_writer_appends_and_syncs_on_while_batches_wait_and_acknowledges_each_once_committed() {
    let h = harness();
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open_real()));
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let committed = shard.committed_seq();
    let seqs = shard.watch_seqs();

    let mut ends = Vec::new();
    let waiting: Vec<Held> = (0..5)
        .map(|i| {
            let t = append_held(
                &shard,
                &format!("op-{i}"),
                vec![put(&format!("pk-{i}"), b"x")],
            );
            ends.push(shard.durable_seq());
            t
        })
        .collect();
    assert!(
        ends.windows(2).all(|w| w[0] < w[1]),
        "each Batch synced: {ends:?}"
    );
    assert_eq!(shard.committed_seq(), committed);
    assert!(waiting.iter().all(|t| !t.is_finished()));
    assert_eq!(*seqs.borrow(), (ends[4], committed));

    // The committed Seq moves through the third: the first three are acknowledged, at their Seqs.
    assert_eq!(block_on(shard.commit_through(ends[2])).unwrap(), ends[2]);
    assert_eq!(*seqs.borrow(), (ends[4], ends[2]));
    let mut waiting = waiting.into_iter();
    for end in &ends[..3] {
        let ack = join_within(waiting.next().unwrap(), "acknowledged once committed").unwrap();
        assert_eq!(ack.last_seq, *end);
    }
    let rest: Vec<Held> = waiting.collect();
    assert!(rest.iter().all(|t| !t.is_finished()));
    assert_eq!(block_on(shard.commit_through(ends[4])).unwrap(), ends[4]);
    for (t, end) in rest.into_iter().zip(&ends[3..]) {
        assert_eq!(join_within(t, "the rest").unwrap().last_seq, *end);
    }
    let waits = telemetry.snapshot();
    let waits = waits
        .histogram(metric_names::COMMIT_WAIT_SECONDS, &[])
        .unwrap();
    assert_eq!(waits.count, 5, "{waits:?}");
}

/// A sync that fails while Batches wait for their commit fails the writer with that error,
/// which the held Batches and the one it was syncing hear: the writer does not panic over the
/// hold its failure just emptied.
#[test]
fn a_failed_sync_with_batches_held_fails_them_with_its_error() {
    let h = harness();
    let (gate_fs, gate) = GateFs::unsynced();
    let shard = Arc::new(h.open(gate_fs));
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let a = append_held(&shard, "a", vec![put("pk-a", b"1")]);
    gate.close();
    let s = Arc::clone(&shard);
    let b = std::thread::spawn(move || append(&s, "b", vec![put("pk-b", b"2")]));
    gate.wait_for_blocked(1);
    gate.open(true);
    for (op, t) in [("a", a), ("b", b)] {
        let got = join_within(t, "failed with the writer");
        let failed =
            matches!(&got, Err(AppendError::Failed(e)) if !e.to_string().contains("panicked"));
        assert!(failed, "{op}: {got:?}");
    }
}

/// Under an outside commit a Batch waiting for its commit keeps its units of the ingest
/// budgets: a commit that does not come holds new Batches back, never memory they would grow.
#[test]
fn batches_waiting_for_their_commit_hold_the_ingest_budgets_until_it() {
    let mut config = small_config();
    config.log.group_commit_max_backlog_batches = 3;
    let h = harness_with(config);
    let shard = Arc::new(h.open_real());
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let held: Vec<Held> = (0..3)
        .map(|i| append_held(&shard, &format!("op-{i}"), vec![put("pk", b"x")]))
        .collect();
    // Admitted, it would wait for its commit: on a thread of its own.
    let s = Arc::clone(&shard);
    let fourth = std::thread::spawn(move || {
        let wait = Duration::from_millis(50);
        block_on(s.append_batch_within("op-3".into(), vec![put("pk", b"y")], wait))
    });
    let refused = join_within(fourth, "the fourth Batch refused");
    assert!(
        matches!(refused, Err(AppendError::Backpressure { .. })),
        "{refused:?}"
    );
    block_on(shard.commit_through(shard.durable_seq())).unwrap();
    for t in held {
        join_within(t, "committed").unwrap();
    }
    let next = append_held(&shard, "op-4", vec![put("pk", b"z")]);
    assert!(
        !next.is_finished(),
        "admitted once the commit freed the budgets"
    );
    block_on(shard.commit_through(shard.durable_seq())).unwrap();
    join_within(next, "committed").unwrap();
}

/// The active log's size on disk.
fn active_len(h: &Harness) -> u64 {
    std::fs::metadata(h.active_log()).map_or(0, |m| m.len())
}

/// A rotation waits for the Batches held past the committed Seq, so under steady ingest with
/// the commit always one Batch behind, a full active log would never rotate: the Batches
/// after it wait instead, until a commit empties the hold, and the log stays within its seal
/// size and one Batch (thoth-ng-6xc9.26).
#[test]
fn under_steady_ingest_with_the_commit_behind_the_active_log_stays_bounded() {
    let h = harness_with(derived_config(2));
    let shard = Arc::new(h.open(unsynced_fs()));
    block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
    let seal = h.config.log.seal_size_bytes;
    let (mut behind, mut max, mut waited) = (shard.committed_seq(), 0, 0);
    let mut acks = Vec::new();
    for i in 0..64 {
        let full = active_len(&h) >= seal;
        let before = shard.durable_seq();
        let s = Arc::clone(&shard);
        let mutations = vec![put(&format!("pk-{i}"), &[7; 200])];
        acks.push(std::thread::spawn(move || {
            append(&s, &format!("op-{i}"), mutations)
        }));
        if full {
            // The full log holds the last Batch past the committed Seq: this one waits for the
            // commit, the rotation, and only then lands.
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(
                shard.durable_seq(),
                before,
                "Batch {i} waits for the rotation"
            );
            waited += 1;
            block_on(shard.commit_through(before)).unwrap();
        }
        eventually("the Batch durable", || shard.durable_seq() > before);
        // One Batch behind: the hold is never empty between commits.
        block_on(shard.commit_through(behind)).unwrap();
        behind = before;
        max = max.max(active_len(&h));
    }
    block_on(shard.commit_through(shard.durable_seq())).unwrap();
    for t in acks {
        join_within(t, "acknowledged").unwrap();
    }
    assert!(waited >= 3, "{waited} rotations waited for their commit");
    assert!(max < seal + 1024, "the active log reached {max} bytes");
}

// The reference model: random appends, commits from outside, seals, visibility steps and power
// cuts, at a named point or the next sync, on a Primary Replica under an outside commit.

#[derive(Debug, Clone)]
enum Op {
    Append(u8),
    /// Commits through the `k`-th held Batch, or one Seq short of its end.
    Commit {
        k: usize,
        inside: bool,
    },
    Arm(Option<&'static str>),
    Reopen,
    AgeSeal,
    Visibility,
}

const POINTS: [&str; 11] = [
    "commit.appended",
    "commit.synced",
    "commit.taking",
    "commit.recorded",
    "manifest.synced",
    "current.synced",
    "current.renamed",
    "current.dir_synced",
    "seal.pack_synced",
    "seal.pack_renamed",
    "active.next_synced",
];

fn op() -> impl Strategy<Value = Op> {
    let point = prop_oneof![Just(None), prop::sample::select(&POINTS[..]).prop_map(Some)];
    prop_oneof![
        8 => (0..3u8).prop_map(Op::Append),
        4 => (0..4usize, any::<bool>()).prop_map(|(k, inside)| Op::Commit { k, inside }),
        1 => point.prop_map(Op::Arm),
        1 => Just(Op::Reopen),
        2 => Just(Op::AgeSeal),
        2 => Just(Op::Visibility),
    ]
}

const KEYS: u32 = 5;

fn mutations(op: u32, content: u8) -> Vec<RecordBody> {
    let c = u32::from(content);
    (0..=c)
        .map(|i| match i % 2 {
            0 => put(
                &format!("pk-{}", (op + i) % KEYS),
                format!("{op}/{i}").as_bytes(),
            ),
            _ => delete(&format!("pk-{}", (op * 3 + c + i) % KEYS)),
        })
        .collect()
}

/// A Batch of the model: its Op id number, content and Ack.
type Batch = (u32, u8, Ack);

#[derive(Default)]
struct Model {
    committed: Vec<Batch>,
    /// Durable, past the committed Seq, with the append waiting on each, if any.
    held: Vec<(Batch, Option<Held>)>,
    /// Appends that failed: each may or may not be durable, in order after `held`.
    in_doubt: Vec<(u32, u8)>,
    /// A commit that failed through this Seq: recorded or not.
    commit_in_doubt: Option<u64>,
    next_op: u32,
}

impl Model {
    fn committed_seq(&self) -> u64 {
        self.committed.last().map_or(0, |b| b.2.last_seq)
    }

    fn durable_seq(&self) -> u64 {
        self.held
            .last()
            .map_or(self.committed_seq(), |b| b.0 .2.last_seq)
    }

    /// Moves the held Batches through `seq` to the committed ones, each append resolving with
    /// its Ack.
    fn commit(&mut self, seq: u64) -> Result<(), TestCaseError> {
        let n = self.held.partition_point(|(b, _)| b.2.last_seq <= seq);
        for (batch, waiting) in self.held.drain(..n) {
            if let Some(t) = waiting {
                let got = join_within(t, "a committed append");
                prop_assert_eq!(got.ok(), Some(batch.2));
            }
            self.committed.push(batch);
        }
        Ok(())
    }
}

fn op_id(op: u32) -> String {
    format!("op-{op}")
}

struct Sut {
    h: Harness,
    fault: Arc<FaultFs>,
    shard: Option<Arc<Shard>>,
}

impl Sut {
    fn shard(&self) -> &Arc<Shard> {
        self.shard.as_ref().unwrap()
    }

    /// Every consumer reads through the model's committed Seq and no further, and shipping
    /// through its durable one. A read may fail only once the power is off.
    fn check(&self, model: &Model) -> Result<(), TestCaseError> {
        let shard = self.shard();
        if self.fault.crashed() {
            return Ok(());
        }
        let committed = model.committed_seq();
        prop_assert_eq!(shard.committed_seq(), committed);
        prop_assert_eq!(shard.durable_seq(), model.durable_seq());
        let mut current: HashMap<String, (Vec<u8>, u64)> = HashMap::new();
        for (op, content, ack) in &model.committed {
            for (i, m) in mutations(*op, *content).into_iter().enumerate() {
                match m {
                    RecordBody::Put(p) => {
                        let pk = String::from_utf8(p.pk).unwrap();
                        current.insert(pk, (p.payload, ack.first_seq + 1 + i as u64));
                    }
                    RecordBody::DeleteById { pk } => {
                        current.remove(&String::from_utf8(pk).unwrap());
                    }
                    _ => unreachable!(),
                }
            }
        }
        for k in 0..KEYS {
            let pk = format!("pk-{k}");
            let got = match shard.get(pk.as_bytes()) {
                Ok(got) => got.map(|r| (r.payload, r.doc_key.put_seq)),
                Err(_) if self.fault.crashed() => return Ok(()),
                Err(e) => return Err(TestCaseError::fail(format!("get {pk}: {e}"))),
            };
            prop_assert_eq!(got, current.get(&pk).cloned(), "get {}", pk);
        }
        let batches = |b: &[&Batch]| -> Vec<(Vec<u8>, Vec<RecordBody>, u64)> {
            (b.iter())
                .map(|(op, c, ack)| (op_id(*op).into_bytes(), mutations(*op, *c), ack.last_seq))
                .collect()
        };
        let read = |records: Vec<LogRecord>, after: u64| -> Vec<_> {
            (regroup_from(records, after).into_iter())
                .map(|b| (b.op_id, b.mutations, b.last_seq))
                .collect()
        };
        let mut replayed = Vec::new();
        if let Err(e) = shard.replay(1, |r| replayed.push(r.clone())) {
            prop_assert!(self.fault.crashed(), "replay: {}", e);
            return Ok(());
        }
        let all: Vec<&Batch> = model.committed.iter().collect();
        prop_assert_eq!(read(replayed, 0), batches(&all));
        let shipped = match shard.ship_log(committed + 1, u64::MAX) {
            Ok(records) => records,
            Err(_) if self.fault.crashed() => return Ok(()),
            Err(e) => return Err(TestCaseError::fail(format!("ship: {e}"))),
        };
        let held: Vec<&Batch> = model.held.iter().map(|(b, _)| b).collect();
        prop_assert_eq!(read(shipped, committed), batches(&held));
        prop_assert!(
            last_packed(shard) <= committed,
            "a Pack past the committed Seq"
        );
        prop_assert!(visibility_seq(shard) <= committed, "visibility past it");
        Ok(())
    }

    /// Power cut (if not already), a reopen, then the model's doubts settled against what it
    /// recovered.
    fn reopen(&mut self, model: &mut Model) -> Result<(), TestCaseError> {
        let recovered = self.fault.recover();
        // A held append waits until the writer fails: a commit after the power cut fails it.
        let _ = block_on(self.shard().commit_through(u64::MAX));
        for (_, waiting) in &mut model.held {
            if let Some(t) = waiting.take() {
                let got = join_within(t, "a held append failed with its writer");
                prop_assert!(matches!(got, Err(AppendError::Failed(_))), "{:?}", got);
            }
        }
        let old = self.shard.take().unwrap();
        drop(Arc::into_inner(old).expect("no other holder"));
        self.fault = Arc::new(FaultFs::new(recovered));
        self.shard = Some(Arc::new(self.h.open(self.fault.clone())));
        prop_assert!(self.shard().replica().outside_commit, "kept with the role");
        let committed = self.shard().committed_seq();
        match model.commit_in_doubt.take() {
            Some(seq) if committed == seq => model.commit(seq)?,
            _ => {}
        }
        prop_assert_eq!(
            committed,
            model.committed_seq(),
            "the committed Seq recorded"
        );
        // The held Batches survive, and an in-doubt one may follow them.
        let from = model.durable_seq();
        let tail = self.shard().ship_log(from + 1, u64::MAX).unwrap();
        for b in regroup_from(tail, from) {
            let i = model.in_doubt.iter().position(|(op, c)| {
                b.op_id == op_id(*op).into_bytes() && b.mutations == mutations(*op, *c)
            });
            prop_assert!(i.is_some(), "an extra Batch {:?}", b.op_id);
            let (op, content) = model.in_doubt.remove(i.unwrap());
            let ack = Ack {
                first_seq: b.first_seq,
                last_seq: b.last_seq,
            };
            model.held.push(((op, content, ack), None));
        }
        model.in_doubt.clear();
        self.check(model)
    }

    fn step(&mut self, op: &Op, model: &mut Model) -> Result<(), TestCaseError> {
        match *op {
            Op::Append(content) => {
                let op = model.next_op;
                model.next_op += 1;
                let t = append_held(self.shard(), &op_id(op), mutations(op, content));
                if t.is_finished() {
                    let got = t.join().unwrap();
                    prop_assert!(matches!(got, Err(AppendError::Failed(_))), "{:?}", got);
                    model.in_doubt.push((op, content));
                    return self.reopen(model);
                }
                let first_seq = model.durable_seq() + 1;
                let last_seq = first_seq + mutations(op, content).len() as u64 + 1;
                let ack = Ack {
                    first_seq,
                    last_seq,
                };
                model.held.push(((op, content, ack), Some(t)));
            }
            Op::Commit { k, inside } => {
                let Some(((_, _, ack), _)) = model.held.get(k.min(model.held.len().max(1) - 1))
                else {
                    return self.check(model);
                };
                let through = ack.last_seq - u64::from(inside);
                match block_on(self.shard().commit_through(through)) {
                    Ok(seq) => {
                        model.commit(through)?;
                        prop_assert_eq!(seq, model.committed_seq());
                    }
                    Err(AppendError::Failed(_)) => {
                        prop_assert!(self.fault.crashed(), "a commit failed with the power on");
                        let n = model.held.partition_point(|(b, _)| b.2.last_seq <= through);
                        if n > 0 {
                            model.commit_in_doubt = Some(model.held[n - 1].0 .2.last_seq);
                        }
                        return self.reopen(model);
                    }
                    Err(e) => prop_assert!(false, "commit through {}: {}", through, e),
                }
            }
            Op::Arm(None) => self
                .fault
                .crash_at(OpKind::SyncData, self.fault.op_count(OpKind::SyncData) + 1),
            Op::Arm(Some(point)) => self.fault.arm_crash_point(point),
            Op::Reopen => return self.reopen(model),
            Op::AgeSeal => {
                self.h.clock.advance(self.h.config.log.seal_age);
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            Op::Visibility => {
                let stepped = (|| {
                    let config = self.h.config.clone();
                    let mut w = VisibilityWorker::new(self.shard(), None, config)?;
                    while w.step(self.shard())? != VisibilityStep::Idle {}
                    Ok::<_, VisibilityError>(())
                })();
                match stepped {
                    Ok(()) => prop_assert_eq!(visibility_seq(self.shard()), model.committed_seq()),
                    Err(_) if self.fault.crashed() => return self.reopen(model),
                    Err(e) => prop_assert!(false, "visibility worker failed: {}", e),
                }
            }
        }
        if self.fault.crashed() {
            return self.reopen(model);
        }
        self.check(model)
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn the_committed_seq_bounds_every_consumer_across_appends_commits_and_crashes(
        ops in prop::collection::vec(op(), 1..30)
    ) {
        // Never full by size: a full log holding a Batch past the committed Seq makes the next
        // append wait for a commit (thoth-ng-6xc9.26), which the model does not follow.
        let mut config = derived_config(2);
        config.log.seal_size_bytes = 1 << 20;
        let h = harness_with(config);
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let shard = Arc::new(h.open(fault.clone()));
        block_on(shard.set_replica(outside(ReplicaRole::PrimaryReplica, 0))).unwrap();
        let mut sut = Sut { h, fault, shard: Some(shard) };
        let mut model = Model::default();
        for op in &ops {
            sut.step(op, &mut model)?;
        }
        sut.reopen(&mut model)?;
    }
}

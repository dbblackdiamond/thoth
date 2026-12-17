//! A Shard with a Replication group applies committed entries alike on every Replica (RS1): two
//! Shards on separate directories, their clocks hours apart, fed the same entries, hold the same
//! log record for record (Seqs, commit times, entry ids), the same Revision of every key and give
//! the same Op id outcome to every entry, and all of it is what a reference model says. One
//! Replica is handed each entry as it comes, the other runs of them at once, which its writer
//! decides in groups.
mod common;
use common::*;
use proptest::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::clock::ManualClock;
use thoth_engine::fs::{FaultFs, Fs, RealFs};
use thoth_engine::log::{
    Ack, AppendError, Appended, AppliedPosition, CommittedBatch, Engine, LogError, Shard,
};
use thoth_format::{EntryId, LogRecord, RecordBody};

const RETENTION_MS: u64 = 3_600_000;
const HOUR_MS: i64 = 3_600_000;

fn open_replicated(h: &Harness, fs: Arc<dyn Fs>) -> Result<Shard, LogError> {
    Engine::open(
        &h.root.join("derived").join("directories"),
        h.config.clone(),
    )?
    .open_replicated_shard(fs, &h.root, IDENTITY, h.clock.clone())
}

fn entry(index: u64) -> EntryId {
    EntryId {
        primary_term: 1 + index / 10,
        index,
    }
}

fn mutations(op: u16, content: u8) -> Vec<RecordBody> {
    let (o, c) = (op as u32, content as u32);
    (0..=c)
        .map(|i| match i % 2 {
            0 => put(
                &format!("pk-{}", (o + i) % 5),
                format!("{op}/{content}/{i}").as_bytes(),
            ),
            _ => delete(&format!("pk-{}", (o * 3 + c + i) % 5)),
        })
        .collect()
}

fn committed(shard: &Shard, index: u64, at: u64, op: u16, content: u8) -> CommittedBatch {
    CommittedBatch {
        entry: entry(index),
        proposed_at_ms: at,
        op_id_retention_ms: RETENTION_MS,
        batch: shard
            .prepare_replicated(format!("op-{op}").into_bytes(), mutations(op, content))
            .unwrap(),
    }
}

fn apply(shard: &Shard, c: &CommittedBatch) -> Result<Appended, AppendError> {
    block_on(shard.apply_committed(c.clone()))
}

/// Hands every entry to the writer before awaiting the first answer, so it decides several in
/// one group, and checks each answer.
fn apply_all(shard: &Shard, entries: &[(CommittedBatch, Outcome)]) -> Result<(), TestCaseError> {
    let sent: Vec<_> = (entries.iter())
        .map(|(c, _)| shard.apply_committed(c.clone()))
        .collect();
    for (got, (_, want)) in sent.into_iter().zip(entries) {
        prop_assert_eq!(outcome(block_on(got))?, want.clone());
    }
    Ok(())
}

fn records(shard: &Shard) -> Vec<LogRecord> {
    let mut out = Vec::new();
    shard.replay(1, |r| out.push(r.clone())).unwrap();
    out
}

fn reads(shard: &Shard) -> Vec<Option<(Vec<u8>, u64)>> {
    (0..5)
        .map(|k| {
            let r = shard.get(format!("pk-{k}").as_bytes()).unwrap();
            r.map(|r| (r.payload, r.doc_key.put_seq))
        })
        .collect()
}

/// What an entry's outcome is, as the model and the Shards report it.
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    New(Ack),
    Duplicate(Ack),
    Conflict,
}

fn outcome(r: Result<Appended, AppendError>) -> Result<Outcome, TestCaseError> {
    match r {
        Ok(a) if a.deduped => Ok(Outcome::Duplicate(a.ack)),
        Ok(a) => Ok(Outcome::New(a.ack)),
        Err(AppendError::OpIdConflict) => Ok(Outcome::Conflict),
        Err(e) => Err(TestCaseError::fail(format!("apply failed: {e}"))),
    }
}

/// RS1 as a reference: the logical time, the Op ids inside retention at it, the next Seq.
#[derive(Default)]
struct Model {
    logical_ms: u64,
    next_seq: u64,
    ops: HashMap<u16, (u8, Ack, u64)>,
    /// Each new Batch's commit time, by its first Seq.
    commit_times: HashMap<u64, u64>,
}

impl Model {
    fn apply(&mut self, op: u16, content: u8, proposed_at_ms: u64) -> Outcome {
        let at = proposed_at_ms.max(self.logical_ms);
        self.logical_ms = at;
        let live = (self.ops.get(&op)).filter(|(_, _, t)| at < t + RETENTION_MS);
        match live {
            Some(&(c, ack, _)) if c == content => Outcome::Duplicate(ack),
            Some(_) => Outcome::Conflict,
            None => {
                let first_seq = self.next_seq.max(1);
                let ack = Ack {
                    first_seq,
                    last_seq: first_seq + 1 + mutations(op, content).len() as u64,
                };
                self.next_seq = ack.last_seq + 1;
                self.ops.insert(op, (content, ack, at));
                self.commit_times.insert(first_seq, at);
                Outcome::New(ack)
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Step {
    /// A committed entry of Op id `op` with `content`, proposed `step_ms` after the last.
    Entry { op: u16, content: u8, step_ms: i64 },
    /// An entry of Op id `op` proposed when its record expires, or 1 ms before: the boundary.
    Edge { op: u16, content: u8, before: bool },
    /// Replica `which`'s clock jumps by `by_ms` and its maintenance runs: a sweep, if one is due.
    Clock { which: usize, by_ms: i64 },
    /// Replica `which` closes and opens again; the entries past its Applied position are applied
    /// again, as its Replication group would.
    Reopen { which: usize },
    /// An entry `back` before the last is delivered to both again.
    Redeliver { back: usize },
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        10 => (0..5u16, 0..3u8, -2 * HOUR_MS..2 * HOUR_MS)
            .prop_map(|(op, content, step_ms)| Step::Entry { op, content, step_ms }),
        2 => (0..5u16, 0..3u8, any::<bool>())
            .prop_map(|(op, content, before)| Step::Edge { op, content, before }),
        2 => (0..2usize, -10 * HOUR_MS..10 * HOUR_MS)
            .prop_map(|(which, by_ms)| Step::Clock { which, by_ms }),
        1 => (0..2usize).prop_map(|which| Step::Reopen { which }),
        1 => (0..4usize).prop_map(|back| Step::Redeliver { back }),
    ]
}

fn config() -> thoth_engine::config::EngineConfig {
    let mut c = small_config();
    // A sweep is due at every clock step; this Node's own retention would expire everything.
    c.log.op_id_sweep_interval = Duration::from_millis(1);
    c.log.op_id_retention = Duration::from_millis(1);
    c.validate().unwrap();
    c
}

struct Replica {
    h: Harness,
    shard: Option<Shard>,
}

impl Replica {
    fn new(clock_ms: u64) -> Self {
        let mut h = harness_with(config());
        h.clock = Arc::new(ManualClock::new(clock_ms));
        let shard = Some(open_replicated(&h, Arc::new(RealFs)).unwrap());
        Self { h, shard }
    }

    fn shard(&self) -> &Shard {
        self.shard.as_ref().unwrap()
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn replicas_apply_committed_entries_alike(steps in prop::collection::vec(step(), 1..40)) {
        let start = 1_700_000_000_000u64;
        // Seven hours apart, the retention one hour: either clock would expire Op ids early.
        let mut replicas = [Replica::new(start), Replica::new(start + 7 * HOUR_MS as u64)];
        let mut model = Model::default();
        let mut log: Vec<(CommittedBatch, Outcome)> = Vec::new();
        let mut proposed = start;
        // Replica 1 is handed the entries from `pending` on, together, before any other step.
        let mut pending = 0;
        for step in steps {
            let next = match step {
                Step::Entry { op, content, step_ms } => {
                    Some((op, content, proposed.saturating_add_signed(step_ms)))
                }
                Step::Edge { op, content, before } => (model.ops.get(&op))
                    .map(|&(_, _, t)| (op, content, t + RETENTION_MS - before as u64)),
                _ => None,
            };
            if let Some((op, content, at)) = next {
                proposed = at;
                let c = committed(replicas[0].shard(), log.len() as u64 + 1, at, op, content);
                let want = model.apply(op, content, at);
                prop_assert_eq!(outcome(apply(replicas[0].shard(), &c))?, want.clone());
                log.push((c, want));
                continue;
            }
            apply_all(replicas[1].shard(), &log[pending..])?;
            pending = log.len();
            match step {
                Step::Entry { .. } | Step::Edge { .. } => {}
                Step::Clock { which, by_ms } => {
                    let clock = &replicas[which].h.clock;
                    clock.set(thoth_engine::clock::Clock::now_ms(&**clock).saturating_add_signed(by_ms));
                    std::thread::sleep(Duration::from_millis(10));
                }
                Step::Reopen { which } => {
                    let r = &mut replicas[which];
                    r.shard = None;
                    r.shard = Some(open_replicated(&r.h, Arc::new(RealFs)).unwrap());
                    let from = r.shard().applied().unwrap().entry.map_or(0, |e| e.index);
                    // Entry indexes run from 1 with the log's positions.
                    apply_all(r.shard(), &log[from as usize..])?;
                }
                Step::Redeliver { back } => {
                    let Some(i) = log.len().checked_sub(1 + back) else { continue };
                    for r in &replicas {
                        let got = apply(r.shard(), &log[i].0);
                        prop_assert!(
                            matches!(got, Err(AppendError::EntryApplied { .. })),
                            "an applied entry is never applied again: {:?}", got
                        );
                    }
                }
            }
        }
        apply_all(replicas[1].shard(), &log[pending..])?;
        let [a, b] = &replicas;
        let (ra, rb) = (records(a.shard()), records(b.shard()));
        prop_assert_eq!(&ra, &rb, "the two logs are alike record for record");
        prop_assert_eq!(reads(a.shard()), reads(b.shard()));
        for r in &ra {
            if let RecordBody::BatchCommit(commit) = &r.body {
                let first = r.seq - 1 - commit.actual_count as u64;
                prop_assert_eq!(Some(&commit.committed_at_ms), model.commit_times.get(&first));
                prop_assert!(commit.entry.is_some());
            }
        }
        let want = AppliedPosition {
            entry: log.last().map(|(c, _)| c.entry),
            seq: model.next_seq.saturating_sub(1),
            logical_time_ms: model.logical_ms,
        };
        prop_assert_eq!(a.shard().applied(), Some(want));
        prop_assert_eq!(b.shard().applied(), Some(want));
    }
}

#[test]
fn a_duplicate_takes_no_seq_and_a_conflict_is_the_same_on_both() {
    let replicas = [
        Replica::new(1_000),
        Replica::new(1_000 + 5 * HOUR_MS as u64),
    ];
    let s = replicas[0].shard();
    let first = committed(s, 1, 10_000, 1, 0);
    let again = CommittedBatch {
        entry: entry(2),
        ..first.clone()
    };
    let other = committed(s, 3, 10_000, 1, 2);
    for r in &replicas {
        let new = apply(r.shard(), &first).unwrap();
        assert!(!new.deduped);
        let dup = apply(r.shard(), &again).unwrap();
        assert_eq!((dup.ack, dup.deduped), (new.ack, true));
        assert_eq!(r.shard().committed_seq(), new.ack.last_seq, "no Seq taken");
        assert!(matches!(
            apply(r.shard(), &other),
            Err(AppendError::OpIdConflict)
        ));
    }
}

#[test]
fn a_proposed_time_below_the_last_does_not_move_time_back() {
    let r = Replica::new(1_000);
    let s = r.shard();
    apply(s, &committed(s, 1, 50_000, 1, 0)).unwrap();
    apply(s, &committed(s, 2, 20_000, 2, 0)).unwrap();
    assert_eq!(s.applied().unwrap().logical_time_ms, 50_000);
    let times: Vec<_> = (records(s).into_iter())
        .filter_map(|r| match r.body {
            RecordBody::BatchCommit(c) => Some(c.committed_at_ms),
            _ => None,
        })
        .collect();
    assert_eq!(times, [50_000, 50_000]);
}

#[test]
fn an_applied_entry_is_refused_even_after_a_reopen() {
    let mut r = Replica::new(1_000);
    let e1 = committed(r.shard(), 4, 10_000, 1, 0);
    let e2 = committed(r.shard(), 9, 10_000, 2, 0);
    apply(r.shard(), &e1).unwrap();
    apply(r.shard(), &e2).unwrap();
    let refused = |s: &Shard, c: &CommittedBatch| matches!(apply(s, c), Err(AppendError::EntryApplied { applied, .. }) if applied == entry(9));
    assert!(refused(r.shard(), &e1) && refused(r.shard(), &e2));
    let seq = r.shard().committed_seq();
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, Arc::new(RealFs)).unwrap());
    assert!(refused(r.shard(), &e1) && refused(r.shard(), &e2));
    assert_eq!(r.shard().committed_seq(), seq);
}

#[test]
fn local_appends_are_refused_with_a_group_and_entries_without_one() {
    let r = Replica::new(1_000);
    let got = append(r.shard(), "op", vec![put("pk", b"v")]);
    assert!(matches!(got, Err(AppendError::Replicated)), "{got:?}");
    let plain = harness();
    let shard = plain.open_real();
    let c = committed(&shard, 1, 1, 1, 0);
    let got = block_on(shard.apply_committed(c));
    assert!(matches!(got, Err(AppendError::NotReplicated)), "{got:?}");
    // A Shard without a group writes no entry id: its BatchCommits encode as before.
    append(&shard, "op", vec![put("pk", b"v")]).unwrap();
    for r in records(&shard) {
        if let RecordBody::BatchCommit(c) = r.body {
            assert_eq!(c.entry, None);
        }
    }
}

/// A power cut after the Canonical sync, before the directories are published: the reopened
/// Shard holds the Batch once, names its entry in its BatchCommit and its Applied position, and
/// answers the entry delivered again, and a retry of its Op id, without a second Batch.
#[test]
fn a_crash_between_the_canonical_sync_and_the_directories_applies_the_batch_once() {
    let mut r = Replica::new(1_000);
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, fault.clone()).unwrap());
    let first = committed(r.shard(), 1, 10_000, 1, 0);
    let ack = apply(r.shard(), &first).unwrap().ack;
    let crashing = committed(r.shard(), 2, 11_000, 2, 1);
    fault.arm_crash_point("commit.synced");
    assert!(matches!(
        apply(r.shard(), &crashing),
        Err(AppendError::Failed(_))
    ));
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, fault.recover()).unwrap());
    let s = r.shard();
    let applied = s.applied().unwrap();
    assert_eq!(applied.entry, Some(entry(2)));
    assert_eq!(applied.logical_time_ms, 11_000);
    let commits: Vec<_> = (records(s).into_iter())
        .filter_map(|r| match r.body {
            RecordBody::BatchCommit(c) => Some((c.op_id, c.entry)),
            _ => None,
        })
        .collect();
    assert_eq!(
        commits,
        [
            (b"op-1".to_vec(), Some(entry(1))),
            (b"op-2".to_vec(), Some(entry(2)))
        ]
    );
    let seq = s.committed_seq();
    assert!(matches!(
        apply(s, &crashing),
        Err(AppendError::EntryApplied { .. })
    ));
    let retry = CommittedBatch {
        entry: entry(3),
        ..crashing.clone()
    };
    let got = apply(s, &retry).unwrap();
    assert!(got.deduped);
    assert_eq!(got.ack.first_seq, ack.last_seq + 1);
    assert_eq!(s.committed_seq(), seq, "no second Batch");
    assert_eq!(
        s.get(b"pk-2").unwrap().map(|r| r.doc_key.put_seq),
        Some(got.ack.first_seq + 1)
    );
}

/// A power cut after the Batch is appended, before it is synced: the reopened Shard has lost it,
/// names the entry before as its Applied position, and applies the entry delivered again.
#[test]
fn a_crash_before_the_canonical_sync_loses_the_batch_and_the_entry_is_applied_again() {
    let mut r = Replica::new(1_000);
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, fault.clone()).unwrap());
    let first = committed(r.shard(), 1, 10_000, 1, 0);
    let ack = apply(r.shard(), &first).unwrap().ack;
    let crashing = committed(r.shard(), 2, 11_000, 2, 1);
    fault.arm_crash_point("commit.appended");
    assert!(matches!(
        apply(r.shard(), &crashing),
        Err(AppendError::Failed(_))
    ));
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, fault.recover()).unwrap());
    let s = r.shard();
    let applied = s.applied().unwrap();
    assert_eq!(applied.entry, Some(entry(1)));
    assert_eq!(applied.logical_time_ms, 10_000);
    assert_eq!(s.committed_seq(), ack.last_seq);
    let got = apply(s, &crashing).unwrap();
    assert!(!got.deduped);
    assert_eq!(got.ack.first_seq, ack.last_seq + 1);
    assert_eq!(s.applied().unwrap().entry, Some(entry(2)));
}

/// A Shard with a Replication group says so in its manifest: it opens only with one, so no
/// Batch reaches it outside its group whoever opens it; and a Shard that holds Batches written
/// without a group is not given one.
#[test]
fn a_shard_with_a_group_opens_only_with_one_and_one_with_batches_is_not_given_one() {
    let mut r = Replica::new(1_000);
    apply(r.shard(), &committed(r.shard(), 1, 10_000, 1, 0)).unwrap();
    r.shard = None;
    let engine = Engine::open(
        &r.h.root.join("derived").join("directories"),
        r.h.config.clone(),
    )
    .unwrap();
    let plain = engine.open_shard(Arc::new(RealFs), &r.h.root, IDENTITY, r.h.clock.clone());
    assert!(matches!(plain, Err(LogError::Replicated(_))));
    drop(engine);
    let one = r.h.try_open(Arc::new(RealFs));
    assert!(matches!(one, Err(LogError::Replicated(_))));
    r.shard = Some(open_replicated(&r.h, Arc::new(RealFs)).unwrap());
    assert_eq!(r.shard().applied().unwrap().entry, Some(entry(1)));

    let h = harness_with(config());
    append(&h.open_real(), "op", vec![put("pk", b"v")]).unwrap();
    let given = open_replicated(&h, Arc::new(RealFs));
    assert!(matches!(given, Err(LogError::NotReplicated(_))));
    let s = h.open_real();
    append(&s, "op-2", vec![put("pk", b"w")]).unwrap();
}

/// Compaction drops a Batch whose mutations it drops all of once its commit time is past
/// retention by this Node's clock; one a Replication group applied is kept, so the Shard still
/// names its Applied position at the next open, its clock hours on.
#[test]
fn compaction_keeps_every_batch_a_group_applied() {
    let mut r = Replica::new(1_000);
    let s = r.shard();
    let c = CommittedBatch {
        entry: entry(1),
        proposed_at_ms: 2_000,
        op_id_retention_ms: RETENTION_MS,
        batch: (s.prepare_replicated(b"op-1".to_vec(), vec![delete("never-written")])).unwrap(),
    };
    apply(s, &c).unwrap();
    s.settle_seals().unwrap();
    r.h.clock.advance(r.h.config.log.seal_age);
    eventually("an age seal", || !s.packs().is_empty());
    r.h.clock
        .advance(Duration::from_millis(10 * HOUR_MS as u64));
    flush_for_compaction(s, &r.h.config);
    let ids: Vec<u64> = s.packs().iter().map(|p| p.pack_id).collect();
    s.compact_packs(&ids).unwrap();
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, Arc::new(RealFs)).unwrap());
    assert_eq!(r.shard().applied().unwrap().entry, Some(entry(1)));
    let commits: Vec<_> = (records(r.shard()).into_iter())
        .filter_map(|r| match r.body {
            RecordBody::BatchCommit(c) => Some(c.entry),
            _ => None,
        })
        .collect();
    assert_eq!(commits, [Some(entry(1))]);
}

/// Entries after the last Batch move the logical time past an Op id's retention, and a sweep
/// runs; then the Shard reopens at its last Batch and the entries after it are applied again, at
/// their own times: each finds the Op id it found the first time (spec/recovery).
#[test]
fn a_sweep_removes_no_op_id_an_entry_applied_again_after_a_reopen_needs() {
    let mut r = Replica::new(1_000);
    let s = r.shard();
    let entries = [
        committed(s, 1, 10_000, 1, 0),
        committed(s, 2, 20_000, 2, 0),
        // op-1 again, the last moment it is recorded.
        committed(s, 3, 10_000 + RETENTION_MS - 1, 1, 0),
        // op-2 again, recorded still: the logical time passes op-1's retention.
        committed(s, 4, 15_000 + RETENTION_MS, 2, 0),
    ];
    let deduped = |s: &Shard, c: &[CommittedBatch]| -> Vec<bool> {
        c.iter().map(|c| apply(s, c).unwrap().deduped).collect()
    };
    assert_eq!(deduped(s, &entries), [false, false, true, true]);
    r.h.clock.advance(Duration::from_secs(1));
    std::thread::sleep(Duration::from_millis(100));
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, Arc::new(RealFs)).unwrap());
    assert_eq!(r.shard().applied().unwrap().entry, Some(entry(2)));
    assert_eq!(deduped(r.shard(), &entries[2..]), [true, true]);
}

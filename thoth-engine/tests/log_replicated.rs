//! A Shard with a Replication group applies committed entries alike on every Replica (RS1): two
//! Shards on separate directories, their clocks hours apart, fed the same entries, hold the same
//! log record for record (Seqs, commit times, entry ids), the same Revision of every key and give
//! the same Op id outcome to every entry, and all of it is what a reference model says. One
//! Replica is handed each entry as it comes, the other runs of them at once, which its writer
//! decides in groups. Each publishes its Replication checkpoint with its manifests, compacts and
//! loses power, and reopens from that Replication checkpoint and its Canonical log alike (RS4).
mod common;
use common::*;
use proptest::prelude::*;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::clock::ManualClock;
use thoth_engine::fs::{FaultFs, Fs, OpKind, RealFs};
use thoth_engine::log::{
    metric_names, Ack, AppendError, Appended, AppliedPosition, CommittedBatch, Engine, LogError,
    MembershipRecord, ReplicationCheckpoint, Shard,
};
use thoth_engine::manifest::{Manifest, ManifestDelta, ManifestStore};
use thoth_engine::telemetry::Telemetry;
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
    committed_under(shard, index, at, op, content, RETENTION_MS)
}

/// [`committed`], proposed under `retention_ms`.
fn committed_under(
    shard: &Shard,
    index: u64,
    at: u64,
    op: u16,
    content: u8,
    retention_ms: u64,
) -> CommittedBatch {
    let op_id = format!("op-{op}").into_bytes();
    CommittedBatch {
        entry: entry(index),
        proposed_at_ms: at,
        op_id_retention_ms: retention_ms,
        batch: (shard.prepare_replicated(op_id, mutations(op, content), at, retention_ms))
            .unwrap()
            .0,
    }
}

fn apply(shard: &Shard, c: &CommittedBatch) -> Result<Appended, AppendError> {
    block_on(shard.apply_committed(c.clone()))
}

/// A committed entry as a Replication group delivers it: a Batch, or none and maybe a
/// Membership change.
#[derive(Debug, Clone)]
enum Delivered {
    Batch(CommittedBatch),
    NoBatch(EntryId, Option<Vec<u8>>),
}

type Answer = Pin<Box<dyn Future<Output = Result<Option<Appended>, AppendError>> + Send>>;

impl Delivered {
    fn entry(&self) -> EntryId {
        match self {
            Self::Batch(c) => c.entry,
            Self::NoBatch(e, _) => *e,
        }
    }

    /// Hands it to the writer now; the answer resolves once applied.
    fn deliver(&self, shard: &Shard) -> Answer {
        match self {
            Self::Batch(c) => Box::pin({
                let f = shard.apply_committed(c.clone());
                async move { f.await.map(Some) }
            }),
            Self::NoBatch(e, m) => Box::pin({
                let f = shard.apply_without_batch(*e, m.clone());
                async move { f.await.map(|()| None) }
            }),
        }
    }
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
    NoBatch,
}

fn outcome(r: Result<Option<Appended>, AppendError>) -> Result<Outcome, TestCaseError> {
    match r {
        Ok(None) => Ok(Outcome::NoBatch),
        Ok(Some(a)) if a.deduped => Ok(Outcome::Duplicate(a.ack)),
        Ok(Some(a)) => Ok(Outcome::New(a.ack)),
        Err(AppendError::OpIdConflict) => Ok(Outcome::Conflict),
        Err(e) => Err(TestCaseError::fail(format!("apply failed: {e}"))),
    }
}

/// RS1 as a reference: the logical time, the time Op ids are expired through, the Op ids, the
/// next Seq; and the last Membership change (RS4).
#[derive(Default)]
struct Model {
    logical_ms: u64,
    /// The highest of each entry's time less its retention: an Op id committed at or before it
    /// is expired for every later entry, whatever retention that one carries.
    expired_through: Option<u64>,
    next_seq: u64,
    ops: HashMap<u16, (u8, Ack, u64)>,
    /// Each new Batch's commit time, by its first Seq.
    commit_times: HashMap<u64, u64>,
    membership: Option<MembershipRecord>,
}

impl Model {
    fn apply(&mut self, op: u16, content: u8, proposed_at_ms: u64, retention_ms: u64) -> Outcome {
        let at = proposed_at_ms.max(self.logical_ms);
        self.logical_ms = at;
        self.expired_through = self.expired_through.max(at.checked_sub(retention_ms));
        let through = self.expired_through;
        let live = (self.ops.get(&op)).filter(|(_, _, t)| through.is_none_or(|h| *t > h));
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
    /// A committed entry of Op id `op` with `content`, proposed `step_ms` after the last, under
    /// the `retention`th of [`RETENTIONS`].
    Entry {
        op: u16,
        content: u8,
        step_ms: i64,
        retention: usize,
    },
    /// An entry of Op id `op` proposed when its record expires under the `retention`th of
    /// [`RETENTIONS`], or 1 ms before: the boundary.
    Edge {
        op: u16,
        content: u8,
        before: bool,
        retention: usize,
    },
    /// A committed entry without a Batch: a Membership change or a blank one.
    NoBatch { membership: bool },
    /// Replica `which`'s clock jumps by `by_ms` and its maintenance runs: a sweep, if one is due.
    Clock { which: usize, by_ms: i64 },
    /// Replica `which` closes and opens again; the entries past its Applied position are applied
    /// again, as its Replication group would.
    Reopen { which: usize },
    /// An entry `back` before the last is delivered to both again.
    Redeliver { back: usize },
    /// Both publish a manifest, with their Replication checkpoint.
    Publish,
    /// Both seal their active log and compact every Pack, after a publish.
    Compact,
    /// Replica `which` loses power at its `nth` next operation of kind `op` (a sync, a directory
    /// sync or a rename), on whatever it is doing then, or now if it does nothing, and loses
    /// `derived/` too if `derived`. It reopens and the entries past its Applied position are
    /// applied again.
    PowerCut {
        which: usize,
        op: usize,
        nth: u64,
        derived: bool,
    },
    /// Replica `which` publishes a manifest, or both seal and compact every Pack if `compact`,
    /// `which` last, and it loses power right after, `derived/` too if `derived`; it reopens and
    /// the entries past its Applied position are applied again.
    CutAfter {
        which: usize,
        compact: bool,
        derived: bool,
    },
}

const CUT_AT: [OpKind; 4] = [
    OpKind::SyncData,
    OpKind::SyncAll,
    OpKind::SyncDir,
    OpKind::Rename,
];

/// The retention periods entries carry: mostly an hour, at times half or three times that, so a
/// longer one follows a sweep or a compaction under a shorter one.
const RETENTIONS: [u64; 4] = [
    RETENTION_MS,
    RETENTION_MS,
    RETENTION_MS / 2,
    3 * RETENTION_MS,
];

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        10 => (0..5u16, 0..3u8, -2 * HOUR_MS..2 * HOUR_MS, 0..RETENTIONS.len())
            .prop_map(|(op, content, step_ms, retention)| Step::Entry { op, content, step_ms, retention }),
        2 => (0..5u16, 0..3u8, any::<bool>(), 0..RETENTIONS.len())
            .prop_map(|(op, content, before, retention)| Step::Edge { op, content, before, retention }),
        2 => any::<bool>().prop_map(|membership| Step::NoBatch { membership }),
        2 => (0..2usize, -10 * HOUR_MS..10 * HOUR_MS)
            .prop_map(|(which, by_ms)| Step::Clock { which, by_ms }),
        1 => (0..2usize).prop_map(|which| Step::Reopen { which }),
        1 => (0..4usize).prop_map(|back| Step::Redeliver { back }),
        2 => Just(Step::Publish),
        1 => Just(Step::Compact),
        // A quarter of the steps cut the power: several times a case.
        4 => (0..2usize, 0..CUT_AT.len(), 1..4u64, any::<bool>())
            .prop_map(|(which, op, nth, derived)| Step::PowerCut { which, op, nth, derived }),
        3 => (0..2usize, any::<bool>(), any::<bool>())
            .prop_map(|(which, compact, derived)| Step::CutAfter { which, compact, derived }),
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

/// A Replica on a filesystem that loses what it has not synced at a power cut.
struct Replica {
    h: Harness,
    fault: Arc<FaultFs>,
    shard: Option<Shard>,
}

impl Replica {
    fn new(clock_ms: u64) -> Self {
        let mut h = harness_with(config());
        h.clock = Arc::new(ManualClock::new(clock_ms));
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let shard = Some(open_replicated(&h, fault.clone()).unwrap());
        Self { h, fault, shard }
    }

    fn shard(&self) -> &Shard {
        self.shard.as_ref().unwrap()
    }

    /// Closes the Shard and opens it again: after a power cut, from what was synced, without
    /// `derived/` if `derived` is lost too; and gives it the Membership changes between its
    /// cut and its Applied position from `log`, as its Replication WAL would.
    fn reopen(&mut self, cut: bool, derived: bool, log: &[(Delivered, Outcome)]) {
        self.shard = None;
        let inner = match cut {
            true => self.fault.recover(),
            false => Arc::new(RealFs),
        };
        if derived {
            std::fs::remove_dir_all(self.h.root.join("derived")).unwrap();
        }
        self.fault = Arc::new(FaultFs::new(inner));
        self.shard = Some(open_replicated(&self.h, self.fault.clone()).unwrap());
        let r = self.shard().reopened().unwrap();
        // A test without a log gives the changes itself.
        if !r.membership_known && !log.is_empty() {
            let (from, to) = (r.cut.map_or(0, |c| c.index), r.position.unwrap().index);
            let between = &log[from as usize..to as usize];
            let change = between.iter().rev().find_map(|(d, _)| match d {
                Delivered::NoBatch(entry, Some(m)) => Some(MembershipRecord {
                    entry: *entry,
                    encoded: m.clone(),
                }),
                _ => None,
            });
            let batches: Vec<_> = (between.iter())
                .filter_map(|(d, _)| match d {
                    Delivered::Batch(c) => Some((c.proposed_at_ms, c.op_id_retention_ms)),
                    _ => None,
                })
                .collect();
            self.shard().recovered(change, &batches);
        }
    }

    /// Delivers every entry of `log` past its Applied position, all before awaiting the first
    /// answer, so its writer decides several in one group, and checks each answer; after a
    /// power cut on the way, reopens and delivers again from its new Applied position.
    fn catch_up(&mut self, log: &[(Delivered, Outcome)]) -> Result<(), TestCaseError> {
        loop {
            // Entry indexes run from 1 with the log's positions.
            let from = self.shard().applied().unwrap().entry.map_or(0, |e| e.index) as usize;
            let sent: Vec<_> = log[from..]
                .iter()
                .map(|(d, _)| d.deliver(self.shard()))
                .collect();
            let got: Vec<_> = sent.into_iter().map(block_on).collect();
            if self.fault.crashed() {
                self.reopen(true, false, log);
                continue;
            }
            for (got, (_, want)) in got.into_iter().zip(&log[from..]) {
                prop_assert_eq!(outcome(got)?, want.clone());
            }
            return Ok(());
        }
    }

    /// Its durable Replication checkpoint and its Applied position.
    fn positions(&self) -> (ReplicationCheckpoint, AppliedPosition) {
        let s = self.shard();
        (s.durable_checkpoint().unwrap(), s.applied().unwrap())
    }

    /// Cuts its power, `derived/` lost too if `derived`, and checks where it reopens against
    /// `before`, its positions before the cut: never before the durable Replication checkpoint,
    /// never past what it applied, and at an entry `log` holds a Batch of unless it is the
    /// checkpoint's (RS4). Then catches up on `log`.
    fn cut_power(
        &mut self,
        derived: bool,
        before: (ReplicationCheckpoint, AppliedPosition),
        log: &[(Delivered, Outcome)],
    ) -> Result<(), TestCaseError> {
        let (durable, applied) = before;
        self.reopen(true, derived, log);
        let reopened = self.shard().reopened().unwrap();
        prop_assert!(reopened.cut >= durable.entry && reopened.position <= applied.entry);
        prop_assert!(reopened.cut <= reopened.position);
        if reopened.position != reopened.cut {
            let at = reopened.position.unwrap().index as usize - 1;
            prop_assert!(matches!(log[at].0, Delivered::Batch(_)));
        }
        self.catch_up(log)
    }

    /// Runs `f` on the Shard; after a power cut meanwhile, reopens and catches up on `log`.
    fn run<T>(
        &mut self,
        log: &[(Delivered, Outcome)],
        f: impl FnOnce(&Shard) -> Result<T, String>,
    ) -> Result<(), TestCaseError> {
        let done = f(self.shard());
        if self.fault.crashed() {
            self.reopen(true, false, log);
            return self.catch_up(log);
        }
        done.map(|_| ()).map_err(TestCaseError::fail)
    }
}

/// Seals the active log, if it holds a Batch, and compacts every Pack, so two Replicas whose
/// Packs differ compact the same records alike.
fn seal_and_compact(h: &Harness, s: &Shard) -> Result<(), String> {
    let e = |e: LogError| e.to_string();
    // Aged by this clock however far it stepped back.
    h.clock
        .advance(Duration::from_millis(1_000 * HOUR_MS as u64));
    s.settle_seals().map_err(e)?;
    s.flush_pk_directory().map_err(e)?;
    let mut w = thoth_engine::visibility::VisibilityWorker::new(s, None, h.config.clone())
        .map_err(|e| e.to_string())?;
    while w.step(s).map_err(|e| e.to_string())? != thoth_engine::visibility::VisibilityStep::Idle {}
    let ids: Vec<u64> = s.packs().iter().map(|p| p.pack_id).collect();
    if !ids.is_empty() {
        s.compact_packs(&ids).map_err(e)?;
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn replicas_apply_committed_entries_alike(steps in prop::collection::vec(step(), 1..40)) {
        let start = 1_700_000_000_000u64;
        // Seven hours apart, the retention one hour: either clock would expire Op ids early.
        let mut replicas = [Replica::new(start), Replica::new(start + 7 * HOUR_MS as u64)];
        let mut model = Model::default();
        let mut log: Vec<(Delivered, Outcome)> = Vec::new();
        let mut proposed = start;
        for step in steps {
            let next = match step {
                Step::Entry { op, content, step_ms, retention } => {
                    Some((op, content, proposed.saturating_add_signed(step_ms), RETENTIONS[retention]))
                }
                Step::Edge { op, content, before, retention } => {
                    let r = RETENTIONS[retention];
                    (model.ops.get(&op)).map(|&(_, _, t)| (op, content, t + r - before as u64, r))
                }
                _ => None,
            };
            let index = log.len() as u64 + 1;
            if let Some((op, content, at, retention)) = next {
                proposed = at;
                let c = committed_under(replicas[0].shard(), index, at, op, content, retention);
                log.push((Delivered::Batch(c), model.apply(op, content, at, retention)));
                // Replica 0 is handed each entry as it comes; Replica 1 runs of them, before
                // any other step.
                replicas[0].catch_up(&log)?;
                continue;
            }
            if let Step::NoBatch { membership } = step {
                let m = membership.then(|| format!("members as of {index}").into_bytes());
                if let Some(encoded) = m.clone() {
                    model.membership = Some(MembershipRecord { entry: entry(index), encoded });
                }
                log.push((Delivered::NoBatch(entry(index), m), Outcome::NoBatch));
                replicas[0].catch_up(&log)?;
                continue;
            }
            replicas[1].catch_up(&log)?;
            match step {
                Step::Entry { .. } | Step::Edge { .. } | Step::NoBatch { .. } => {}
                Step::Clock { which, by_ms } => {
                    let clock = &replicas[which].h.clock;
                    clock.set(thoth_engine::clock::Clock::now_ms(&**clock).saturating_add_signed(by_ms));
                    maintained(replicas[which].shard());
                }
                Step::Reopen { which } => {
                    replicas[which].reopen(false, false, &log);
                    replicas[which].catch_up(&log)?;
                }
                Step::Redeliver { back } => {
                    let Some(i) = log.len().checked_sub(1 + back) else { continue };
                    for r in &replicas {
                        let got = block_on(log[i].0.deliver(r.shard()));
                        prop_assert!(
                            matches!(got, Err(AppendError::EntryApplied { .. })),
                            "an applied entry is never applied again: {:?}", got
                        );
                    }
                }
                Step::Publish => {
                    for r in &mut replicas {
                        r.run(&log, |s| s.publish(ManifestDelta::default()).map_err(|e| e.to_string()))?;
                        let s = r.shard();
                        prop_assert_eq!(s.durable_checkpoint(), s.replication_checkpoint());
                    }
                }
                Step::Compact => {
                    for r in &mut replicas {
                        let h = &r.h;
                        let shard = r.shard.as_ref().unwrap();
                        let done = seal_and_compact(h, shard);
                        if r.fault.crashed() {
                            r.reopen(true, false, &log);
                            r.catch_up(&log)?;
                        } else {
                            done.map_err(TestCaseError::fail)?;
                        }
                    }
                }
                Step::PowerCut { which, op, nth, derived } => {
                    let r = &mut replicas[which];
                    let before = r.positions();
                    let op = CUT_AT[op];
                    r.fault.crash_at(op, r.fault.op_count(op) + nth);
                    // Whatever it does next: a publish, or nothing.
                    let _ = r.shard().publish(ManifestDelta::default());
                    r.cut_power(derived, before, &log)?;
                }
                Step::CutAfter { which, compact, derived } => {
                    // Both compact, so their logs keep the same records; `which` last.
                    let order = match compact {
                        true => vec![1 - which, which],
                        false => vec![],
                    };
                    for r in order.into_iter().map(|i| &replicas[i]) {
                        seal_and_compact(&r.h, r.shard()).map_err(TestCaseError::fail)?;
                    }
                    let r = &mut replicas[which];
                    if !compact {
                        let done = r.shard().publish(ManifestDelta::default());
                        done.map_err(|e| TestCaseError::fail(e.to_string()))?;
                    }
                    let before = r.positions();
                    let published = !compact || before.0 == r.shard().replication_checkpoint().unwrap();
                    let applied = before.1.entry;
                    r.cut_power(derived, before, &log)?;
                    // Published just before the cut: the reopen starts at its entry.
                    if published {
                        prop_assert_eq!(r.shard().reopened().unwrap().cut, applied);
                    }
                }
            }
        }
        replicas[1].catch_up(&log)?;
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
            entry: log.last().map(|(d, _)| d.entry()),
            seq: model.next_seq.saturating_sub(1),
            logical_time_ms: model.logical_ms,
        };
        for r in [a, b] {
            prop_assert_eq!(r.shard().applied(), Some(want));
            let checkpoint = r.shard().replication_checkpoint().unwrap();
            prop_assert_eq!(checkpoint.membership, model.membership.clone());
        }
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

/// A power cut between a Pack sealed and its publish: the reopened Shard adopts the Pack, its
/// manifest recording no length and CRC32C of its files, as nothing reads them back for that; the
/// next Pack's are recorded (RS6).
#[test]
fn a_pack_adopted_as_the_shard_opens_is_named_without_its_sums_and_the_next_with_them() {
    let mut r = Replica::new(1_000);
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, fault.clone()).unwrap());
    apply(r.shard(), &committed(r.shard(), 1, 10_000, 1, 0)).unwrap();
    fault.arm_crash_point("seal.segments_synced");
    r.h.clock.advance(r.h.config.log.seal_age);
    eventually("the seal cut", || fault.crashed());
    r.shard = None;
    r.shard = Some(open_replicated(&r.h, fault.recover()).unwrap());
    let sums = |r: &Replica| r.shard().pin().manifest().sums.clone();
    assert_eq!(r.shard().packs().len(), 1, "the Pack adopted");
    assert_eq!(sums(&r), [None, None]);
    apply(r.shard(), &committed(r.shard(), 2, 11_000, 2, 1)).unwrap();
    common::derived::seal_now(&r.h, r.shard());
    let sums = sums(&r);
    assert_eq!(sums[..2], [None, None]);
    assert!(
        sums.len() == 4 && sums[2..].iter().all(Option::is_some),
        "{sums:?}"
    );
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

/// thoth-ng-5eyq.26.19: the writer panics as it applies a group of committed entries, here at the
/// group's Canonical sync, as an Engine bug would. It answers every entry of the group
/// `LogError::WriterPanicked`, never drops one, so its Replica halts the Shard rather than take
/// the entry for a failed disk and stop its Node (RS2); and it holds nothing another Shard of its
/// Engine takes: a Shard beside it writes on. Fails without the writer's guard on the group's
/// replies: each entry is answered `WriterStopped`, as on a failed disk.
#[test]
fn a_writer_panicking_on_committed_entries_answers_each_panicked_and_its_engine_writes_on() {
    let h = harness();
    let engine = Engine::open(
        &h.root.join("derived").join("directories"),
        h.config.clone(),
    );
    let engine = engine.unwrap();
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let shard = engine.open_replicated_shard(gate_fs, &h.root, IDENTITY, h.clock.clone());
    let shard = Arc::new(shard.unwrap());
    let other = thoth_engine::log::ShardIdentity {
        shard_id: IDENTITY.shard_id + 1,
        ..IDENTITY
    };
    let beside = h.root.with_file_name("beside");
    let beside = engine.open_shard(Arc::new(RealFs), &beside, other, h.clock.clone());
    let beside = beside.unwrap();
    append(&beside, "before", vec![put("pk", b"before")]).unwrap();
    // The first entry holds the writer at its sync; three more queue behind it, and the writer
    // takes them as one group, which panics at its own sync.
    gate.close();
    let held = shard.apply_committed(committed(&shard, 1, 10_000, 1, 0));
    gate.wait_for_blocked(1);
    let group: Vec<_> = (2..5)
        .map(|i| shard.apply_committed(committed(&shard, i, 10_000, i as u16, 0)))
        .collect();
    gate.allow(1);
    block_on(held).unwrap();
    gate.wait_for_blocked(1);
    gate.open_panicking();
    for (i, answer) in group.into_iter().enumerate() {
        let answer = block_on(answer);
        let panicked = matches!(&answer, Err(AppendError::Failed(e)) if matches!(**e, LogError::WriterPanicked));
        assert!(panicked, "entry {}: {answer:?}", i + 2);
    }
    for i in 0..3 {
        append(&beside, &format!("after-{i}"), vec![put("pk", b"after")]).unwrap();
    }
    assert!(beside.get(b"pk").unwrap().is_some());
    let closing = std::thread::spawn(move || drop(shard));
    join_within(closing, "closing the panicked Shard");
}

/// thoth-ng-5eyq.26.19: the writer panics as it answers a group of committed entries, past their
/// Canonical sync, as a bug there would (`Shard::panic_answering_committed`, a test-only hook).
/// The entry it answered before the panic keeps its answer, and each after it is answered
/// `LogError::WriterPanicked`: none dropped, none answered twice. Fails with the replies taken
/// out of the writer's guard before it answers them: those after the panic are answered
/// `WriterStopped`, as on a failed disk.
#[test]
fn a_writer_panicking_as_it_answers_committed_entries_answers_the_rest_panicked() {
    let h = harness();
    let (gate_fs, gate) = GateFs::new(Arc::new(RealFs));
    let shard = Arc::new(open_replicated(&h, gate_fs).unwrap());
    // As in the test above, three entries queue behind a first held at its sync: one group.
    gate.close();
    let held = shard.apply_committed(committed(&shard, 1, 10_000, 1, 0));
    gate.wait_for_blocked(1);
    let group: Vec<_> = (2..5)
        .map(|i| shard.apply_committed(committed(&shard, i, 10_000, i as u16, 0)))
        .collect();
    shard.panic_answering_committed(1);
    gate.allow(1);
    block_on(held).unwrap();
    gate.wait_for_blocked(1);
    gate.open(false);
    let answers: Vec<_> = group.into_iter().map(block_on).collect();
    assert!(answers[0].is_ok(), "{:?}", answers[0]);
    for (i, answer) in answers.iter().enumerate().skip(1) {
        let panicked = matches!(answer, Err(AppendError::Failed(e)) if matches!(**e, LogError::WriterPanicked));
        assert!(panicked, "entry {}: {answer:?}", i + 2);
    }
    let closing = std::thread::spawn(move || drop(shard));
    join_within(closing, "closing the panicked Shard");
}

fn dead(shard: &Shard, index: u64, at: u64, op: &str, retention_ms: u64) -> CommittedBatch {
    CommittedBatch {
        entry: entry(index),
        proposed_at_ms: at,
        op_id_retention_ms: retention_ms,
        batch: shard
            .prepare_replicated(
                op.as_bytes().to_vec(),
                vec![delete("never-written")],
                at,
                retention_ms,
            )
            .unwrap()
            .0,
    }
}

fn commits(shard: &Shard) -> Vec<Option<EntryId>> {
    (records(shard).into_iter())
        .filter_map(|r| match r.body {
            RecordBody::BatchCommit(c) => Some(c.entry),
            _ => None,
        })
        .collect()
}

fn publish(shard: &Shard) {
    shard.publish(ManifestDelta::default()).unwrap();
}

/// Cuts the power: the Shard closes, then loses what it had not synced, and `derived/` too if
/// `derived`; it reopens on the filesystem as the power cut left it.
fn power_cut(r: &mut Replica, derived: bool) {
    r.reopen(true, derived, &[]);
}

/// Returns once the writer has run its maintenance, a sweep included if one is due, since the
/// call: it runs it after serving each request, so it answers the second settle only after the
/// maintenance that follows the first.
fn maintained(s: &Shard) {
    s.settle_seals().unwrap();
    s.settle_seals().unwrap();
}

/// Seals the active log by age and compacts every Pack.
fn compact_all(r: &Replica) {
    let s = r.shard();
    r.h.clock.advance(r.h.config.log.seal_age);
    s.settle_seals().unwrap();
    flush_for_compaction(s, &r.h.config);
    let ids: Vec<u64> = s.packs().iter().map(|p| p.pack_id).collect();
    s.compact_packs(&ids).unwrap();
}

/// Compaction drops a Batch whose mutations it drops all of only once the durable Replication
/// checkpoint covers it and its commit time is past retention at the Replication checkpoint's
/// logical time, never by this Node's clock nor by the live Replication checkpoint (RS4). Reopened
/// past its durable Replication checkpoint, before its group gave the Membership since, a Shard
/// publishes no newer one: compacted then at the live time, a Batch after the cut would go, and the
/// next power cut, with `derived/` lost, would leave a log that establishes no Applied position.
#[test]
fn compaction_drops_a_batch_only_once_the_durable_checkpoint_covers_it_expired() {
    let mut r = Replica::new(1_000);
    let s = r.shard();
    let t0 = 2_000;
    apply(s, &dead(s, 1, t0, "op-1", RETENTION_MS)).unwrap();
    publish(s);
    apply(s, &dead(s, 2, t0 + 1, "op-2", RETENTION_MS)).unwrap();
    // The logical time passes both Op ids' retention.
    apply(s, &committed(s, 3, t0 + RETENTION_MS + 5, 3, 0)).unwrap();
    power_cut(&mut r, true);
    let reopened = r.shard().reopened().unwrap();
    assert_eq!(
        (reopened.cut, reopened.position),
        (Some(entry(1)), Some(entry(3)))
    );
    // This Node's clock ten hours on.
    r.h.clock
        .advance(Duration::from_millis(10 * HOUR_MS as u64));
    compact_all(&r);
    assert_eq!(
        r.shard().durable_checkpoint().unwrap().entry,
        Some(entry(1))
    );
    let all = [Some(entry(1)), Some(entry(2)), Some(entry(3))];
    assert_eq!(commits(r.shard()), all);
    power_cut(&mut r, true);
    assert_eq!(r.shard().applied().unwrap().entry, Some(entry(3)));

    // Covered by the durable Replication checkpoint and expired at its time, both go: the group
    // gives the entries past the cut, whose times expire them.
    let past_cut = [
        (t0 + 1, RETENTION_MS),
        (t0 + RETENTION_MS + 5, RETENTION_MS),
    ];
    r.shard().recovered(None, &past_cut);
    publish(r.shard());
    compact_all(&r);
    assert_eq!(commits(r.shard()), [Some(entry(3))]);
    power_cut(&mut r, true);
    assert_eq!(r.shard().applied().unwrap().entry, Some(entry(3)));
}

/// Entries after the durable Replication checkpoint move the logical time past an Op id's
/// retention, and a sweep runs at the Replication checkpoint's time; then the power is cut, the
/// Shard reopens from the Replication checkpoint and the entries after it are applied again, at
/// their own times: each finds the Op id it found the first time (RS4, spec/recovery).
#[test]
fn a_sweep_with_the_checkpoint_lagging_removes_no_op_id_a_duplicate_after_it_needs() {
    let telemetry = Telemetry::new();
    let mut r = telemetry.in_scope(|| Replica::new(1_000));
    let s = r.shard();
    let t0 = 10_000;
    let before = [
        committed(s, 1, t0, 0, 0),
        committed(s, 2, t0 + RETENTION_MS, 1, 0),
        committed(s, 3, t0 + RETENTION_MS + 10_000, 2, 0),
    ];
    let after = [
        // op-1 again, the last moment it is recorded.
        committed(s, 4, t0 + 2 * RETENTION_MS - 1, 1, 0),
        // op-2 again, recorded still: the logical time passes op-1's retention.
        committed(s, 5, t0 + 2 * RETENTION_MS + 5_000, 2, 0),
    ];
    let deduped = |s: &Shard, c: &[CommittedBatch]| -> Vec<bool> {
        c.iter().map(|c| apply(s, c).unwrap().deduped).collect()
    };
    assert_eq!(deduped(s, &before), [false, false, false]);
    // Durable at op-2: op-0 is expired at its time, op-1 is not.
    publish(s);
    assert_eq!(deduped(s, &after), [true, true]);
    r.h.clock.advance(Duration::from_secs(1));
    maintained(s);
    // op-0 alone: op-1 is expired at the live time, not at the durable Replication checkpoint's.
    let swept = telemetry.snapshot().counter(metric_names::OPS_SWEPT, &[]);
    assert_eq!(
        swept,
        Some(1),
        "the sweep ran, at the durable Replication checkpoint's time"
    );
    power_cut(&mut r, false);
    assert_eq!(r.shard().applied().unwrap().entry, Some(entry(3)));
    assert_eq!(deduped(r.shard(), &after), [true, true]);
}

/// The Operation directory lost alone: its rebuild skips a Pack only if its Batches are expired
/// at the durable Replication checkpoint's logical time, never by this Node's clock (RS4).
#[test]
fn a_rebuild_skips_a_pack_only_if_expired_at_the_durable_checkpoints_time() {
    let mut r = Replica::new(1_000);
    let s = r.shard();
    let t0 = 10_000;
    apply(s, &committed(s, 1, t0, 1, 0)).unwrap();
    s.settle_seals().unwrap();
    r.h.clock.advance(r.h.config.log.seal_age);
    eventually("an age seal", || !s.packs().is_empty());
    apply(s, &committed(s, 2, t0 + 10, 2, 0)).unwrap();
    publish(s);
    r.shard = None;
    lose_only_the_operation_entries(&r.h);
    // This Node's clock ten hours on: by it, the first Pack has expired.
    r.h.clock
        .advance(Duration::from_millis(10 * HOUR_MS as u64));
    r.reopen(false, false, &[]);
    let s = r.shard();
    let dup = committed(s, 3, t0 + RETENTION_MS - 1, 1, 0);
    assert!(apply(s, &dup).unwrap().deduped);
}

/// Empties the Operation directory's keyspace, applied Seq included, and keeps the PK directory,
/// whose rebuild would read every Pack.
fn lose_only_the_operation_entries(h: &Harness) {
    let db = fjall::Database::builder(h.root.join("derived").join("directories"))
        .open()
        .unwrap();
    let ops = db
        .keyspace(
            &IDENTITY.keyspace_name("ops"),
            fjall::KeyspaceCreateOptions::default,
        )
        .unwrap();
    let keys: Vec<_> = ops.iter().map(|kv| kv.into_inner().unwrap().0).collect();
    for k in keys {
        ops.remove(k).unwrap();
    }
    db.persist(fjall::PersistMode::SyncAll).unwrap();
}

/// Each Replica's outcome of `c`.
fn outcomes(replicas: &[Replica], c: &CommittedBatch) -> Vec<Outcome> {
    let each = replicas
        .iter()
        .map(|r| outcome(apply(r.shard(), c).map(Some)));
    each.collect::<Result<_, _>>().unwrap()
}

/// The review of thoth-ng-5eyq.5's case. Entries under an hour expire op-1; one Replica sweeps
/// it, compacts its Batch away and rebuilds its directories without it, the other keeps it all.
/// Then an entry carrying three hours sends op-1 again, an hour and a half old: expired for an
/// earlier entry, it is expired for this one too, and both Replicas write it anew (RS1). The
/// other way, op-9, which no entry expired, is kept by the sweep and found by a longer retention
/// alike.
#[test]
fn a_longer_retention_after_a_sweep_or_compaction_under_a_shorter_one_finds_every_replica_alike() {
    let mut replicas = [
        Replica::new(1_000),
        Replica::new(1_000 + 7 * HOUR_MS as u64),
    ];
    let t0 = 1_700_000_000_000u64;
    let (hour, minute) = (RETENTION_MS, RETENTION_MS / 60);
    let s = replicas[0].shard();
    let first = [
        dead(s, 1, t0, "op-1", hour),
        // Seventy-two minutes on, under an hour: op-1 expires.
        committed_under(s, 2, t0 + 72 * minute, 2, 0, hour),
    ];
    for c in &first {
        let got = outcomes(&replicas, c);
        assert!(matches!(got[0], Outcome::New(_)) && got[0] == got[1]);
    }
    // Replica 0 removes op-1 wherever it is: the sweep, compaction, the rebuild after a power cut.
    let r = &mut replicas[0];
    publish(r.shard());
    r.h.clock.advance(Duration::from_secs(1));
    maintained(r.shard());
    compact_all(r);
    assert!(
        !commits(r.shard()).contains(&Some(entry(1))),
        "compacted away"
    );
    power_cut(r, true);
    let s = replicas[0].shard();
    let again = dead(s, 3, t0 + 90 * minute, "op-1", 3 * hour);
    let got = outcomes(&replicas, &again);
    assert!(matches!(got[0], Outcome::New(_)), "{got:?}");
    assert_eq!(
        got[0], got[1],
        "op-1 decided alike, removed on Replica 0 alone"
    );

    // op-9 under an hour; the sweep, at a durable time it has not reached, keeps it; three hours
    // carried ninety minutes on find it alike.
    let op_9 = committed_under(s, 4, t0 + 100 * minute, 9, 0, hour);
    let new = outcomes(&replicas, &op_9);
    let r = &mut replicas[0];
    publish(r.shard());
    r.h.clock.advance(Duration::from_secs(1));
    maintained(r.shard());
    let s = replicas[0].shard();
    let again = committed_under(s, 5, t0 + 190 * minute, 9, 0, 3 * hour);
    let got = outcomes(&replicas, &again);
    let Outcome::New(ack) = new[0] else {
        panic!("{new:?}")
    };
    assert_eq!(got, [Outcome::Duplicate(ack), Outcome::Duplicate(ack)]);
}

/// A power cut past the durable Replication checkpoint: the reopen learns the time and
/// retention of the entries between from its group (`Shard::recovered`), which no BatchCommit
/// records, so an Op id one of them expired stays expired for a later entry that carries a
/// longer retention, as on a Replica that never stopped (RS1, RS4).
#[test]
fn a_reopen_past_its_checkpoint_expires_what_the_entries_between_expired() {
    let mut replicas = [
        Replica::new(1_000),
        Replica::new(1_000 + 7 * HOUR_MS as u64),
    ];
    let t0 = 1_700_000_000_000u64;
    let (hour, minute) = (RETENTION_MS, RETENTION_MS / 60);
    let s = replicas[0].shard();
    let mut log = Vec::new();
    for (i, (at, op)) in [(t0, 1), (t0 + 72 * minute, 2)].into_iter().enumerate() {
        let c = committed_under(s, i as u64 + 1, at, op, 0, hour);
        let got = outcomes(&replicas, &c);
        log.push((Delivered::Batch(c), got[0].clone()));
        if i == 0 {
            publish(replicas[0].shard());
        }
    }
    replicas[0].reopen(true, false, &log);
    let r = replicas[0].shard().reopened().unwrap();
    assert_eq!((r.cut, r.position), (Some(entry(1)), Some(entry(2))));
    let s = replicas[0].shard();
    let again = committed_under(s, 3, t0 + 80 * minute, 1, 0, 3 * hour);
    let got = outcomes(&replicas, &again);
    assert!(matches!(got[0], Outcome::New(_)), "{got:?}");
    assert_eq!(got[0], got[1]);
    assert_eq!(records(replicas[0].shard()), records(replicas[1].shard()));
}

/// An idle Shard: no entry, so no logical time passes, whatever the Nodes' clocks do. Ten days on
/// by both Replicas' clocks, one swept, the other swept, compacted and with its Operation
/// directory rebuilt, both still answer op-1 sent again inside its retention with its Batch; once
/// the next entry brings a time past it, both write it anew, alike (RS1, RS4).
#[test]
fn an_idle_shard_keeps_its_op_ids_until_the_next_entry_then_every_replica_expires_them_alike() {
    let mut replicas = [
        Replica::new(1_000),
        Replica::new(1_000 + 7 * HOUR_MS as u64),
    ];
    let t0 = 10_000;
    // A Batch compaction drops whole once its Op id expires.
    let first = dead(replicas[0].shard(), 1, t0, "op-1", RETENTION_MS);
    let new = outcomes(&replicas, &first);
    for (i, r) in replicas.iter_mut().enumerate() {
        publish(r.shard());
        r.h.clock
            .advance(Duration::from_millis(10 * 24 * HOUR_MS as u64));
        maintained(r.shard());
        if i == 1 {
            compact_all(r);
            assert_eq!(commits(r.shard()), [Some(entry(1))], "kept by compaction");
            r.shard = None;
            lose_only_the_operation_entries(&r.h);
            r.reopen(false, false, &[]);
        }
    }
    let s = replicas[0].shard();
    let Outcome::New(ack) = new[0] else {
        panic!("{new:?}")
    };
    let retry = dead(s, 2, t0 + RETENTION_MS - 1, "op-1", RETENTION_MS);
    assert_eq!(
        outcomes(&replicas, &retry),
        [Outcome::Duplicate(ack), Outcome::Duplicate(ack)]
    );
    // The next entry brings a time past op-1's retention.
    let moved = outcomes(&replicas, &committed(s, 3, t0 + RETENTION_MS + 1, 2, 0));
    assert_eq!(moved[0], moved[1]);
    let again = outcomes(
        &replicas,
        &dead(s, 4, t0 + RETENTION_MS + 2, "op-1", RETENTION_MS),
    );
    assert!(matches!(again[0], Outcome::New(_)), "{again:?}");
    assert_eq!(again[0], again[1]);
}

/// `delete_job_submitted` on a Shard with a Replication group reads the job's Op id as an entry
/// would: unless expired at its Applied position, never by this Node's clock.
#[test]
fn a_delete_job_is_submitted_by_replicated_time_not_this_nodes_clock() {
    use thoth_engine::visibility::delete_job_submitted;
    let r = Replica::new(1_000);
    let s = r.shard();
    let t0 = 2_000;
    let mut job = committed(s, 1, t0, 1, 0);
    job.batch.op_id = [thoth_engine::log::RESERVED_OP_ID_PREFIX, b"delete-job-7"].concat();
    apply(s, &job).unwrap();
    r.h.clock
        .advance(Duration::from_millis(10 * 24 * HOUR_MS as u64));
    assert!(delete_job_submitted(s, 7).unwrap());
    apply(s, &committed(s, 2, t0 + RETENTION_MS, 2, 0)).unwrap();
    assert!(!delete_job_submitted(s, 7).unwrap());
}

/// A retry of a Batch committed before a vector registration is proposed after it, its Op id
/// looked up past the vector check, and its apply answers it its Ack (SC7); a new Op id with the
/// same vector is refused before it is proposed, and so is the retry where it would be applied
/// past its retention.
#[test]
fn a_retry_of_a_batch_committed_before_a_vector_registration_is_answered_its_ack() {
    use thoth_engine::search::IndexDefinition;
    use thoth_format::{InlineVector, Metric};
    const DENSE: u16 = 100;
    let r = Replica::new(1_000);
    let s = r.shard();
    let vectored = |pk: &str| {
        let mut m = put(pk, b"v");
        if let RecordBody::Put(p) = &mut m {
            p.vectors = vec![InlineVector::f32(DENSE, vec![1.0; 3])];
        }
        vec![m]
    };
    let batch = |op: &str, pk, at| {
        let prepared = s.prepare_replicated(op.into(), vectored(pk), at, RETENTION_MS);
        let (batch, refused, _) = prepared.unwrap();
        refused.map_or(Ok(batch), Err)
    };
    let first = CommittedBatch {
        entry: entry(1),
        proposed_at_ms: 10_000,
        op_id_retention_ms: RETENTION_MS,
        batch: batch("op-retry", "k", 10_000).unwrap(),
    };
    let ack = apply(s, &first).unwrap().ack;
    s.add_index(IndexDefinition::vector(DENSE, 4, Metric::L2))
        .unwrap();
    let retry = CommittedBatch {
        entry: entry(2),
        proposed_at_ms: 20_000,
        batch: batch("op-retry", "k", 20_000).unwrap(),
        ..first
    };
    let got = apply(s, &retry).unwrap();
    assert_eq!(got, Appended { ack, deduped: true });
    for (op, pk, at) in [
        ("op-new", "j", 20_000),
        ("op-retry", "k", 10_000 + RETENTION_MS),
    ] {
        let refused = batch(op, pk, at);
        assert!(
            matches!(refused, Err(AppendError::InvalidVector { .. })),
            "{op}: {refused:?}"
        );
    }
}

/// Every Batch of a range compacted away, the last one too, its Op ids expired at the durable
/// Replication checkpoint's time: after a power cut, the reopen still establishes the Applied
/// position, from the Replication checkpoint, and the next entry takes the next Seq.
#[test]
fn every_batch_of_a_range_compacted_away_then_a_power_cut_the_reopen_still_establishes_the_applied_position(
) {
    let mut r = Replica::new(1_000);
    let s = r.shard();
    for i in 1..=3 {
        // Expired at once.
        apply(s, &dead(s, i, 2_000 + i, &format!("op-{i}"), 0)).unwrap();
    }
    let end = s.committed_seq();
    publish(s);
    compact_all(&r);
    assert_eq!(commits(r.shard()), [], "every Batch compacted away");
    power_cut(&mut r, false);
    let s = r.shard();
    let applied = s.applied().unwrap();
    assert_eq!((applied.entry, applied.seq), (Some(entry(3)), end));
    let next = apply(s, &committed(s, 4, 3_000, 1, 0)).unwrap();
    assert_eq!(next.ack.first_seq, end + 1);
}

/// A Membership change, a blank entry and a duplicate after the last Batch: the live Replication
/// checkpoint moves past each, its Membership the change's. Published, then the power cut: the
/// reopen reports that entry and that Membership. Not published: the reopen reports the last
/// Batch, and the Membership once its Replication group gives the changes since the cut.
#[test]
fn entries_without_a_batch_move_the_checkpoint_and_a_power_cut_reopens_past_them_once_published() {
    let mut r = Replica::new(1_000);
    let s = r.shard();
    let first = committed(s, 1, 10_000, 1, 0);
    apply(s, &first).unwrap();
    let change = MembershipRecord {
        entry: entry(2),
        encoded: b"members 1, 2, 3".to_vec(),
    };
    block_on(s.apply_without_batch(entry(2), Some(change.encoded.clone()))).unwrap();
    block_on(s.apply_without_batch(entry(3), None)).unwrap();
    let dup = CommittedBatch {
        entry: entry(4),
        proposed_at_ms: 20_000,
        ..first.clone()
    };
    assert!(apply(s, &dup).unwrap().deduped);
    let live = s.replication_checkpoint().unwrap();
    assert_eq!(live.entry, Some(entry(4)));
    assert_eq!(live.logical_time_ms, 20_000);
    assert_eq!(live.membership.as_ref(), Some(&change));

    // Not published: the cut is where the Shard started.
    power_cut(&mut r, false);
    let reopened = r.shard().reopened().unwrap();
    assert_eq!((reopened.cut, reopened.position), (None, Some(entry(1))));
    assert!(!reopened.membership_known);
    assert_eq!(r.shard().durable_checkpoint().unwrap().entry, None);
    // No manifest carries the Replication checkpoint until the Membership is known.
    publish(r.shard());
    assert_eq!(r.shard().durable_checkpoint().unwrap().entry, None);
    // No change between the cut and the last Batch: the group delivers the rest again.
    r.shard().recovered(None, &[]);
    let s = r.shard();
    assert_eq!(s.replication_checkpoint().unwrap().membership, None);
    block_on(s.apply_without_batch(entry(2), Some(change.encoded.clone()))).unwrap();
    block_on(s.apply_without_batch(entry(3), None)).unwrap();
    assert!(apply(s, &dup).unwrap().deduped);
    publish(s);
    assert_eq!(s.durable_checkpoint(), Some(live.clone()));

    power_cut(&mut r, false);
    let s = r.shard();
    let reopened = s.reopened().unwrap();
    assert_eq!(
        (reopened.cut, reopened.position),
        (Some(entry(4)), Some(entry(4)))
    );
    assert!(reopened.membership_known);
    assert_eq!(s.replication_checkpoint(), Some(live));
    assert!(matches!(
        block_on(s.apply_without_batch(entry(3), None)),
        Err(AppendError::EntryApplied { .. })
    ));
}

/// Writes `bytes` as the Replication checkpoint of the closed Shard's committed manifest.
fn set_checkpoint(h: &Harness, bytes: Vec<u8>) {
    let store = ManifestStore::open(Arc::new(RealFs), &h.root, IDENTITY).unwrap();
    store
        .publish(ManifestDelta {
            replication: Some(bytes),
            ..Default::default()
        })
        .unwrap();
}

fn refusal(h: &Harness) -> String {
    match open_replicated(h, Arc::new(RealFs)) {
        Err(e @ LogError::NoAppliedPosition { .. }) => e.to_string(),
        Err(e) => panic!("refused for another reason: {e}"),
        Ok(_) => panic!("opened"),
    }
}

/// A copy whose Replication checkpoint and Canonical log disagree does not serve, and says why; it
/// never guesses a position (RS4): a Replication checkpoint past the log's end, a Batch after the
/// cut that is gone, a damaged Replication checkpoint, or one applying entries by rules this build
/// does not know.
#[test]
fn a_checkpoint_the_canonical_log_disagrees_with_or_damaged_is_refused_by_name() {
    // Past the end: the log lost its last Batch, which the Replication checkpoint covers.
    let mut r = Replica::new(1_000);
    let s = r.shard();
    apply(s, &committed(s, 1, 10_000, 1, 0)).unwrap();
    let ahead = ReplicationCheckpoint {
        seq: s.committed_seq() + 5,
        ..s.replication_checkpoint().unwrap()
    };
    r.shard = None;
    set_checkpoint(&r.h, ahead.encode());
    let why = refusal(&r.h);
    assert!(why.contains("past the Canonical log's end"), "{why}");

    // A Batch after the cut gone: compacted away under a newer Replication checkpoint than the one
    // the manifest holds now.
    let mut r = Replica::new(1_000);
    let s = r.shard();
    apply(s, &dead(s, 1, 2_000, "op-1", 0)).unwrap();
    let cut = s.replication_checkpoint().unwrap();
    apply(s, &dead(s, 2, 2_001, "op-2", 0)).unwrap();
    apply(s, &dead(s, 3, 2_002, "op-3", 0)).unwrap();
    publish(s);
    compact_all(&r);
    assert_eq!(commits(r.shard()), []);
    r.shard = None;
    set_checkpoint(&r.h, cut.encode());
    let why = refusal(&r.h);
    assert!(why.contains("lost its BatchStart or BatchCommit"), "{why}");

    // Damaged, or under other rules.
    let mut r = Replica::new(1_000);
    let s = r.shard();
    apply(s, &committed(s, 1, 10_000, 1, 0)).unwrap();
    let checkpoint = s.replication_checkpoint().unwrap();
    r.shard = None;
    let mut damaged = checkpoint.encode();
    damaged[5] ^= 1;
    set_checkpoint(&r.h, damaged);
    let why = refusal(&r.h);
    assert!(why.contains("does not decode"), "{why}");
    let other_rules = ReplicationCheckpoint {
        policy_version: thoth_engine::manifest::REPLICATION_POLICY_VERSION + 1,
        ..checkpoint.clone()
    };
    set_checkpoint(&r.h, other_rules.encode());
    let why = refusal(&r.h);
    assert!(why.contains("policy version 3"), "{why}");
    // Version 1, from a build before this one: its CRC sound, named for its version.
    let mut v1 = checkpoint.encode();
    v1.truncate(v1.len() - 4);
    v1[..2].copy_from_slice(&1u16.to_le_bytes());
    let crc = crc32c::crc32c(&v1);
    v1.extend_from_slice(&crc.to_le_bytes());
    set_checkpoint(&r.h, v1);
    let why = refusal(&r.h);
    assert!(
        why.contains("is version 1, from a build before this one, which this build does not read"),
        "{why}"
    );
}

/// A Shard with a Replication group whose manifest a build before Replication checkpoints wrote,
/// with Batches and no Replication checkpoint, opens under this build's rules, and so does each
/// reopen after it publishes its first Replication checkpoint: never one of policy version 0.
#[test]
fn a_shard_whose_manifest_an_earlier_build_wrote_reopens_after_it_publishes() {
    let mut r = Replica::new(1_000);
    let s = r.shard();
    apply(s, &committed(s, 1, 10_000, 1, 0)).unwrap();
    publish(s);
    r.shard = None;
    // The committed manifest as the earlier build wrote it: no Replication checkpoint.
    let current = std::fs::read_to_string(r.h.root.join("CURRENT")).unwrap();
    let path = r.h.root.join(current.trim());
    let mut m = Manifest::decode(&std::fs::read(&path).unwrap()).unwrap();
    assert!(m.replicated && m.replication.take().is_some());
    std::fs::write(&path, m.encode()).unwrap();

    r.reopen(false, false, &[]);
    let s = r.shard();
    assert_eq!(s.applied().unwrap().entry, Some(entry(1)));
    s.recovered(None, &[]);
    apply(s, &committed(s, 2, 20_000, 2, 0)).unwrap();
    compact_all(&r);
    let policy = r.shard().durable_checkpoint().unwrap().policy_version;
    assert_eq!(policy, thoth_engine::manifest::REPLICATION_POLICY_VERSION);
    r.reopen(false, false, &[]);
    assert_eq!(r.shard().applied().unwrap().entry, Some(entry(2)));
}

/// The Replication checkpoint adds no sync to a write: a Shard with a Replication group syncs
/// as often per entry applied as one without a group per Batch appended, and a manifest that
/// carries the Replication checkpoint as often as one that does not.
#[test]
fn the_checkpoint_adds_no_sync_to_a_write_or_a_manifest_publish() {
    let syncs = |f: &FaultFs| {
        [OpKind::SyncData, OpKind::SyncAll, OpKind::SyncDir]
            .iter()
            .map(|&k| f.op_count(k))
            .sum::<u64>()
    };
    let r = Replica::new(1_000);
    let plain = harness_with(config());
    let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
    let without = plain.open(fault.clone());
    let s = r.shard();
    let (n, with_0, without_0) = (50, syncs(&r.fault), syncs(&fault));
    for i in 1..=n {
        apply(s, &committed(s, i, 10_000, i as u16, 0)).unwrap();
        append(&without, &format!("op-{i}"), mutations(i as u16, 0)).unwrap();
    }
    let (with, without_group) = (syncs(&r.fault) - with_0, syncs(&fault) - without_0);
    println!(
        "syncs per write: {} with the Replication checkpoint, {} without a group",
        with as f64 / n as f64,
        without_group as f64 / n as f64
    );
    assert_eq!(with, without_group);
    // Batched: 50 entries handed over, and 50 Batches sent, before the first answer is awaited;
    // the writer groups them as they come, so the counts vary, and never pass one per write.
    let (with_0, without_0) = (syncs(&r.fault), syncs(&fault));
    let mut all: Vec<Pending> = (n + 1..=2 * n)
        .map(|i| Delivered::Batch(committed(s, i, 10_000, i as u16, 0)).deliver(s) as Pending)
        .collect();
    all.extend((n + 1..=2 * n).map(|i| {
        let ack = without.append_batch(format!("op-{i}").into_bytes(), mutations(i as u16, 0));
        Box::pin(async move { ack.await.map(|_| None) }) as Pending
    }));
    for got in together(all) {
        got.unwrap();
    }
    let (with, without_group) = (syncs(&r.fault) - with_0, syncs(&fault) - without_0);
    println!(
        "syncs per write, batched: {} with the Replication checkpoint, {} without a group",
        with as f64 / n as f64,
        without_group as f64 / n as f64
    );
    assert!(with <= n && without_group <= n);
    let (with_0, without_0) = (syncs(&r.fault), syncs(&fault));
    publish(s);
    without.publish(ManifestDelta::default()).unwrap();
    assert_eq!(syncs(&r.fault) - with_0, syncs(&fault) - without_0);
    assert_eq!(s.durable_checkpoint().unwrap().entry, Some(entry(2 * n)));
}

type Pending<'a> = Pin<Box<dyn Future<Output = Result<Option<Appended>, AppendError>> + 'a>>;

/// Runs `answers` together: each is polled, and so sends what it asks, before any is awaited.
fn together(answers: Vec<Pending>) -> Vec<Result<Option<Appended>, AppendError>> {
    let mut answers: Vec<_> = answers.into_iter().map(|a| (a, None)).collect();
    block_on(std::future::poll_fn(|cx| {
        let mut pending = false;
        for (answer, got) in answers.iter_mut().filter(|(_, got)| got.is_none()) {
            match answer.as_mut().poll(cx) {
                std::task::Poll::Ready(r) => *got = Some(r),
                std::task::Poll::Pending => pending = true,
            }
        }
        match pending {
            true => std::task::Poll::Pending,
            false => std::task::Poll::Ready(()),
        }
    }));
    answers.into_iter().map(|(_, got)| got.unwrap()).collect()
}

/// Asserts that `of`, the `n`th to ask, still waits for a share.
fn waits(n: &str, of: &mut Pin<Box<impl Future<Output = thoth_engine::log::Share>>>) {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(of.as_mut().poll(&mut cx).is_pending(), "the {n} loads");
}

/// Entries to apply load past an ingest bytes budget that others hold whole, as writes proposed
/// and not appended yet do, one run at a time on an Engine, in the order they asked: each takes the
/// spare as the one before gives it back, or its share once there is one (L10). Fails with applies
/// that wait for a share alone: none ever loads.
#[test]
fn entries_to_apply_load_one_run_at_a_time_past_a_budget_held_whole_in_their_order() {
    let h = harness();
    let shard = open_replicated(&h, Arc::new(RealFs)).unwrap();
    block_on(async {
        let all = shard.ingest_share(u64::MAX).await;
        let first = shard.apply_share(1).await;
        let mut second = Box::pin(shard.apply_share(1));
        let mut third = Box::pin(shard.apply_share(1));
        let mut fourth = Box::pin(shard.apply_share(1));
        waits("second", &mut second);
        waits("third", &mut third);
        waits("fourth", &mut fourth);
        drop(first);
        waits("third", &mut third);
        let second = second.await;
        waits("third", &mut third);
        // A share there is goes first, the spare still taken.
        drop(all);
        drop((third.await, fourth.await));
        drop(second);
    });
}

/// A Batch applied already is found by its Op id and its content alone, as its apply would answer
/// it (`Shard::applied_batch`): not one of other content, nor one whose Op id expired.
#[test]
fn an_applied_batch_is_found_by_its_op_id_and_content_until_it_expires() {
    let h = harness();
    let shard = open_replicated(&h, Arc::new(RealFs)).unwrap();
    let c = committed(&shard, 1, 1_000, 7, 2);
    let found = |content, at| {
        let of = shard.prepare_replicated(b"op-7".to_vec(), mutations(7, content), at, 1);
        let (batch, _, hash) = of.unwrap();
        (shard.applied_batch((&batch.op_id, &hash), at, RETENTION_MS)).unwrap()
    };
    assert_eq!(found(2, 1_000), None, "not applied yet");
    let applied = apply(&shard, &c).unwrap();
    assert_eq!(found(2, 1_001), Some(applied.ack));
    assert_eq!(found(3, 1_001), None, "other content");
    assert_eq!(found(2, 1_000 + RETENTION_MS + 1), None, "expired");
}

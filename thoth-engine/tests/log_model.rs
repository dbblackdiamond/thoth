//! Reference model: after any sequence of appends, retries, Op id conflicts, power cuts (also in
//! the middle of a multi-Batch group or a compaction), reopens, seals, canonical compactions and
//! retention expiry, the Shard's committed Batches past the compacted range equal an in-memory
//! model's, the Packs cover a gapless Seq range, and `get` of every Primary key returns the
//! model's Current revision (upserts and deletes collide on a small key space).
mod common;
use common::*;
use proptest::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::{metric_names, Ack, AppendError, Shard};
use thoth_engine::telemetry::Telemetry;
use thoth_engine::visibility::{VisibilityError, VisibilityStep, VisibilityWorker};
use thoth_format::RecordBody;

#[derive(Debug, Clone)]
enum Crash {
    NextSync,
    /// Tear the `which`-th next append (1..=3: BatchStart, mutations, BatchCommit) after `keep` bytes.
    TearAppend {
        which: u64,
        keep: usize,
    },
    Point(&'static str),
}

#[derive(Debug, Clone)]
enum Op {
    /// Op id from a small space so retries and conflicts are common; `content` picks the mutations.
    Append {
        op: u16,
        content: u8,
    },
    Arm(Crash),
    /// Holds one Batch's sync, queues `k - 1` more behind it as one group, arms a tear of that
    /// group's `tear_at`-th append, then releases: a group partly written when the power fails.
    HeldGroup {
        k: usize,
        tear_at: u64,
        keep: usize,
    },
    Reopen,
    AgeSeal,
    ExpireOpIds,
    /// Flushes the PK directory and runs one canonical compaction if a trigger fires.
    Compact,
}

const POINTS: [&str; 9] = [
    "commit.appended",
    "commit.synced",
    "commit.recorded",
    "seal.pack_synced",
    "seal.dir_renamed",
    "seal.pack_renamed",
    "seal.segments_synced",
    "active.next_synced",
    "active.renamed",
];

fn op() -> impl Strategy<Value = Op> {
    let crash = prop_oneof![
        Just(Crash::NextSync),
        (1..=3u64, 0..40usize).prop_map(|(which, keep)| Crash::TearAppend { which, keep }),
        prop::sample::select(&POINTS[..]).prop_map(Crash::Point),
    ];
    prop_oneof![
        12 => (0..6u16, 0..3u8).prop_map(|(op, content)| Op::Append { op, content }),
        2 => crash.prop_map(Op::Arm),
        1 => (2..=4usize, 1..=10u64, 0..40usize)
            .prop_map(|(k, tear_at, keep)| Op::HeldGroup { k, tear_at, keep }),
        1 => Just(Op::Reopen),
        1 => Just(Op::AgeSeal),
        1 => Just(Op::ExpireOpIds),
        2 => Just(Op::Compact),
    ]
}

const KEYS: u32 = 5;

fn key(k: u32) -> String {
    format!("pk-{}", k % KEYS)
}

fn mutations(op: u16, content: u8) -> Vec<RecordBody> {
    let (o, c) = (op as u32, content as u32);
    (0..=c)
        .map(|i| match i % 2 {
            0 => put(
                &key(o + i),
                format!("op {op} content {content} put {i} ")
                    .repeat(10)
                    .as_bytes(),
            ),
            _ => delete(&key(o * 3 + c + i)),
        })
        .collect()
}

/// The Current revision per Primary key after the model's committed Batches: (payload, put_seq).
fn current(model: &Model) -> HashMap<String, (Vec<u8>, u64)> {
    let mut map = HashMap::new();
    for (op, content, ack) in &model.committed {
        for (i, m) in mutations(*op, *content).into_iter().enumerate() {
            match m {
                RecordBody::Put(p) => {
                    let pk = String::from_utf8(p.pk).unwrap();
                    map.insert(pk, (p.payload, ack.first_seq + 1 + i as u64));
                }
                RecordBody::DeleteById { pk } => {
                    map.remove(&String::from_utf8(pk).unwrap());
                }
                _ => unreachable!(),
            }
        }
    }
    map
}

/// Every key reads as the model says. A read may fail only because the power is off, which
/// the writer can cause in the background (an age seal reaching an armed sync).
fn check_gets(shard: &Shard, model: &Model, fault: &FaultFs) -> Result<(), TestCaseError> {
    let expected = current(model);
    for k in 0..KEYS {
        let pk = key(k);
        let got = match shard.get(pk.as_bytes()) {
            Ok(got) => got.map(|r| (r.payload, r.doc_key.put_seq)),
            Err(_) if fault.crashed() => return Ok(()),
            Err(e) => return Err(TestCaseError::fail(format!("get {pk}: {e}"))),
        };
        prop_assert_eq!(got, expected.get(&pk).cloned(), "get {}", pk);
    }
    Ok(())
}

fn model_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    // Any two adjacent Packs merge, and any Dead revision triggers, so most Compact ops have
    // work. Size seals end just past `seal_size_bytes`, which caps the small-Pack size.
    c.compaction.small_pack_count_trigger = 2;
    c.compaction.dead_fraction_trigger = f64::MIN_POSITIVE;
    c.validate().unwrap();
    c
}

#[derive(Default)]
struct Model {
    /// Committed Batches in log order: (op id, content, ack).
    committed: Vec<(u16, u8, Ack)>,
    /// Op ids inside the retention window -> (content, ack).
    remembered: HashMap<u16, (u8, Ack)>,
    /// Batches whose append failed: each may or may not have committed, in any order.
    in_doubt: Vec<(u16, u8)>,
    /// Op ids for held groups, never reused.
    next_group_op: u16,
    /// Compaction may have rewritten the log up to this Seq: Batches there are checked through
    /// `get` only.
    compacted_through: u64,
}

impl Model {
    fn next_seq(&self) -> u64 {
        self.committed.last().map_or(1, |(_, _, a)| a.last_seq + 1)
    }

    fn commit(&mut self, op: u16, content: u8, ack: Ack) -> Result<(), TestCaseError> {
        prop_assert_eq!(ack.first_seq, self.next_seq(), "Seqs are gapless");
        self.committed.push((op, content, ack));
        self.remembered.insert(op, (content, ack));
        Ok(())
    }
}

struct Sut {
    h: Harness,
    fault: Arc<FaultFs>,
    gate: Arc<Gate>,
    telemetry: Telemetry,
    shard: Option<Arc<Shard>>,
}

fn op_name(op: u16) -> String {
    format!("op-{op}")
}

impl Sut {
    fn shard(&self) -> &Arc<Shard> {
        self.shard.as_ref().unwrap()
    }

    fn open(&mut self) {
        let fault = self.fault.clone();
        self.shard = Some(Arc::new(self.telemetry.in_scope(|| self.h.open(fault))));
    }

    /// Power cut (if not already), recovery, reopen; then resolves the in-doubt Batches against
    /// what recovery found and checks the whole log against the model.
    fn reopen(&mut self, model: &mut Model) -> Result<(), TestCaseError> {
        self.shard = None;
        let recovered: Arc<dyn Fs> = self.fault.recover();
        self.fault = Arc::new(FaultFs::new(recovered));
        self.open();
        let mut next = 1;
        for p in self.shard().packs() {
            prop_assert_eq!(p.first_seq, next, "Packs cover a gapless Seq range");
            next = p.last_seq + 1;
        }
        let from = model.compacted_through + 1;
        let got = committed_from(self.shard(), from);
        let tail: Vec<_> = model
            .committed
            .iter()
            .filter(|(_, _, ack)| ack.first_seq >= from)
            .cloned()
            .collect();
        let known = tail.len();
        prop_assert!(got.len() >= known, "lost an acknowledged batch");
        prop_assert!(
            got.len() <= known + model.in_doubt.len(),
            "invented a batch"
        );
        for (b, (op, content, ack)) in got.iter().zip(&tail) {
            prop_assert_eq!(&b.op_id, &op_name(*op).into_bytes());
            prop_assert_eq!(&b.mutations, &mutations(*op, *content));
            prop_assert_eq!((b.first_seq, b.last_seq), (ack.first_seq, ack.last_seq));
        }
        for b in &got[known..] {
            let i = model.in_doubt.iter().position(|(op, c)| {
                b.op_id == op_name(*op).into_bytes() && b.mutations == mutations(*op, *c)
            });
            prop_assert!(
                i.is_some(),
                "an extra batch {:?} that was never in doubt",
                b.op_id
            );
            let (op, content) = model.in_doubt.swap_remove(i.unwrap());
            model.commit(
                op,
                content,
                Ack {
                    first_seq: b.first_seq,
                    last_seq: b.last_seq,
                },
            )?;
        }
        model.in_doubt.clear();
        check_gets(self.shard(), model, &self.fault)
    }

    fn append_one(&mut self, op: u16, content: u8, model: &mut Model) -> Result<(), TestCaseError> {
        let result = append(self.shard(), &op_name(op), mutations(op, content));
        match (model.remembered.get(&op).copied(), result) {
            (Some((c, ack)), Ok(got)) if c == content => prop_assert_eq!(got, ack),
            (Some((c, _)), Err(AppendError::OpIdConflict)) if c != content => {}
            (None, Ok(ack)) => model.commit(op, content, ack)?,
            (None, Err(AppendError::Failed(_))) => {
                model.in_doubt.push((op, content));
                self.reopen(model)?;
            }
            (Some((c, ack)), Err(AppendError::Failed(_))) if c == content => {
                // A duplicate never reaches the writer; only a dead writer fails it. After
                // recovery the remembered outcome is still there.
                self.reopen(model)?;
                let retry = append(self.shard(), &op_name(op), mutations(op, content));
                prop_assert_eq!(retry.ok(), Some(ack));
            }
            (expected, got) => {
                prop_assert!(
                    false,
                    "append {op}/{content}: model {expected:?}, engine {got:?}"
                )
            }
        }
        prop_assert_eq!(self.shard().committed_seq() + 1, model.next_seq());
        check_gets(self.shard(), model, &self.fault)
    }

    fn held_group(
        &mut self,
        k: usize,
        tear_at: u64,
        keep: usize,
        model: &mut Model,
    ) -> Result<(), TestCaseError> {
        let ops: Vec<u16> = (0..k as u16)
            .map(|i| 1000 + model.next_group_op + i)
            .collect();
        model.next_group_op += k as u16;
        let spawn = |shard: &Arc<Shard>, op: u16| {
            let shard = shard.clone();
            std::thread::spawn(move || (op, append(&shard, &op_name(op), mutations(op, 0))))
        };
        // The gate holds every sync: a background seal in flight would block there too. A failed
        // one has failed the writer, which the first Batch below then reports.
        let _ = self.shard().settle_seals();
        self.gate.close();
        let first = spawn(self.shard(), ops[0]);
        eventually("the first batch at the gate, or failed", || {
            self.gate.blocked() == 1 || first.is_finished()
        });
        if first.is_finished() {
            // A crash armed earlier already failed the writer (say, during a seal).
            self.gate.open(false);
            let (op, result) = first.join().unwrap();
            prop_assert!(matches!(result, Err(AppendError::Failed(_))), "{result:?}");
            model.in_doubt.push((op, 0));
            return self.reopen(model);
        }
        let mut threads = vec![first];
        threads.extend(ops[1..].iter().map(|&op| spawn(self.shard(), op)));
        let telemetry = self.telemetry.clone();
        eventually("the group queued behind the held sync", || {
            telemetry
                .snapshot()
                .gauge(metric_names::BACKLOG_BATCHES, &[])
                == Some(k as f64)
        });
        self.fault
            .tear_append(self.fault.op_count(OpKind::Append) + tear_at, keep);
        self.gate.open(false);
        let mut results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        results.sort_by_key(|(_, r)| r.as_ref().map_or(u64::MAX, |a| a.first_seq));
        let mut failed = false;
        for (op, result) in results {
            match result {
                Ok(ack) => model.commit(op, 0, ack)?,
                Err(AppendError::Failed(_)) => {
                    model.in_doubt.push((op, 0));
                    failed = true;
                }
                Err(e) => prop_assert!(false, "held group append {op}: {e}"),
            }
        }
        if failed {
            return self.reopen(model);
        }
        check_gets(self.shard(), model, &self.fault)
    }

    fn step(&mut self, op: &Op, model: &mut Model) -> Result<(), TestCaseError> {
        match op {
            Op::Append { op, content } => self.append_one(*op, *content, model)?,
            Op::Arm(crash) => match crash {
                Crash::NextSync => self
                    .fault
                    .crash_at(OpKind::SyncData, self.fault.op_count(OpKind::SyncData) + 1),
                Crash::TearAppend { which, keep } => self
                    .fault
                    .tear_append(self.fault.op_count(OpKind::Append) + which, *keep),
                Crash::Point(name) => self.fault.arm_crash_point(name),
            },
            Op::HeldGroup { k, tear_at, keep } => self.held_group(*k, *tear_at, *keep, model)?,
            Op::Reopen => self.reopen(model)?,
            Op::AgeSeal => {
                self.h.clock.advance(self.h.config.log.seal_age);
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            Op::ExpireOpIds => {
                self.h.clock.advance(self.h.config.log.op_id_retention);
                model.remembered.clear();
            }
            Op::Compact => {
                // Inputs end at or below pk_directory_seq, which never passes the committed Seq.
                model.compacted_through = self.shard().committed_seq();
                self.shard().flush_pk_directory().unwrap();
                // Compaction keeps every Put the visibility worker has not durably consumed (CC2).
                let consumed = (|| {
                    let mut w = VisibilityWorker::new(self.shard(), None, self.h.config.clone())?;
                    while w.step(self.shard())? != VisibilityStep::Idle {}
                    Ok::<_, VisibilityError>(())
                })();
                match consumed {
                    Ok(()) => {}
                    Err(_) if self.fault.crashed() => return self.reopen(model),
                    Err(e) => prop_assert!(false, "visibility worker failed: {e}"),
                }
                match self.shard().compact() {
                    Ok(outcome) => {
                        if std::env::var_os("THOTH_MODEL_TRACE").is_some() {
                            eprintln!("compaction outcome: {outcome:?}");
                        }
                        check_gets(self.shard(), model, &self.fault)?
                    }
                    // An armed fault fired inside the compaction or its reservation seal.
                    Err(_) if self.fault.crashed() => self.reopen(model)?,
                    Err(e) => prop_assert!(false, "compaction failed: {e}"),
                }
            }
        }
        Ok(())
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn the_committed_log_matches_the_reference_model(ops in prop::collection::vec(op(), 1..40)) {
        let (gate_fs, gate) = GateFs::unsynced();
        let mut sut = Sut {
            h: harness_with(model_config()),
            fault: Arc::new(FaultFs::new(gate_fs)),
            gate,
            telemetry: Telemetry::new(),
            shard: None,
        };
        sut.open();
        let mut model = Model::default();
        for op in &ops {
            sut.step(op, &mut model)?;
        }
        sut.reopen(&mut model)?;
    }
}

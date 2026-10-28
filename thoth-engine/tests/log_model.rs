//! Reference model: after any sequence of appends, retries, Op id conflicts, power cuts (also in
//! the middle of a multi-Batch group), reopens, seals and retention expiry, the Shard's committed
//! Batches equal an in-memory model's.
mod common;
use common::*;
use proptest::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::{metric_names, Ack, AppendError, Shard};
use thoth_engine::telemetry::Telemetry;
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
    ]
}

fn mutations(op: u16, content: u8) -> Vec<RecordBody> {
    let payload = format!("op {op} content {content} ").repeat(10);
    (0..=content)
        .map(|i| match i % 2 {
            0 => put(&format!("pk-{op}-{i}"), payload.as_bytes()),
            _ => delete(&format!("pk-{op}")),
        })
        .collect()
}

fn model_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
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
        let got = committed(self.shard());
        let known = model.committed.len();
        prop_assert!(got.len() >= known, "lost an acknowledged batch");
        prop_assert!(
            got.len() <= known + model.in_doubt.len(),
            "invented a batch"
        );
        for (b, (op, content, ack)) in got.iter().zip(&model.committed) {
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
        Ok(())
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
        Ok(())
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
            self.reopen(model)?;
        }
        Ok(())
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

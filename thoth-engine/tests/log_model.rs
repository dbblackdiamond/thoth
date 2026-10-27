//! Reference model: after any sequence of appends, retries, Op id conflicts, power cuts, reopens,
//! seals and retention expiry, the Shard's committed Batches equal an in-memory model's.
mod common;
use common::*;
use proptest::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, OpKind};
use thoth_engine::log::{Ack, AppendError, Shard};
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
        op: u8,
        content: u8,
    },
    Arm(Crash),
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
        12 => (0..6u8, 0..3u8).prop_map(|(op, content)| Op::Append { op, content }),
        2 => crash.prop_map(Op::Arm),
        1 => Just(Op::Reopen),
        1 => Just(Op::AgeSeal),
        1 => Just(Op::ExpireOpIds),
    ]
}

fn mutations(op: u8, content: u8) -> Vec<RecordBody> {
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
    committed: Vec<(u8, u8, Ack)>,
    /// Op ids inside the retention window -> (content, ack).
    remembered: HashMap<u8, (u8, Ack)>,
    /// A Batch whose append failed: it may or may not have committed.
    in_doubt: Option<(u8, u8)>,
}

impl Model {
    fn next_seq(&self) -> u64 {
        self.committed.last().map_or(1, |(_, _, a)| a.last_seq + 1)
    }
}

struct Sut {
    h: Harness,
    fault: Arc<FaultFs>,
    shard: Option<Shard>,
}

impl Sut {
    fn shard(&self) -> &Shard {
        self.shard.as_ref().unwrap()
    }

    /// Power cut (if not already), recovery, reopen; then resolves the in-doubt Batch against
    /// what recovery found and checks the whole log against the model.
    fn reopen(&mut self, model: &mut Model) -> Result<(), TestCaseError> {
        self.shard = None;
        self.fault = Arc::new(FaultFs::new(self.fault.recover()));
        self.shard = Some(self.h.open(self.fault.clone()));
        let got = committed(self.shard());
        let known = model.committed.len();
        prop_assert!(
            got.len() == known || got.len() == known + 1,
            "lost or invented batches"
        );
        if got.len() == known + 1 {
            let (op, content) = model
                .in_doubt
                .expect("an extra batch needs an in-doubt append");
            let b = &got[known];
            prop_assert_eq!(&b.op_id, &format!("op-{op}").into_bytes());
            prop_assert_eq!(&b.mutations, &mutations(op, content));
            let ack = Ack {
                first_seq: b.first_seq,
                last_seq: b.last_seq,
            };
            model.committed.push((op, content, ack));
            model.remembered.insert(op, (content, ack));
        }
        model.in_doubt = None;
        for (b, (op, content, ack)) in got.iter().zip(&model.committed) {
            prop_assert_eq!(&b.op_id, &format!("op-{op}").into_bytes());
            prop_assert_eq!(&b.mutations, &mutations(*op, *content));
            prop_assert_eq!((b.first_seq, b.last_seq), (ack.first_seq, ack.last_seq));
        }
        Ok(())
    }

    fn step(&mut self, op: &Op, model: &mut Model) -> Result<(), TestCaseError> {
        match op {
            Op::Append { op, content } => {
                let result = append(self.shard(), &format!("op-{op}"), mutations(*op, *content));
                match (model.remembered.get(op).copied(), result) {
                    (Some((c, ack)), Ok(got)) if c == *content => prop_assert_eq!(got, ack),
                    (Some((c, _)), Err(AppendError::OpIdConflict)) if c != *content => {}
                    (None, Ok(ack)) => {
                        prop_assert_eq!(ack.first_seq, model.next_seq());
                        model.committed.push((*op, *content, ack));
                        model.remembered.insert(*op, (*content, ack));
                    }
                    (None, Err(AppendError::Failed(_))) => {
                        model.in_doubt = Some((*op, *content));
                        self.reopen(model)?;
                    }
                    (Some((c, _)), Err(AppendError::Failed(_))) if c == *content => {
                        // A duplicate never reaches the writer; only a dead writer fails it.
                        self.reopen(model)?;
                    }
                    (expected, got) => {
                        prop_assert!(
                            false,
                            "append {op}/{content}: model {expected:?}, engine {got:?}"
                        )
                    }
                }
                prop_assert_eq!(self.shard().committed_seq() + 1, model.next_seq().max(1));
            }
            Op::Arm(crash) => match crash {
                Crash::NextSync => self
                    .fault
                    .crash_at(OpKind::SyncData, self.fault.op_count(OpKind::SyncData) + 1),
                Crash::TearAppend { which, keep } => self
                    .fault
                    .tear_append(self.fault.op_count(OpKind::Append) + which, *keep),
                Crash::Point(name) => self.fault.arm_crash_point(name),
            },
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
        let h = harness_with(model_config());
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let shard = Some(h.open(fault.clone()));
        let mut sut = Sut { h, fault, shard };
        let mut model = Model::default();
        for op in &ops {
            sut.step(op, &mut model)?;
        }
        sut.reopen(&mut model)?;
    }
}

//! Visibility generations and Delete jobs: the generation excludes exactly the dead Revisions
//! the log has killed, a Delete job removes exactly the matches live at its snapshot cut and
//! becomes visible at once, pinned views keep their generation, and get honors completed jobs.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use proptest::prelude::*;
use std::collections::BTreeSet;
use std::sync::Arc;
use thoth_engine::config::EngineConfig;
use thoth_engine::log::Shard;
use thoth_engine::search::{Filter, FilterValue, Query, Searcher};
use thoth_engine::visibility::{
    submit_delete_job, VisibilityError, VisibilityStep, VisibilityWorker,
};
use thoth_format::{encode_payload, DocKey, PayloadEncoding, Put, RecordBody};

/// Small steps, runs, chunks and blocks, so a few dozen mutations use every path.
fn config() -> EngineConfig {
    let mut c = search_config(64);
    c.visibility.step_records = 7;
    c.visibility.consolidate_at_runs = 3;
    c.visibility.delete_chunk_keys = 3;
    c.visibility.run_block_keys = 2;
    c.validate().unwrap();
    c
}

fn doc(pk: &str, tag: &str) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.into(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[
            (BODY, Value::Text(format!("fox {pk}"))),
            (TAG, Value::Text(tag.into())),
        ]),
    })
}

fn red() -> Filter {
    Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    }
}

/// Steps until idle or waiting; returns the steps.
fn run(w: &mut VisibilityWorker, shard: &Shard) -> Vec<VisibilityStep> {
    let mut steps = Vec::new();
    loop {
        let s = w.step(shard).unwrap();
        let stop = matches!(s, VisibilityStep::Idle | VisibilityStep::Waiting { .. });
        steps.push(s);
        if stop {
            return steps;
        }
    }
}

/// Every Put the log holds, and whether the PK directory names it.
fn puts(shard: &Shard) -> Vec<(DocKey, bool)> {
    puts_through(shard, u64::MAX)
        .into_iter()
        .map(|(seq, p)| {
            let key = DocKey {
                origin_shard_id: IDENTITY.shard_id,
                put_seq: seq,
            };
            let current = shard.get(&p.pk).unwrap().map(|r| r.doc_key) == Some(key);
            (key, current)
        })
        .collect()
}

fn visible(shard: &Shard, keys: impl IntoIterator<Item = DocKey>) -> BTreeSet<DocKey> {
    let view = shard.search_view();
    keys.into_iter()
        .filter(|k| view.is_current(*k).unwrap())
        .collect()
}

#[derive(Debug, Clone)]
enum Op {
    Put(u8),
    Delete(u8),
    Seal,
    Step,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0u8..8).prop_map(Op::Put),
        2 => (0u8..8).prop_map(Op::Delete),
        1 => Just(Op::Seal),
        2 => Just(Op::Step),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]

    /// After the worker catches up, the generation excludes exactly the Revisions the PK
    /// directory no longer names; steps interleaved with mutations, restarts and
    /// consolidations never change that.
    #[test]
    fn the_generation_excludes_exactly_the_dead_revisions(ops in proptest::collection::vec(op(), 1..60)) {
        let h = harness_with(config());
        let shard = h.open_real();
        let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
        for (i, op) in ops.iter().enumerate() {
            match op {
                Op::Put(k) => { append(&shard, &format!("op-{i}"), vec![doc(&format!("pk-{k}"), "red")]).unwrap(); }
                Op::Delete(k) => { append(&shard, &format!("op-{i}"), vec![delete(&format!("pk-{k}"))]).unwrap(); }
                // Sealing an empty log has nothing to wait for.
                Op::Seal if shard.committed_seq() > 0 => seal_now(&h, &shard),
                Op::Seal => {}
                Op::Step => {
                    w.step(&shard).unwrap();
                    // A restart recovers the worker from the manifest and its directory.
                    w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
                }
            }
        }
        run(&mut w, &shard);
        let all = puts(&shard);
        let live: BTreeSet<DocKey> = all.iter().filter(|(_, c)| *c).map(|(k, _)| *k).collect();
        prop_assert_eq!(visible(&shard, all.iter().map(|(k, _)| *k)), live);
        let v = shard.pin().manifest().visibility.clone();
        prop_assert!(v.direct.runs.len() < h.config.visibility.consolidate_at_runs as usize);
    }
}

struct Setup {
    h: Harness,
    shard: Shard,
    searcher: Arc<Searcher>,
}

fn setup() -> Setup {
    let h = harness_with(config());
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    Setup { h, shard, searcher }
}

impl Setup {
    fn index(&self) {
        seal_now(&self.h, &self.shard);
        derive_all(
            &mut deriver_for(&self.h, &self.shard, &self.searcher),
            &self.shard,
        );
    }

    fn worker(&self) -> VisibilityWorker {
        VisibilityWorker::new(
            &self.shard,
            Some(Arc::clone(&self.searcher)),
            self.h.config.clone(),
        )
        .unwrap()
    }

    fn submit(&self, job: u64, f: &Filter) -> u64 {
        block_on(submit_delete_job(&self.shard, &self.searcher, job, f))
            .unwrap()
            .last_seq
    }

    fn search_all(&self) -> Vec<DocKey> {
        let q = Query {
            top_k: 1000,
            ..Default::default()
        };
        self.searcher
            .search(&self.shard.search_view(), &q)
            .unwrap()
            .hits
            .iter()
            .map(|h| h.doc_key)
            .collect()
    }
}

#[test]
fn a_delete_job_removes_exactly_the_matches_live_at_its_cut_and_shows_at_once() {
    let s = setup();
    // pk-0..9: even ones red. pk-1 is superseded red before the cut; pk-2 deleted by id.
    let docs: Vec<RecordBody> = (0..10)
        .map(|i| doc(&format!("pk-{i}"), if i % 2 == 0 { "red" } else { "blue" }))
        .collect();
    append(&s.shard, "a", docs).unwrap();
    append(&s.shard, "b", vec![doc("pk-1", "red"), delete("pk-2")]).unwrap();
    s.index();
    let cut = s.shard.committed_seq();
    // Red and live at the cut: pk-0, pk-4, pk-6, pk-8 and pk-1's second Revision.
    let at_cut = |pk: &str| s.shard.get(pk.as_bytes()).unwrap().unwrap().doc_key;
    let deleted: BTreeSet<DocKey> = ["pk-0", "pk-1", "pk-6", "pk-8"].map(at_cut).into();
    let submitted = s.submit(7, &red());
    // After the cut: pk-11 red is new, pk-4 is upserted (its red Revision is dead now).
    append(
        &s.shard,
        "c",
        vec![doc("pk-11", "red"), doc("pk-4", "blue")],
    )
    .unwrap();
    s.index();
    let mut w = s.worker();
    let before = s.search_all();
    let mut chunks = 0;
    loop {
        let step = w.step(&s.shard).unwrap();
        match step {
            VisibilityStep::Resolved { keys, .. } => {
                chunks += 1;
                assert!(keys <= 3);
                // Chunks are logged but not yet visible.
                assert_eq!(s.search_all(), before, "no partial job is visible");
            }
            VisibilityStep::Idle => break,
            VisibilityStep::Waiting { .. } => panic!("Segments cover the cut"),
            _ => {}
        }
    }
    assert!(chunks >= 2, "{chunks} chunks");
    let v = s.shard.pin().manifest().visibility.clone();
    assert_eq!(v.completed_jobs, [7]);
    assert!(v.pending_jobs.is_empty());
    // pk-4's red Revision was live at the cut but is dead now: the job leaves it alone.
    let after: BTreeSet<DocKey> = s.search_all().into_iter().collect();
    for k in &deleted {
        assert!(!after.contains(k), "{k:?} deleted");
    }
    assert!(
        after.len() + deleted.len() == before.len(),
        "{before:?} -> {after:?}"
    );
    for pk in ["pk-0", "pk-1", "pk-6", "pk-8"] {
        assert!(
            s.shard.get(pk.as_bytes()).unwrap().is_none(),
            "{pk} is deleted for get too"
        );
    }
    for pk in ["pk-11", "pk-4", "pk-3"] {
        assert!(
            s.shard.get(pk.as_bytes()).unwrap().is_some(),
            "{pk} survives"
        );
    }
    assert!(submitted > cut);
    // A Revision put after the cut with the same key survives a later job's predecessor too.
    append(&s.shard, "d", vec![doc("pk-0", "red")]).unwrap();
    s.index();
    run(&mut w, &s.shard);
    assert!(
        s.shard.get(b"pk-0").unwrap().is_some(),
        "a re-put after the job is live"
    );
    assert!(s
        .search_all()
        .iter()
        .any(|k| s.shard.get(b"pk-0").unwrap().unwrap().doc_key == *k));
}

#[test]
fn a_job_waits_for_the_segments_to_cover_its_cut_and_a_pinned_view_keeps_its_generation() {
    let s = setup();
    append(&s.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    s.submit(1, &red());
    let mut w = s.worker();
    let steps = run(&mut w, &s.shard);
    assert_eq!(steps.last(), Some(&VisibilityStep::Waiting { job_id: 1 }));
    s.index();
    let pinned = s.shard.search_view();
    run(&mut w, &s.shard);
    assert_eq!(s.shard.pin().manifest().visibility.completed_jobs, [1]);
    let red_key = puts(&s.shard)[0].0;
    assert!(
        pinned.is_current(red_key).unwrap(),
        "the pinned view predates the job"
    );
    assert!(!s.shard.search_view().is_current(red_key).unwrap());
    // Another submission under the same job id has another cut: an Op id conflict, no job.
    let again = block_on(submit_delete_job(&s.shard, &s.searcher, 1, &red()));
    assert!(
        matches!(
            again,
            Err(VisibilityError::Append(
                thoth_engine::log::AppendError::OpIdConflict
            ))
        ),
        "{again:?}"
    );
    run(&mut w, &s.shard);
    assert_eq!(s.shard.pin().manifest().visibility.completed_jobs, [1]);
}

#[test]
fn a_job_without_its_filter_definitions_fails_and_without_a_searcher_waits() {
    let s = setup();
    append(&s.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    s.submit(1, &red());
    s.index();
    let mut idle = VisibilityWorker::new(&s.shard, None, s.h.config.clone()).unwrap();
    assert_eq!(
        run(&mut idle, &s.shard).last(),
        Some(&VisibilityStep::Waiting { job_id: 1 })
    );
    let other = Arc::new(Searcher::new(&s.shard, vec![], &s.h.config).unwrap());
    let mut w = VisibilityWorker::new(&s.shard, Some(other), s.h.config.clone()).unwrap();
    assert!(matches!(
        w.step(&s.shard),
        Err(VisibilityError::Job { job_id: 1, .. })
    ));
    let mut w = s.worker();
    run(&mut w, &s.shard);
    assert!(s.shard.get(b"pk-a").unwrap().is_none());
    // A worker of another Shard is refused.
    let other_h = harness_with(config());
    let other_shard = other_h.open_real();
    assert!(matches!(
        w.step(&other_shard),
        Err(VisibilityError::OtherShard)
    ));
}

#[test]
fn runs_consolidate_into_the_base_and_reads_see_the_same_exclusions() {
    let s = setup();
    for i in 0..12 {
        append(
            &s.shard,
            &format!("op-{i}"),
            vec![doc(&format!("pk-{}", i % 3), "red")],
        )
        .unwrap();
        let mut w = VisibilityWorker::new(&s.shard, None, s.h.config.clone()).unwrap();
        w.step(&s.shard).unwrap();
    }
    let mut w = s.worker();
    let steps = run(&mut w, &s.shard);
    let v = s.shard.pin().manifest().visibility.clone();
    assert!(v.direct.base.is_some(), "{steps:?}");
    assert!(v.direct.runs.len() < 3);
    let all = puts(&s.shard);
    let live: BTreeSet<DocKey> = all.iter().filter(|(_, c)| *c).map(|(k, _)| *k).collect();
    assert_eq!(live.len(), 3);
    assert_eq!(visible(&s.shard, all.iter().map(|(k, _)| *k)), live);
    // Old run files go once no manifest references them.
    s.shard.publish(Default::default()).unwrap();
    s.shard.publish(Default::default()).unwrap();
    s.shard.gc().unwrap();
    let names: Vec<String> = std::fs::read_dir(s.h.root.join("visibility"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    let listed: Vec<String> = v.files().map(|r| r.path()).collect();
    for n in names {
        assert!(
            listed.contains(&format!("visibility/{n}")),
            "{n} left behind"
        );
    }
}

#[test]
fn compaction_dropping_dead_puts_keeps_the_generation_and_search_correct() {
    let s = setup();
    for round in 0..3 {
        let batch: Vec<RecordBody> = (0..6).map(|i| doc(&format!("pk-{i}"), "red")).collect();
        append(&s.shard, &format!("op-{round}"), batch).unwrap();
        append(
            &s.shard,
            &format!("del-{round}"),
            vec![delete(&format!("pk-{round}"))],
        )
        .unwrap();
        s.index();
    }
    let mut w = s.worker();
    run(&mut w, &s.shard);
    let expected = s.search_all();
    s.shard.flush_pk_directory().unwrap();
    let inputs: Vec<u64> = s.shard.packs().iter().map(|p| p.pack_id).collect();
    s.shard.compact_packs(&inputs).unwrap();
    assert_eq!(
        s.search_all(),
        expected,
        "dropped dead Puts stay excluded, nothing is read"
    );
    // The worker restarts on the compacted log and keeps going.
    append(&s.shard, "late", vec![doc("pk-5", "blue")]).unwrap();
    let mut w = s.worker();
    run(&mut w, &s.shard);
    assert_eq!(
        visible(&s.shard, expected.iter().copied()).len(),
        expected.len() - 1
    );
}

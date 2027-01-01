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
use thoth_engine::log::{AppendError, CompactionOutcome, LogError, Shard, RESERVED_OP_ID_PREFIX};
use thoth_engine::manifest::{DeleteJobState, DeleteJobStatus, FinishedJob};
use thoth_engine::search::{decode_filter, encode_filter, Filter, FilterValue, Query, Searcher};
use thoth_engine::visibility::{
    delete_job_submitted, submit_delete_job, VisibilityError, VisibilityStep, VisibilityWorker,
};
use thoth_format::{
    encode_payload, DeleteByFilter, DeleteDocKeys, DeleteJobDone, DocKey, PayloadEncoding, Put,
    RecordBody,
};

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
        let stop = s == VisibilityStep::Idle;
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
        // Nothing past the Segments is consumed yet; index everything, then catch up.
        if shard.committed_seq() > 0 {
            seal_now(&h, &shard);
        }
        let s = searcher(&h, &shard);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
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
    /// Runs the worker to idle with no job pending, then indexes everything and runs it
    /// again, so deferred exclusions of upserts activate too.
    fn finish(&self, w: &mut VisibilityWorker) -> Vec<VisibilityStep> {
        let mut steps = run(w, &self.shard);
        assert!(
            self.shard
                .pin()
                .manifest()
                .visibility
                .pending_jobs
                .is_empty(),
            "a job never completed: {steps:?}"
        );
        self.index();
        steps.extend(run(w, &self.shard));
        steps
    }

    /// Seals and builds Segments; the visibility worker is left alone.
    fn index(&self) {
        seal_now(&self.h, &self.shard);
        let mut d = deriver_for(&self.h, &self.shard, &self.searcher);
        while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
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
        block_on(submit_delete_job(&self.shard, &self.h.config, job, f))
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
    // Let the generation consume the log first; resolution starts once it has.
    let mut first = w.step(&s.shard).unwrap();
    while matches!(
        first,
        VisibilityStep::Applied { .. } | VisibilityStep::Activated | VisibilityStep::Consolidated
    ) {
        first = w.step(&s.shard).unwrap();
    }
    assert!(
        matches!(first, VisibilityStep::Resolved { .. }),
        "{first:?}"
    );
    let before = s.search_all();
    let mut chunks = 1;
    for _ in 0..50 {
        match w.step(&s.shard).unwrap() {
            VisibilityStep::Resolved { keys, .. } => {
                chunks += 1;
                assert!(keys <= 3);
                // Chunks are logged, and indexing lets the worker consume them, but none is
                // visible before the job completes.
                assert_eq!(s.search_all(), before, "no partial job is visible");
                s.index();
                assert_eq!(s.search_all(), before, "no partial job is visible");
            }
            VisibilityStep::Idle => break,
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
    s.finish(&mut w);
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
fn a_delete_job_completes_while_the_deriver_is_paused_and_a_pinned_view_keeps_its_generation() {
    let s = setup();
    append(&s.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    s.index();
    // The Deriver stops here: the rest is in no Segment, sealed or not.
    append(&s.shard, "b", vec![doc("pk-c", "red"), doc("pk-d", "red")]).unwrap();
    seal_now(&s.h, &s.shard);
    append(&s.shard, "c", vec![doc("pk-e", "red")]).unwrap();
    let pinned = s.shard.search_view();
    let first = block_on(submit_delete_job(&s.shard, &s.h.config, 1, &red())).unwrap();
    let mut w = s.worker();
    let steps = run(&mut w, &s.shard);
    assert!(
        steps
            .iter()
            .any(|st| matches!(st, VisibilityStep::Resolving { job_id: 1, .. })),
        "{steps:?}"
    );
    let v = s.shard.pin().manifest().visibility.clone();
    assert_eq!(v.completed_jobs, [1], "no indexing needed");
    for pk in ["pk-a", "pk-c", "pk-d", "pk-e"] {
        assert!(
            s.shard.get(pk.as_bytes()).unwrap().is_none(),
            "{pk} deleted"
        );
    }
    assert!(s.shard.get(b"pk-b").unwrap().is_some());
    let red_key = puts(&s.shard)[0].0;
    assert!(
        pinned.is_current(red_key).unwrap(),
        "the pinned view predates the job"
    );
    assert!(!s.shard.search_view().is_current(red_key).unwrap());
    // Once indexed, search agrees.
    s.index();
    let hits = s.search_all();
    assert_eq!(hits.len(), 1, "only pk-b: {hits:?}");
    // A retry after other commits is the same command: its first outcome, nothing appended.
    let committed = s.shard.committed_seq();
    let again = block_on(submit_delete_job(&s.shard, &s.h.config, 1, &red())).unwrap();
    assert_eq!(again, first);
    assert_eq!(s.shard.committed_seq(), committed);
    // The same job id with another filter is an Op id conflict, no job.
    let again = block_on(submit_delete_job(
        &s.shard,
        &s.h.config,
        1,
        &Filter::Not(Box::new(red())),
    ));
    assert!(
        matches!(
            again,
            Err(VisibilityError::Append(
                thoth_engine::log::AppendError::OpIdConflict
            ))
        ),
        "{again:?}"
    );
    s.finish(&mut w);
    assert_eq!(s.shard.pin().manifest().visibility.completed_jobs, [1]);
}

/// Resolves job 1 (red, or a number at most 4) over the same mutations, with `indexed`
/// Batches indexed first and `searcher` deciding whether filter indexes answer at all;
/// returns the job's resolved keys.
fn resolve_with(indexed: usize, with_searcher: bool) -> BTreeSet<DocKey> {
    let s = setup();
    let docs = |base: usize| -> Vec<RecordBody> {
        (base..base + 6)
            .map(|i| {
                RecordBody::Put(Put {
                    pk: format!("pk-{}", i % 9).into_bytes(),
                    vectors: vec![],
                    payload_encoding: PayloadEncoding::Cbor,
                    payload: encode_payload(&[
                        (TAG, Value::Text(["red", "blue", "green"][i % 3].into())),
                        (NUM, Value::Integer(((i % 7) as i64).into())),
                    ]),
                })
            })
            .collect()
    };
    for b in 0..4 {
        append(&s.shard, &format!("b-{b}"), docs(b * 5)).unwrap();
        if b < indexed {
            s.index();
        }
    }
    let f = Filter::Or(vec![
        red(),
        Filter::Range {
            field_id: NUM,
            lower: std::ops::Bound::Unbounded,
            upper: std::ops::Bound::Included(thoth_engine::search::Number::Int(1)),
        },
    ]);
    s.submit(1, &f);
    let searcher = with_searcher.then(|| Arc::clone(&s.searcher));
    let mut w = VisibilityWorker::new(&s.shard, searcher, s.h.config.clone()).unwrap();
    run(&mut w, &s.shard);
    assert_eq!(s.shard.pin().manifest().visibility.completed_jobs, [1]);
    // A job's keys: the log's current Revisions the generation excludes.
    let mut latest = std::collections::HashMap::new();
    s.shard
        .replay(1, |r| match &r.body {
            RecordBody::Put(p) => {
                latest.insert(p.pk.clone(), r.seq);
            }
            RecordBody::DeleteById { pk } => {
                latest.remove(pk);
            }
            _ => {}
        })
        .unwrap();
    let view = s.shard.search_view();
    latest
        .into_values()
        .map(|seq| DocKey {
            origin_shard_id: IDENTITY.shard_id,
            put_seq: seq,
        })
        .filter(|k| !view.is_current(*k).unwrap())
        .collect()
}

#[test]
fn a_job_resolves_the_same_keys_through_indexes_an_uncovered_tail_or_payloads_alone() {
    let all_indexed = resolve_with(4, true);
    assert!(!all_indexed.is_empty());
    assert_eq!(
        resolve_with(2, true),
        all_indexed,
        "a Segment and an uncovered tail"
    );
    assert_eq!(resolve_with(0, true), all_indexed, "nothing indexed");
    assert_eq!(
        resolve_with(4, false),
        all_indexed,
        "no filter indexes: payloads"
    );
    // A Searcher without the filter's definitions resolves through the payloads too.
    let s = setup();
    append(&s.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    s.index();
    s.submit(1, &red());
    let bare = Arc::new(Searcher::new(&s.shard, vec![], &s.h.config).unwrap());
    let mut w = VisibilityWorker::new(&s.shard, Some(bare), s.h.config.clone()).unwrap();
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

/// A field no definition indexes: a filter on it resolves through the payloads.
const UNINDEXED: u16 = 4;
const COLORS: [&str; 3] = ["red", "blue", "green"];

/// A Put of `pk` with an optional TAG, NUM and UNINDEXED value, or a DeleteById of `pk`.
#[derive(Debug, Clone)]
enum Mutation {
    Put(u8, Option<usize>, Option<i64>, Option<i64>),
    Delete(u8),
}

fn mutation() -> impl Strategy<Value = Mutation> {
    let num = proptest::option::of(0i64..5);
    prop_oneof![
        5 => (0u8..10, proptest::option::of(0usize..3), num.clone(), num)
            .prop_map(|(pk, t, n, u)| Mutation::Put(pk, t, n, u)),
        1 => (0u8..10).prop_map(Mutation::Delete),
    ]
}

fn record(m: &Mutation) -> RecordBody {
    match m {
        Mutation::Put(pk, tag, num, other) => {
            let mut fields = vec![(BODY, Value::Text(format!("fox {pk}")))];
            fields.extend(tag.map(|t| (TAG, Value::Text(COLORS[t].into()))));
            fields.extend(num.map(|n| (NUM, Value::Integer(n.into()))));
            fields.extend(other.map(|n| (UNINDEXED, Value::Integer(n.into()))));
            RecordBody::Put(Put {
                pk: format!("pk-{pk}").into_bytes(),
                vectors: vec![],
                payload_encoding: PayloadEncoding::Cbor,
                payload: encode_payload(&fields),
            })
        }
        Mutation::Delete(pk) => delete(&format!("pk-{pk}")),
    }
}

fn job_filter() -> impl Strategy<Value = Filter> {
    use std::ops::Bound;
    use thoth_engine::search::Number;
    let field = prop_oneof![Just(TAG), Just(NUM), Just(UNINDEXED)];
    let value = prop_oneof![
        (0i64..5).prop_map(FilterValue::Int),
        (0usize..3).prop_map(|i| FilterValue::Text(COLORS[i].into())),
    ];
    let bound = prop_oneof![
        Just(Bound::Unbounded),
        (0i64..5).prop_map(|n| Bound::Included(Number::Int(n))),
        (0i64..5).prop_map(|n| Bound::Excluded(Number::Int(n))),
    ];
    let leaf = prop_oneof![
        (field.clone(), value.clone()).prop_map(|(field_id, value)| Filter::Eq { field_id, value }),
        (field, proptest::collection::vec(value, 0..3))
            .prop_map(|(field_id, values)| Filter::In { field_id, values }),
        (
            prop_oneof![Just(NUM), Just(UNINDEXED)],
            bound.clone(),
            bound
        )
            .prop_map(|(field_id, lower, upper)| Filter::Range {
                field_id,
                lower,
                upper
            }),
    ];
    leaf.prop_recursive(3, 12, 3, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..3).prop_map(Filter::And),
            proptest::collection::vec(inner.clone(), 0..3).prop_map(Filter::Or),
            inner.prop_map(|f| Filter::Not(Box::new(f))),
        ]
    })
}

/// How a job resolves: from the payloads alone (no Searcher), through the indexes and the
/// uncovered tail's payloads at once, or through the indexes after waiting for the tail's
/// Segments.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Path {
    Payloads,
    Tail,
    Wait,
}

/// The keys job 1 resolves along `path`, read from its `DeleteDocKeys` records: `f`, submitted
/// after `before` (its first `indexed` Batches in Segments), then `after` appended.
fn job_keys(
    before: &[Vec<Mutation>],
    indexed: usize,
    after: &[Vec<Mutation>],
    f: &Filter,
    path: Path,
) -> BTreeSet<DocKey> {
    let mut c = config();
    if path == Path::Wait {
        c.visibility.index_wait = std::time::Duration::from_secs(3600);
    }
    let h = harness_with(c);
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    let s = Setup { h, shard, searcher };
    for (i, b) in before.iter().enumerate() {
        append(&s.shard, &format!("b-{i}"), b.iter().map(record).collect()).unwrap();
        if i < indexed {
            s.index();
        }
    }
    s.submit(1, f);
    for (i, b) in after.iter().enumerate() {
        append(&s.shard, &format!("a-{i}"), b.iter().map(record).collect()).unwrap();
    }
    let searcher = (path != Path::Payloads).then(|| Arc::clone(&s.searcher));
    let mut w = VisibilityWorker::new(&s.shard, searcher, s.h.config.clone()).unwrap();
    loop {
        match w.step(&s.shard).unwrap() {
            VisibilityStep::Idle => break,
            VisibilityStep::Waiting { .. } => {
                assert_eq!(path, Path::Wait);
                s.index();
            }
            _ => {}
        }
    }
    assert_eq!(s.shard.pin().manifest().visibility.completed_jobs, [1]);
    let mut keys = BTreeSet::new();
    s.shard
        .replay(1, |r| {
            if let RecordBody::DeleteDocKeys(c) = &r.body {
                keys.extend(c.doc_keys.iter().copied());
            }
        })
        .unwrap();
    keys
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 12, ..ProptestConfig::default() })]

    /// Random filters (Eq, In, Range, And, Or, Not over indexed and unindexed fields) over
    /// Puts, rewrites and deletes, part in Segments and part not, with mutations after the
    /// cut: the indexes with the tail's payloads, or with a wait for the tail's Segments,
    /// resolve exactly the keys the payloads alone do.
    #[test]
    fn a_job_resolves_the_same_keys_through_the_indexes_as_through_the_payloads(
        before in proptest::collection::vec(proptest::collection::vec(mutation(), 1..6), 1..6),
        indexed in 0usize..6,
        after in proptest::collection::vec(proptest::collection::vec(mutation(), 1..6), 0..3),
        f in job_filter(),
    ) {
        let want = job_keys(&before, indexed, &after, &f, Path::Payloads);
        for path in [Path::Tail, Path::Wait] {
            let got = job_keys(&before, indexed, &after, &f, path);
            prop_assert_eq!(&got, &want, "{:?} {:?}", path, f);
        }
    }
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
        s.index();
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
fn runs_consolidate_while_the_log_is_never_all_consumed() {
    let s = setup();
    // Upserts the Segments cover, excluded directly, then ones they do not, deferred.
    for i in 0..80 {
        let pk = format!("pk-{}", i % 3);
        append(&s.shard, &format!("op-{i}"), vec![doc(&pk, "red")]).unwrap();
        if i == 39 {
            s.index();
        }
    }
    let mut w = s.worker();
    let (mut consolidated, limit) = (0, s.h.config.visibility.consolidate_at_runs as usize);
    while s.shard.pin().manifest().derived_checkpoints.visibility_seq < s.shard.committed_seq() {
        consolidated += usize::from(w.step(&s.shard).unwrap() == VisibilityStep::Consolidated);
        let v = s.shard.pin().manifest().visibility.clone();
        assert!(v.direct.runs.len() <= limit, "{} runs", v.direct.runs.len());
        assert!(v.deferred.len() <= limit, "{} deferred", v.deferred.len());
    }
    assert!(consolidated > 1);
    run(&mut w, &s.shard);
    assert!(!s.shard.pin().manifest().visibility.deferred.is_empty());
    s.index();
    run(&mut w, &s.shard);
    let all = puts(&s.shard);
    let live: BTreeSet<DocKey> = all.iter().filter(|(_, c)| *c).map(|(k, _)| *k).collect();
    assert_eq!(visible(&s.shard, all.iter().map(|(k, _)| *k)), live);
}

/// A generation that stops listing a run drops its set from the exclusion cache, so
/// consolidations during ingest leave no dead sets behind (thoth-ng-cnny: superseded runs held
/// ~1 GiB of the query pool at 10M), and a view pinned before reloads it if it needs it.
#[test]
fn superseded_runs_leave_the_exclusion_cache() {
    let s = setup();
    for i in 0..80 {
        let pk = format!("pk-{}", i % 3);
        append(&s.shard, &format!("op-{i}"), vec![doc(&pk, "red")]).unwrap();
        if i == 39 {
            s.index();
        }
    }
    let mut w = s.worker();
    let keys: Vec<DocKey> = puts(&s.shard).into_iter().map(|(k, _)| k).collect();
    let (mut consolidated, mut old) = (0, None);
    while s.shard.pin().manifest().derived_checkpoints.visibility_seq < s.shard.committed_seq() {
        consolidated += usize::from(w.step(&s.shard).unwrap() == VisibilityStep::Consolidated);
        // Each generation's views load its runs.
        let answer = visible(&s.shard, keys.iter().copied());
        if old.is_none() && s.shard.pin().manifest().visibility.files().count() > 1 {
            old = Some((s.shard.search_view(), answer));
        }
        let listed: BTreeSet<u64> = (s.shard.pin().manifest().visibility.files())
            .map(|r| r.run_id)
            .collect();
        let dead: Vec<u64> = (s.shard.cached_exclusion_runs().into_iter())
            .filter(|id| !listed.contains(id))
            .collect();
        assert!(dead.is_empty(), "superseded runs {dead:?} still cached");
    }
    assert!(consolidated > 1);
    // The old view's runs left the cache; it reads them again and answers as before.
    let (view, answer) = old.unwrap();
    let again: BTreeSet<DocKey> = (keys.iter().copied())
        .filter(|k| view.is_current(*k).unwrap())
        .collect();
    assert_eq!(again, answer);
}

/// A consolidation caches its new base before publishing it, the union of its inputs' sets,
/// so no search loads it (thoth-ng-o1qu.6), and searches answer as from the file.
#[test]
fn a_consolidated_base_is_cached_before_any_search_reads_it() {
    let s = setup();
    for i in 0..80 {
        let pk = format!("pk-{}", i % 3);
        append(&s.shard, &format!("op-{i}"), vec![doc(&pk, "red")]).unwrap();
        if i == 39 {
            s.index();
        }
    }
    let mut w = s.worker();
    let keys: Vec<DocKey> = puts(&s.shard).into_iter().map(|(k, _)| k).collect();
    let mut consolidated = 0;
    while s.shard.pin().manifest().derived_checkpoints.visibility_seq < s.shard.committed_seq() {
        if w.step(&s.shard).unwrap() == VisibilityStep::Consolidated {
            let base = s
                .shard
                .pin()
                .manifest()
                .visibility
                .direct
                .base
                .clone()
                .unwrap();
            assert!(s.shard.cached_exclusion_runs().contains(&base.run_id));
            consolidated += 1;
        }
        // Each generation's views load its runs: the next consolidation's inputs.
        visible(&s.shard, keys.iter().copied());
    }
    assert!(consolidated > 1);
    run(&mut w, &s.shard);
    s.index();
    run(&mut w, &s.shard);
    let all = puts(&s.shard);
    let live: BTreeSet<DocKey> = all.iter().filter(|(_, c)| *c).map(|(k, _)| *k).collect();
    assert_eq!(visible(&s.shard, all.iter().map(|(k, _)| *k)), live);
}

/// A view pinned before a consolidation's publish keeps the sets it took when created, so it
/// loads none of the superseded runs the publish drops from the cache: else a search running
/// across the publish loaded the whole old base (thoth-ng-o1qu.6).
#[test]
fn a_view_pinned_before_a_consolidation_loads_no_superseded_run() {
    let s = setup();
    for i in 0..80 {
        let pk = format!("pk-{}", i % 3);
        append(&s.shard, &format!("op-{i}"), vec![doc(&pk, "red")]).unwrap();
        if i == 39 {
            s.index();
        }
    }
    let mut w = s.worker();
    let keys: Vec<DocKey> = puts(&s.shard).into_iter().map(|(k, _)| k).collect();
    let mut consolidated = 0;
    while s.shard.pin().manifest().derived_checkpoints.visibility_seq < s.shard.committed_seq() {
        // This generation's runs are cached, and the view is pinned to it.
        let answer = visible(&s.shard, keys.iter().copied());
        let view = s.shard.search_view();
        if w.step(&s.shard).unwrap() != VisibilityStep::Consolidated {
            continue;
        }
        consolidated += 1;
        let again: BTreeSet<DocKey> = (keys.iter().copied())
            .filter(|k| view.is_current(*k).unwrap())
            .collect();
        assert_eq!(again, answer);
        let listed: BTreeSet<u64> = (s.shard.pin().manifest().visibility.files())
            .map(|r| r.run_id)
            .collect();
        let dead: Vec<u64> = (s.shard.cached_exclusion_runs().into_iter())
            .filter(|id| !listed.contains(id))
            .collect();
        assert!(
            dead.is_empty(),
            "the old view loaded superseded runs {dead:?}"
        );
    }
    assert!(consolidated > 1);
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
    s.finish(&mut w);
    assert_eq!(
        visible(&s.shard, expected.iter().copied()).len(),
        expected.len() - 1
    );
}

#[test]
fn a_delete_racing_ingest_of_the_same_keys_never_deletes_a_revision_put_after_its_cut() {
    let s = setup();
    let docs: Vec<RecordBody> = (0..20).map(|i| doc(&format!("pk-{i}"), "red")).collect();
    append(&s.shard, "a", docs).unwrap();
    s.index();
    let cut = s.submit(3, &red()) - 2;
    let mut w = s.worker();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            for round in 0..5 {
                let batch: Vec<RecordBody> = (0..20)
                    .filter(|i| (i + round) % 3 == 0)
                    .map(|i| doc(&format!("pk-{i}"), "red"))
                    .collect();
                append(&s.shard, &format!("r-{round}"), batch).unwrap();
            }
        });
        // Resolve while the writer upserts the same keys.
        for _ in 0..20 {
            if w.step(&s.shard).unwrap() == VisibilityStep::Idle {
                break;
            }
        }
        writer.join().unwrap();
    });
    s.finish(&mut w);
    let v = s.shard.pin().manifest().visibility.clone();
    assert_eq!(v.completed_jobs, [3]);
    for (key, current) in puts(&s.shard) {
        if key.put_seq > cut {
            // Put after the cut: never the job's, so the current ones stay visible.
            if current {
                assert!(
                    visible(&s.shard, [key]).contains(&key),
                    "{key:?} put after the cut"
                );
            }
        } else {
            assert!(
                !visible(&s.shard, [key]).contains(&key),
                "{key:?} was live at the cut or dead"
            );
        }
    }
    for i in 0..20 {
        let pk = format!("pk-{i}");
        let got = s.shard.get(pk.as_bytes()).unwrap();
        // A key upserted after the cut is back; one never upserted is deleted.
        let upserted = (0..5).any(|round: u32| (i + round).is_multiple_of(3));
        assert_eq!(got.is_some(), upserted, "{pk}");
    }
}

#[test]
fn vector_and_hybrid_search_exclude_through_the_same_generation() {
    use thoth_engine::search::VectorQuery;
    use thoth_engine::vector::{VectorDefinition, VectorIndex};
    use thoth_format::{InlineVector, Metric};
    let s = setup();
    let docs: Vec<RecordBody> = (0..10u32)
        .map(|i| {
            RecordBody::Put(Put {
                pk: format!("pk-{i}").into_bytes(),
                vectors: vec![InlineVector::f32(DENSE, vec![i as f32, 0.0, 0.0, 0.0])],
                payload_encoding: PayloadEncoding::Cbor,
                payload: encode_payload(&[
                    (BODY, Value::Text("fox".into())),
                    (TAG, Value::Text(["red", "blue"][i as usize % 2].into())),
                ]),
            })
        })
        .collect();
    append(&s.shard, "a", docs).unwrap();
    s.index();
    s.submit(1, &red());
    let mut w = s.worker();
    s.finish(&mut w);
    let def = VectorDefinition {
        definition_id: 77,
        field_id: DENSE,
        dims: 4,
        metric: Metric::L2,
    };
    let index = VectorIndex::open(&s.shard, def, &s.h.config).unwrap();
    let view = s.shard.search_view();
    let nearest = index.search(&view, &[0.0; 4], 10).unwrap().hits;
    assert_eq!(nearest.len(), 5, "only the blue ones: {nearest:?}");
    let hybrid = Query {
        text: Some(thoth_engine::search::TextQuery {
            text: "fox".into(),
            fields: vec![thoth_engine::search::FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        }),
        vector: Some(VectorQuery {
            index,
            vector: vec![0.0; 4],
            nprobe: None,
        }),
        top_k: 10,
        ..Default::default()
    };
    let hits = s.searcher.search(&view, &hybrid).unwrap().hits;
    assert_eq!(hits.len(), 5);
    assert!(hits.iter().all(|h| view.is_current(h.doc_key).unwrap()));
}

#[test]
fn when_deleted_candidates_dominate_search_probes_on_or_says_it_is_incomplete() {
    use thoth_engine::search::{FieldBoost, TextQuery, VectorQuery};
    use thoth_engine::vector::{VectorDefinition, VectorIndex};
    use thoth_format::{InlineVector, Metric};
    let mut c = config();
    c.vector.ivf_list_count = 4;
    c.vector.max_ivf_lists = 4;
    c.vector.nprobe = 1;
    c.vector.training_sample_vectors = 4096;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    let s = Setup { h, shard, searcher };
    // Four tight clusters of 20; cluster 0 is mostly red, the rest blue.
    let docs: Vec<RecordBody> = (0..80u32)
        .map(|i| {
            let (cluster, j) = (i / 20, i % 20);
            let base = cluster as f32 * 100.0;
            let tag = if cluster == 0 && j >= 3 {
                "red"
            } else {
                "blue"
            };
            RecordBody::Put(Put {
                pk: format!("pk-{i}").into_bytes(),
                vectors: vec![InlineVector::f32(
                    DENSE,
                    vec![base + j as f32 * 0.01, base, 0.0, 0.0],
                )],
                payload_encoding: PayloadEncoding::Cbor,
                payload: encode_payload(&[
                    (BODY, Value::Text("fox".into())),
                    (TAG, Value::Text(tag.into())),
                ]),
            })
        })
        .collect();
    append(&s.shard, "a", docs).unwrap();
    s.index();
    let def = VectorDefinition {
        definition_id: 77,
        field_id: DENSE,
        dims: 4,
        metric: Metric::L2,
    };
    let index = VectorIndex::open(&s.shard, def, &s.h.config).unwrap();
    let vq = |k| Query {
        vector: Some(VectorQuery {
            index: index.clone(),
            vector: vec![0.0; 4],
            nprobe: None,
        }),
        top_k: k,
        ..Default::default()
    };
    // Exact segments, a filter keeping 3 of cluster 0's 20 nearest: the filter is pushed down
    // (V7), so the search reaches the next cluster's blues without widening and is complete.
    let blue = Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("blue".into()),
    };
    let filtered = Query {
        filter: Some(blue),
        ..vq(5)
    };
    let r = s
        .searcher
        .search(&s.shard.search_view(), &filtered)
        .unwrap();
    assert_eq!((r.hits.len(), r.incomplete), (5, false));
    // Delete cluster 0's red documents (17 of its 20) and index the deletes.
    s.submit(1, &red());
    let mut w = s.worker();
    s.finish(&mut w);
    // BM25 visits every candidate: fewer hits than asked is everything, never incomplete.
    let fox = Query {
        text: Some(TextQuery {
            text: "fox".into(),
            fields: vec![FieldBoost {
                field_id: BODY,
                boost: 1.0,
            }],
        }),
        top_k: 1000,
        ..Default::default()
    };
    let r = s.searcher.search(&s.shard.search_view(), &fox).unwrap();
    assert_eq!(r.hits.len(), 63);
    assert!(!r.incomplete);
    // IVF with one probed list: cluster 0's list now holds 3 live documents.
    let cb = index
        .train(
            &s.shard,
            &thoth_engine::derived::IndexBuildPool::new(&s.h.config),
        )
        .unwrap();
    index.install(&s.shard, cb).unwrap();
    let mut d = thoth_engine::derived::Deriver::new(
        &s.shard,
        thoth_engine::derived::IndexBuildPool::new(&s.h.config),
        vec![Arc::new(index.clone())],
        s.h.config.clone(),
    )
    .unwrap();
    while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
    let r = s.searcher.search(&s.shard.search_view(), &vq(5)).unwrap();
    assert!(
        r.hits.len() == 5 || r.incomplete,
        "fewer than k is flagged: {} hits, incomplete {}",
        r.hits.len(),
        r.incomplete
    );
    assert!(r
        .hits
        .iter()
        .all(|h| s.shard.search_view().is_current(h.doc_key).unwrap()));
}

#[test]
fn coverage_between_two_upserts_of_one_step_excludes_exactly_the_covered_ones_predecessor() {
    coverage_between_two_upserts(config().memory.query_bytes);
}

/// Review M8: no run fits a 1-byte exclusion cache, so every key reads the run files instead
/// (`Excluded::TooLarge`), and each view answers as the cached ones above.
#[test]
fn runs_too_large_for_the_exclusion_cache_exclude_the_same_keys() {
    coverage_between_two_upserts(1);
}

fn coverage_between_two_upserts(query_bytes: u64) {
    let mut c = config();
    c.visibility.step_records = 100;
    c.memory.query_bytes = query_bytes;
    let h = harness_with(c);
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    let key = |seq| DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: seq,
    };
    let old = append(
        &t.shard,
        "old",
        vec![doc("pk-a", "red"), doc("pk-b", "red"), doc("pk-c", "red")],
    )
    .unwrap();
    t.index();
    let new_a = append(&t.shard, "new-a", vec![doc("pk-a", "blue")]).unwrap();
    // Sealed, so the Segments can reach pk-a's upsert and not pk-b's.
    seal_now(&t.h, &t.shard);
    // pk-c's delete adds a direct run next to the deferred one.
    let new_b = append(&t.shard, "new-b", vec![doc("pk-b", "blue"), delete("pk-c")]).unwrap();
    let mut w = t.worker();
    // One step consumes both upserts while no Segment covers either: one deferred run.
    run(&mut w, &t.shard);
    assert_eq!(t.shard.pin().manifest().visibility.deferred.len(), 1);
    // A batch's Puts follow its opening marker.
    let (a0, b0) = (key(old.first_seq + 1), key(old.first_seq + 2));
    let (a1, b1) = (key(new_a.first_seq + 1), key(new_b.first_seq + 1));
    let mut all = t.search_all();
    all.sort();
    assert_eq!(
        all,
        [a0, b0],
        "upserts no Segment covers keep the old Revisions"
    );
    let mut d = deriver_for(&t.h, &t.shard, &t.searcher);
    while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
    let coverage = t.shard.pin().manifest().segment_coverage();
    assert!((a1.put_seq..b1.put_seq).contains(&coverage), "{coverage}");
    // pk-a's new Revision is indexed, so its old one is out; pk-b keeps its old one. No step
    // ran since: the view alone decides, and each key shows once.
    let mut all = t.search_all();
    all.sort();
    assert_eq!(all, [b0, a1]);
    t.index();
    let mut all = t.search_all();
    all.sort();
    assert_eq!(all, [a1, b1]);
}

/// thoth-ng-rgp: a derived rollback that uncovers an activated upsert's new Revision. pk-a's
/// old Revision must show until the rebuild indexes its successor, never next to it; pk-b
/// (deleted by id) and pk-c (upserted, then deleted by id) never show.
#[test]
fn a_rollback_below_an_activated_upsert_shows_the_old_revision_until_the_rebuild() {
    let t = setup();
    let key = |seq| DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: seq,
    };
    let old = append(
        &t.shard,
        "old",
        vec![doc("pk-a", "red"), doc("pk-b", "red"), doc("pk-c", "red")],
    )
    .unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    let new = append(
        &t.shard,
        "new",
        vec![doc("pk-a", "blue"), doc("pk-c", "blue")],
    )
    .unwrap();
    run(&mut w, &t.shard);
    assert_eq!(t.shard.pin().manifest().visibility.deferred.len(), 1);
    t.index();
    assert!(run(&mut w, &t.shard).contains(&VisibilityStep::Activated));
    append(&t.shard, "del", vec![delete("pk-b"), delete("pk-c")]).unwrap();
    run(&mut w, &t.shard);
    drop(w);
    let (a0, a1) = (key(old.first_seq + 1), key(new.first_seq + 1));
    assert_eq!(t.search_all(), [a1]);
    // Lose the Rowset of the Segment holding the upserts: the rollback uncovers them.
    let m = t.shard.pin().manifest().clone();
    assert!(m.visibility.deferred.is_empty(), "activated");
    let lost = m
        .segments
        .iter()
        .find(|s| (s.first_seq..=s.last_seq).contains(&a1.put_seq))
        .unwrap();
    assert!(
        lost.first_seq > a0.put_seq,
        "the old Revisions' Segment stays"
    );
    std::fs::remove_file(
        t.h.root
            .join(thoth_engine::manifest::rowset_path(lost.rowset_id)),
    )
    .unwrap();
    let mut d = deriver_for(&t.h, &t.shard, &t.searcher);
    assert_eq!(
        t.shard.pin().manifest().segment_coverage(),
        lost.first_seq - 1
    );
    assert_eq!(t.search_all(), [a0], "the old Revision shows, once");
    // A restarted worker leaves it so; the rebuild swaps it for the new one.
    run(&mut t.worker(), &t.shard);
    assert_eq!(t.search_all(), [a0]);
    while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
    assert_eq!(t.search_all(), [a1]);
}

impl Setup {
    fn key(&self, pk: &str) -> DocKey {
        self.shard.get(pk.as_bytes()).unwrap().unwrap().doc_key
    }

    fn search_latest(&self) -> Vec<DocKey> {
        let q = Query {
            top_k: 1000,
            ..Default::default()
        };
        self.searcher
            .search(&self.shard.search_view_latest(), &q)
            .unwrap()
            .hits
            .iter()
            .map(|h| h.doc_key)
            .collect()
    }
}

#[test]
fn a_delete_by_id_after_an_upsert_no_segment_covers_hides_every_revision_at_once() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "red")]).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    let a1 = t.key("pk-a");
    assert!(t.search_all().contains(&a1));
    // In one step, and across steps: A2 uncovered defers A1; deleting the key excludes both.
    append(
        &t.shard,
        "b",
        vec![doc("pk-a", "blue"), doc("pk-a", "green")],
    )
    .unwrap();
    run(&mut w, &t.shard);
    append(&t.shard, "c", vec![delete("pk-a")]).unwrap();
    run(&mut w, &t.shard);
    assert!(t.shard.get(b"pk-a").unwrap().is_none());
    assert!(!t.search_latest().contains(&a1));
    assert!(
        !t.search_all().contains(&a1),
        "a deleted key shows its old Revision in a Snapshot search"
    );
    // A reopened worker replays nothing new and keeps it so; indexing changes nothing.
    let mut w = t.worker();
    run(&mut w, &t.shard);
    t.finish(&mut w);
    assert_eq!(t.search_all(), [t.key("pk-b")]);
}

#[test]
fn a_job_match_upserted_after_the_cut_is_excluded_once_the_job_completes() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    let a1 = t.key("pk-a");
    t.submit(9, &red());
    append(&t.shard, "b", vec![doc("pk-a", "blue")]).unwrap();
    run(&mut w, &t.shard);
    assert_eq!(t.shard.pin().manifest().visibility.completed_jobs, [9]);
    let a2 = t.key("pk-a");
    let all = t.search_all();
    assert!(
        !all.contains(&a1),
        "the job's match, red and live at its cut, shows after the job completed: {all:?}"
    );
    t.index();
    run(&mut w, &t.shard);
    let mut all = t.search_all();
    all.sort();
    let mut want = [a2, t.key("pk-b")];
    want.sort();
    assert_eq!(all, want, "the re-put after the cut is not the job's");
}

#[test]
fn payload_resolution_never_passes_the_cut() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    t.index();
    let mut w = VisibilityWorker::new(&t.shard, None, t.h.config.clone()).unwrap();
    run(&mut w, &t.shard);
    t.submit(3, &red());
    append(&t.shard, "b", vec![doc("pk-b", "red")]).unwrap();
    run(&mut w, &t.shard);
    assert_eq!(t.shard.pin().manifest().visibility.completed_jobs, [3]);
    assert!(
        t.shard.get(b"pk-a").unwrap().is_none(),
        "pk-a was the job's"
    );
    assert!(
        t.shard.get(b"pk-b").unwrap().is_some(),
        "pk-b was put after the cut"
    );
    t.index();
    run(&mut w, &t.shard);
    assert_eq!(t.search_all(), [t.key("pk-b")], "pk-b shows once indexed");
}

/// Review D3: compaction keeps every Put the visibility worker has not durably consumed, so a
/// lagging worker, or one replaying after a crash, still reads each Put it must exclude.
#[test]
fn compaction_never_drops_puts_the_visibility_worker_has_not_durably_consumed() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "red")]).unwrap();
    t.index();
    let a1 = t.key("pk-a");
    // A2 kills A1 and the PK directory durably says so, but the worker has consumed neither.
    append(&t.shard, "b", vec![doc("pk-a", "blue")]).unwrap();
    t.index();
    t.shard.flush_pk_directory().unwrap();
    let a2 = t.key("pk-a");
    let packs: Vec<u64> = t.shard.packs().iter().map(|p| p.pack_id).collect();
    assert!(
        matches!(
            t.shard.compact_packs(&packs),
            Err(LogError::CompactionRefused(_))
        ),
        "A1 is dead by the PK directory, but the worker has yet to read it"
    );
    let mut w = t.worker();
    t.finish(&mut w);
    let want = BTreeSet::from([a2, t.key("pk-b")]);
    assert_eq!(t.search_all().into_iter().collect::<BTreeSet<_>>(), want);
    assert!(!visible(&t.shard, [a1]).contains(&a1));
    // Consumed durably: now compaction may drop A1, and nothing changes.
    t.shard.compact_packs(&packs).unwrap();
    assert_eq!(t.search_all().into_iter().collect::<BTreeSet<_>>(), want);
}

fn tagged(tag: &str) -> Filter {
    Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text(tag.into()),
    }
}

/// Review M3: client Batches cannot take the engine's Op id prefix, so a client Op id named
/// like a job's append neither dedupes onto it nor stalls the job.
#[test]
fn client_batches_may_not_take_the_engines_op_id_prefix() {
    let t = setup();
    let reserved = [RESERVED_OP_ID_PREFIX, b"delete-job-1"].concat();
    assert!(matches!(
        block_on(t.shard.append_batch(reserved, vec![doc("pk-a", "red")])),
        Err(AppendError::ReservedOpId)
    ));
    append(&t.shard, "delete-job-1", vec![doc("pk-a", "red")]).unwrap();
    append(&t.shard, "delete-job-1-done", vec![doc("pk-b", "blue")]).unwrap();
    t.submit(1, &red());
    let mut w = t.worker();
    t.finish(&mut w);
    assert_eq!(t.search_all(), [t.key("pk-b")]);
}

/// Review notes/41 #5: Delete job records are the engine's. A client Batch carrying one is
/// refused whatever its Op id, so it can neither delete arbitrary DocKeys, complete a job, nor
/// set a snapshot cut past its own Seq; nothing of it reaches the log.
#[test]
fn client_batches_may_not_append_delete_job_records() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    let a = t.key("pk-a");
    let committed = t.shard.committed_seq();
    for (what, record) in [
        (
            "DeleteByFilter",
            RecordBody::DeleteByFilter(DeleteByFilter {
                job_id: 1,
                snapshot_cut: u64::MAX,
                schema: vec![0x81, 0x01],
                predicate: vec![],
            }),
        ),
        (
            "DeleteDocKeys",
            RecordBody::DeleteDocKeys(DeleteDocKeys {
                job_id: 1,
                chunk_id: 0,
                doc_keys: vec![a],
                pks: vec![b"pk-a".to_vec()],
                live_count: None,
            }),
        ),
        (
            "DeleteJobDone",
            RecordBody::DeleteJobDone(DeleteJobDone {
                job_id: 1,
                resolved_count: 1,
                outcome_digest: [0; 32],
            }),
        ),
    ] {
        let r = append(&t.shard, what, vec![doc("pk-b", "blue"), record]);
        assert!(matches!(r, Err(AppendError::EngineRecord)), "{what}: {r:?}");
    }
    assert_eq!(t.shard.committed_seq(), committed);
    assert_eq!(t.key("pk-a"), a);
}

/// Appends `record` under a reserved Op id, as only the engine can: a test-only door.
fn forge(shard: &Shard, name: &str, record: RecordBody) {
    let op = [RESERVED_OP_ID_PREFIX, name.as_bytes()].concat();
    block_on(shard.append_batch_unvalidated(op, vec![record])).unwrap();
}

fn chunk(job_id: u64, chunk_id: u32, key: DocKey, pk: &str) -> RecordBody {
    RecordBody::DeleteDocKeys(DeleteDocKeys {
        job_id,
        chunk_id,
        doc_keys: vec![key],
        pks: vec![pk.as_bytes().to_vec()],
        live_count: None,
    })
}

/// Review M1 (V5): a chunk whose id is not the job's next, a repeat or one out of order, adds
/// nothing to the job.
#[test]
fn a_chunk_out_of_order_adds_nothing_to_its_job() {
    let t = setup();
    // Four red: a first chunk of three, before the last one goes with the Done.
    let docs = ["pk-a", "pk-c", "pk-d", "pk-e"].map(|pk| doc(pk, "red"));
    append(&t.shard, "a", [&docs[..], &[doc("pk-b", "blue")]].concat()).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    let b = t.key("pk-b");
    t.submit(1, &red());
    while !matches!(
        w.step(&t.shard).unwrap(),
        VisibilityStep::Resolved { job_id: 1, .. }
    ) {}
    forge(&t.shard, "again", chunk(1, 0, b, "pk-b"));
    forge(&t.shard, "ahead", chunk(1, 5, b, "pk-b"));
    t.finish(&mut w);
    assert_eq!(t.shard.pin().manifest().visibility.completed_jobs, [1]);
    assert_eq!(t.search_all(), [b], "only pk-a was the job's");
}

/// Review M1 (V6): a chunk the step consumes after its job's `DeleteJobDone` adds nothing,
/// even with the next chunk id.
#[test]
fn a_chunk_after_its_jobs_done_in_one_step_adds_nothing() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    let b = t.key("pk-b");
    t.submit(1, &red());
    let keys = loop {
        if let VisibilityStep::Resolving { job_id: 1, keys } = w.step(&t.shard).unwrap() {
            break keys;
        }
    };
    // The Done's Batch carries the job's last chunk: the forged one takes the id after it.
    let next = t.shard.pin().manifest().visibility.pending_jobs[0].chunks + u32::from(keys > 0);
    assert_eq!(next, 1);
    forge(&t.shard, "late", chunk(1, next, b, "pk-b"));
    // The Done and the chunk fit one step.
    let committed = t.shard.committed_seq();
    assert_eq!(
        w.step(&t.shard).unwrap(),
        VisibilityStep::Applied { through: committed }
    );
    t.finish(&mut w);
    assert_eq!(t.shard.pin().manifest().visibility.completed_jobs, [1]);
    assert_eq!(t.search_all(), [b], "only pk-a was the job's");
}

/// Review notes/41 #4: a job whose resolution fails for another reason than decoding (here a
/// failed read) is not aborted: the step fails, the job stays pending, and a later step
/// resolves it. An abort would turn a passing I/O error into a delete that never happens.
#[test]
fn a_job_whose_resolution_fails_stays_pending_and_completes_on_a_later_step() {
    use thoth_engine::fs::{FaultFs, OpKind};
    let h = harness_with(config());
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = h.open(fault.clone());
    append(&shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    seal_now(&h, &shard);
    block_on(submit_delete_job(&shard, &h.config, 1, &red())).unwrap();
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    while shard.pin().manifest().derived_checkpoints.visibility_seq < shard.committed_seq() {
        w.step(&shard).unwrap();
    }
    fault.fail_at(OpKind::ReadAt, fault.op_count(OpKind::ReadAt) + 1);
    assert!(w.step(&shard).is_err());
    let v = shard.pin().manifest().visibility.clone();
    assert_eq!(v.pending_jobs.len(), 1);
    assert!(v.completed_jobs.is_empty());
    run(&mut w, &shard);
    let v = shard.pin().manifest().visibility.clone();
    assert_eq!((v.completed_jobs, v.aborted_jobs), (vec![1], vec![]));
    assert!(shard.get(b"pk-a").unwrap().is_none());
    assert!(shard.get(b"pk-b").unwrap().is_some());
}

/// Review M6: `completed_jobs` keeps every job id a Shard ran, in every manifest, at most 9
/// CBOR bytes each (VG1).
#[test]
fn each_completed_job_costs_the_manifest_at_most_nine_bytes() {
    let size = |n: u64| {
        let v = thoth_engine::manifest::VisibilityState {
            completed_jobs: (0..n).map(|i| u64::MAX - i).collect(),
            ..Default::default()
        };
        let mut out = Vec::new();
        ciborium::into_writer(&v, &mut out).unwrap();
        out.len()
    };
    // Plus the array's own length prefix, which grows by up to 8 bytes.
    assert!(size(10_000) - size(0) <= 9 * 10_000 + 8);
    // And its count and finish time, at most 28 bytes with its id.
    let finished = |n: u64| {
        let v = thoth_engine::manifest::VisibilityState {
            finished_jobs: (0..n)
                .map(|i| FinishedJob {
                    job_id: u64::MAX - i,
                    resolved: u64::MAX,
                    finished_at_ms: u64::MAX,
                })
                .collect(),
            ..Default::default()
        };
        let mut out = Vec::new();
        ciborium::into_writer(&v, &mut out).unwrap();
        out.len()
    };
    assert!(finished(10_000) - finished(0) <= 28 * 10_000 + 8);
}

/// Review M2: the cut is the Seq just before the command, so a retry after other commits is
/// the same Batch and returns the first Ack; another filter under the job id is a conflict.
#[test]
fn a_delete_job_retried_after_other_commits_returns_its_first_ack() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    let submit = |f: &Filter| block_on(submit_delete_job(&t.shard, &t.h.config, 7, f));
    let first = submit(&red()).unwrap();
    append(&t.shard, "b", vec![doc("pk-b", "red")]).unwrap();
    assert_eq!(submit(&red()).unwrap(), first);
    assert!(submit(&tagged("blue")).is_err());
    let mut w = t.worker();
    t.finish(&mut w);
    assert_eq!(
        t.search_all(),
        [t.key("pk-b")],
        "pk-b came after the command"
    );
}

/// A job the worker has not consumed is in no manifest list, but the Operation directory knows
/// it until its Op id passes retention; an unknown job id is in neither.
#[test]
fn a_submitted_job_not_yet_consumed_is_found_in_the_operation_directory() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    t.submit(7, &red());
    let v = t.shard.pin().manifest().visibility.clone();
    assert!(v.pending_jobs.is_empty() && v.completed_jobs.is_empty());
    assert!(delete_job_submitted(&t.shard, 7).unwrap());
    assert!(!delete_job_submitted(&t.shard, 8).unwrap());
    t.h.clock.advance(t.h.config.log.op_id_retention);
    assert!(!delete_job_submitted(&t.shard, 7).unwrap());
}

/// A finished job keeps its count and the commit time of its `DeleteJobDone`'s Batch, read from
/// the log: a reopened Shard that consumes it later, at another clock, records the same time.
/// One record a step, so the step taking the `DeleteJobDone` ends before its BatchCommit.
#[test]
fn a_finished_job_keeps_its_count_and_the_logged_finish_time_across_reopens() {
    let mut config = config();
    config.visibility.step_records = 1;
    config.validate().unwrap();
    let open = |h: Harness| {
        let shard = h.open_real();
        let searcher = Arc::new(searcher(&h, &shard));
        Setup { h, shard, searcher }
    };
    let t = open(harness_with(config));
    let docs = ["red", "red", "blue", "red"].iter().enumerate();
    let docs = docs.map(|(i, c)| doc(&format!("pk-{i}"), c)).collect();
    append(&t.shard, "a", docs).unwrap();
    t.submit(7, &red());
    let finished_at = 1_700_000_005_000;
    t.h.clock.set(finished_at);
    let mut w = t.worker();
    while !matches!(w.step(&t.shard).unwrap(), VisibilityStep::Resolving { .. }) {}
    let status = |t: &Setup| t.shard.pin().manifest().visibility.delete_job(7);
    assert_eq!(status(&t).unwrap().state, DeleteJobState::Pending);
    drop(w);
    let Setup { h, shard, .. } = t;
    drop(shard);
    h.clock.set(finished_at + 60_000);
    let t = open(h);
    t.finish(&mut t.worker());
    let done = DeleteJobStatus {
        state: DeleteJobState::Completed,
        resolved: Some(3),
        finished_at_ms: Some(finished_at),
    };
    assert_eq!(status(&t), Some(done));
    let v = t.shard.pin().manifest().visibility.clone();
    let finished = FinishedJob {
        job_id: 7,
        resolved: 3,
        finished_at_ms: finished_at,
    };
    assert_eq!(v.finished_jobs, [finished]);
    let t = rebuilt(t);
    assert_eq!(status(&t), Some(done));
    assert_eq!(t.shard.pin().manifest().visibility.delete_job(8), None);
}

/// A manifest written before finished jobs kept a count and a time still opens: its jobs read
/// completed with neither.
#[test]
fn a_manifest_without_finished_jobs_reads_completed_jobs_without_count_or_time() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    t.submit(7, &red());
    t.finish(&mut t.worker());
    let Setup { h, shard, .. } = t;
    drop(shard);
    let current = std::fs::read_to_string(h.root.join("CURRENT")).unwrap();
    let path = h.root.join(current.trim());
    let file = std::fs::read(&path).unwrap();
    let mut body: Value = ciborium::from_reader(&file[16..]).unwrap();
    let visibility = body
        .as_map_mut()
        .unwrap()
        .iter_mut()
        .find(|(k, _)| k.as_text() == Some("visibility"))
        .unwrap()
        .1
        .as_map_mut()
        .unwrap();
    let before = visibility.len();
    visibility.retain(|(k, _)| k.as_text() != Some("finished_jobs"));
    assert_eq!(visibility.len(), before - 1);
    let mut encoded = Vec::new();
    ciborium::into_writer(&body, &mut encoded).unwrap();
    let len = (encoded.len() as u32).to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len), &encoded);
    let mut out = file[..8].to_vec();
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&encoded);
    std::fs::write(&path, out).unwrap();
    let shard = h.open_real();
    let v = shard.pin().manifest().visibility.clone();
    assert!(v.finished_jobs.is_empty());
    let old = DeleteJobStatus {
        state: DeleteJobState::Completed,
        resolved: None,
        finished_at_ms: None,
    };
    assert_eq!(v.delete_job(7), Some(old));
}

/// The delete-everything filter is an empty `and`: the codec takes it under the tightest
/// limits, and a job with it deletes every Revision live at its cut, indexed or not, and none
/// put after.
#[test]
fn a_delete_job_with_an_empty_and_deletes_every_live_document_and_keeps_later_ones() {
    let t = setup();
    let all = Filter::And(vec![]);
    assert_eq!(decode_filter(&encode_filter(&all), 1, 0), Ok(all.clone()));
    let docs = (0..6).map(|i| doc(&format!("pk-{i}"), ["red", "blue"][i % 2]));
    append(&t.shard, "a", docs.collect()).unwrap();
    append(&t.shard, "b", vec![doc("pk-1", "green"), delete("pk-2")]).unwrap();
    t.index();
    // An unindexed tail, resolved from the payloads.
    append(&t.shard, "c", vec![doc("pk-6", "red"), doc("pk-7", "")]).unwrap();
    t.submit(9, &all);
    append(&t.shard, "d", vec![doc("pk-8", "red"), doc("pk-0", "blue")]).unwrap();
    t.finish(&mut t.worker());
    let v = t.shard.pin().manifest().visibility.clone();
    // The documents live at the cut, pk-0 (superseded after it) included; not pk-1's
    // superseded nor pk-2's deleted Revision, which the job excludes too.
    assert_eq!(v.delete_job(9).unwrap().resolved, Some(7));
    for i in 1..8 {
        let pk = format!("pk-{i}");
        assert!(t.shard.get(pk.as_bytes()).unwrap().is_none(), "{pk}");
    }
    let mut kept = t.search_all();
    kept.sort();
    let mut later = vec![t.key("pk-8"), t.key("pk-0")];
    later.sort();
    assert_eq!(kept, later);
}

/// A job counts the documents it deletes: those whose Revision live at its cut matches, each
/// once however many of its Revisions match; not one deleted by id or by an earlier job, nor
/// one whose matching Revision a non-matching one superseded, before the cut; one superseded or
/// deleted after the cut, yes. So far as at the end: across chunks, a `vis` apply lost after
/// its publish (the replay notes the kills past the cut) and a reopen mid-job.
#[test]
fn a_delete_jobs_count_is_the_documents_live_and_matching_at_its_cut() {
    use thoth_engine::fs::FaultFs;
    let mut config = config();
    // One apply step takes the job's command and every mutation after its cut.
    config.visibility.step_records = 64;
    config.validate().unwrap();
    let h = harness_with(config);
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = h.open(fault.clone());
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    append(&t.shard, "a", vec![doc("pk-x", "red"), doc("pk-y", "red")]).unwrap();
    let x = t.key("pk-x");
    t.submit(1, &red());
    t.finish(&mut t.worker());
    let reds = ["pk-a", "pk-b", "pk-c", "pk-d", "pk-f", "pk-g"];
    let docs = reds.iter().map(|pk| doc(pk, "red"));
    append(&t.shard, "b", docs.chain([doc("pk-e", "blue")]).collect()).unwrap();
    let docs = vec![doc("pk-a", "red"), delete("pk-b"), doc("pk-c", "blue")];
    append(&t.shard, "c", docs).unwrap();
    t.index();
    // An unindexed tail, resolved from the payloads.
    append(&t.shard, "d", vec![doc("pk-a", "red"), doc("pk-h", "red")]).unwrap();
    let live = ["pk-a", "pk-d", "pk-f", "pk-g", "pk-h"].map(|pk| t.key(pk));
    t.submit(2, &red());
    // After the cut: pk-x's job-deleted Revision is killed again, by a re-put.
    let docs = vec![doc("pk-d", "blue"), delete("pk-f"), doc("pk-x", "red")];
    append(&t.shard, "e", docs).unwrap();
    let point = "visibility.published";
    fault.fail_crash_point_at(point, fault.crash_point_hits(point) + 1);
    let mut w = t.worker();
    assert!((0..8).any(|_| w.step(&t.shard).is_err()));
    let job = |t: &Setup| t.shard.pin().manifest().visibility.pending_jobs[0].clone();
    while job(&t).chunks < 2 {
        w.step(&t.shard).unwrap();
    }
    let so_far = |t: &Setup| {
        let job = job(t);
        let n = live.iter().filter(|k| Some(k.put_seq) <= job.last_put_seq);
        (job.resolved, n.count() as u64)
    };
    let (resolved, expected) = so_far(&t);
    assert_eq!(resolved, expected);
    assert!(0 < resolved && resolved < 5, "{resolved}");
    let status = |t: &Setup| t.shard.pin().manifest().visibility.delete_job(2).unwrap();
    assert_eq!(status(&t).resolved, Some(resolved));
    drop(w);
    let Setup { h, shard, .. } = t;
    drop(shard);
    let shard = h.open_real();
    let searcher = Arc::new(common::search::searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    assert_eq!(so_far(&t), (resolved, expected));
    t.finish(&mut t.worker());
    assert_eq!(status(&t).resolved, Some(5));
    let v = t.shard.pin().manifest().visibility.clone();
    assert_eq!(v.delete_job(1).unwrap().resolved, Some(2));
    // The chunks still name every match at or below the cut, dead ones included.
    let chunks: Vec<DeleteDocKeys> = committed(&t.shard)
        .into_iter()
        .flat_map(|b| b.mutations)
        .filter_map(|r| match r {
            RecordBody::DeleteDocKeys(c) if c.job_id == 2 => Some(c),
            _ => None,
        })
        .collect();
    let keys: Vec<DocKey> = chunks.iter().flat_map(|c| c.doc_keys.clone()).collect();
    assert_eq!(keys.len(), 11, "{keys:?}");
    assert!(keys.contains(&x) && live.iter().all(|k| keys.contains(k)));
    let counts = chunks.iter().map(|c| u64::from(c.live_count.unwrap()));
    assert_eq!(counts.sum::<u64>(), 5);
    for pk in ["pk-a", "pk-g", "pk-h", "pk-f"] {
        assert!(t.shard.get(pk.as_bytes()).unwrap().is_none(), "{pk}");
    }
    for pk in ["pk-c", "pk-d", "pk-e", "pk-x"] {
        assert!(t.shard.get(pk.as_bytes()).unwrap().is_some(), "{pk}");
    }
}

/// Review M4: a job whose predicate the worker can no longer read is aborted, never resolved
/// and never blocking: the jobs after it run.
#[test]
fn a_job_whose_predicate_no_longer_decodes_aborts_and_the_next_job_runs() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    t.submit(1, &Filter::Or(vec![red(), tagged("blue")]));
    t.submit(2, &red());
    let mut tight = t.h.config.clone();
    tight.text_index.max_filter_leaves = 1;
    tight.validate().unwrap();
    let mut w = VisibilityWorker::new(&t.shard, Some(Arc::clone(&t.searcher)), tight).unwrap();
    let steps = t.finish(&mut w);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, VisibilityStep::Aborted { job_id: 1, .. })),
        "{steps:?}"
    );
    assert_eq!(t.search_all(), [t.key("pk-b")], "job 1 deleted nothing");
    let v = t.shard.pin().manifest().visibility.clone();
    let aborted = v.delete_job(1).unwrap();
    assert_eq!(
        (aborted.state, aborted.resolved),
        (DeleteJobState::Aborted, None)
    );
    assert!(aborted.finished_at_ms.is_some());
    assert_eq!((v.completed_jobs, v.aborted_jobs), (vec![1, 2], vec![1]));
}

/// pk-a X1 (red) is consumed; a Delete job on red is submitted, then X2 (blue) supersedes X1,
/// sealed and unindexed. With `consumed` the worker consumes the job and X2 before the
/// compaction, else the compaction runs first. The worker has no Searcher, so the job resolves
/// from the payloads: X1's Put must survive the compaction for the job to find it.
fn job_match_across_a_compaction(compact: bool, consumed: bool) -> (Vec<DocKey>, DocKey) {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    t.index();
    let x1 = t.key("pk-a");
    let mut w = VisibilityWorker::new(&t.shard, None, t.h.config.clone()).unwrap();
    run(&mut w, &t.shard);
    t.submit(9, &red());
    append(&t.shard, "b", vec![doc("pk-a", "blue")]).unwrap();
    seal_now(&t.h, &t.shard);
    if consumed {
        // Consume the log, the job command included, but stop before resolving.
        let caught_up = |t: &Setup| {
            t.shard.committed_seq() <= t.shard.pin().manifest().derived_checkpoints.visibility_seq
        };
        while !caught_up(&t) {
            w.step(&t.shard).unwrap();
        }
        assert_eq!(t.shard.pin().manifest().visibility.pending_jobs.len(), 1);
    }
    if compact {
        t.shard.flush_pk_directory().unwrap();
        let first = t.shard.packs()[0].clone();
        assert!(first.last_seq >= x1.put_seq, "{first:?}");
        t.shard.compact_packs(&[first.pack_id]).unwrap();
    }
    run(&mut w, &t.shard);
    assert!(t.shard.pin().manifest().visibility.pending_jobs.is_empty());
    (t.search_all(), x1)
}

#[test]
fn a_delete_job_finds_its_match_without_a_compaction() {
    let (all, x1) = job_match_across_a_compaction(false, true);
    assert!(!all.contains(&x1), "{all:?}");
}

#[test]
fn compaction_keeps_a_put_a_pending_delete_job_resolves_from_the_payloads() {
    let (all, x1) = job_match_across_a_compaction(true, true);
    assert!(!all.contains(&x1), "the job's match shows: {all:?}");
}

#[test]
fn compaction_keeps_a_put_a_delete_job_not_yet_consumed_resolves_from_the_payloads() {
    let (all, x1) = job_match_across_a_compaction(true, false);
    assert!(!all.contains(&x1), "the job's match shows: {all:?}");
}

/// Every Put of the first Pack is dead by the PK directory but held for a pending Delete job, so
/// the dead-fraction trigger leaves the Pack alone (a run would drop nothing, and its output would
/// be picked again) until the job completes, in fewer Seqs than the Pack has Puts (ds2.59).
#[test]
fn the_dead_fraction_trigger_waits_for_a_pending_delete_job_holding_the_dead_puts() {
    let mut c = config();
    c.compaction.small_pack_count_trigger = 1000;
    // One step applies the job's command and "b": a job pending with log left resolves
    // between apply steps.
    c.visibility.step_records = 1000;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    let keys = 40;
    let docs = || (0..keys).map(|k| doc(&format!("pk-{k}"), "blue")).collect();
    append(&t.shard, "a", docs()).unwrap();
    t.index();
    let mut w = VisibilityWorker::new(&t.shard, None, t.h.config.clone()).unwrap();
    run(&mut w, &t.shard);
    t.submit(9, &red());
    append(&t.shard, "b", docs()).unwrap();
    // Indexed, so only the job holds the dead Puts (the Segments would too, CC2).
    t.index();
    while t.shard.committed_seq() > t.shard.pin().manifest().derived_checkpoints.visibility_seq {
        w.step(&t.shard).unwrap();
    }
    assert_eq!(t.shard.pin().manifest().visibility.pending_jobs.len(), 1);
    t.shard.flush_pk_directory().unwrap();
    assert_eq!(
        t.shard.compact().unwrap(),
        CompactionOutcome::Idle,
        "the first Pack is dead, but the job holds it"
    );
    let at = t.shard.committed_seq();
    run(&mut w, &t.shard);
    assert!(t.shard.pin().manifest().visibility.pending_jobs.is_empty());
    assert!(
        t.shard.committed_seq() - at < keys as u64 / 2,
        "the job's records alone would not re-estimate"
    );
    t.shard.flush_pk_directory().unwrap();
    match t.shard.compact().unwrap() {
        CompactionOutcome::Compacted(r) => {
            assert!(r.dead_puts > 0 && r.dead_puts == r.puts_in, "{r:?}")
        }
        other => panic!("the job no longer holds the first Pack: {other:?}"),
    }
}

/// A chain A1 -> A2 -> A3 of upserts, built across worker restarts (the chain round-trips
/// through `vis`), then a DeleteById hides every Revision at once (D1).
#[test]
fn a_delete_by_id_hides_a_chain_of_deferred_upserts_built_across_restarts() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "red")]).unwrap();
    t.index();
    let a1 = t.key("pk-a");
    let mut w = t.worker();
    run(&mut w, &t.shard);
    append(&t.shard, "b", vec![doc("pk-a", "red")]).unwrap();
    run(&mut w, &t.shard);
    t.index();
    run(&mut w, &t.shard);
    let a2 = t.key("pk-a");
    assert!(!t.search_all().contains(&a1) && t.search_all().contains(&a2));
    let mut w = t.worker();
    append(&t.shard, "c", vec![doc("pk-a", "red")]).unwrap();
    run(&mut w, &t.shard);
    assert!(
        t.search_all().contains(&a2),
        "still shown while its successor is uncovered"
    );
    append(&t.shard, "d", vec![delete("pk-a")]).unwrap();
    run(&mut w, &t.shard);
    assert_eq!(t.search_all(), [t.key("pk-b")]);
    t.index();
    run(&mut w, &t.shard);
    assert_eq!(t.search_all(), [t.key("pk-b")]);
}

/// With no `VisibilityWorker` of the caller's, the Shard's own one hides a delete from
/// Snapshot search, completes a Delete job, lets background compaction run and brings the lag
/// gauges back to zero (thoth-ng-api).
#[test]
fn the_shards_own_worker_hides_deletes_completes_jobs_and_lets_compaction_run() {
    use thoth_engine::log::metric_names;
    use thoth_engine::telemetry::Telemetry;
    let mut c = config();
    c.visibility.interval = std::time::Duration::from_millis(1);
    c.compaction.interval = std::time::Duration::from_millis(1);
    c.compaction.small_pack_count_trigger = 2;
    c.validate().unwrap();
    let h = harness_with(c);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    append(
        &t.shard,
        "a",
        vec![doc("pk-a", "red"), doc("pk-b", "blue"), doc("pk-c", "red")],
    )
    .unwrap();
    t.index();
    let b = t.key("pk-b");
    append(&t.shard, "b", vec![delete("pk-b")]).unwrap();
    eventually("the delete leaves Snapshot search", || {
        !t.search_all().contains(&b)
    });
    t.submit(1, &red());
    eventually("the Delete job completes", || {
        let v = t.shard.pin().manifest().visibility.clone();
        v.pending_jobs.is_empty() && v.completed_jobs.contains(&1)
    });
    assert_eq!(t.search_all(), [], "every red match deleted");
    assert!(t.shard.get(b"pk-a").unwrap().is_none());
    // Two Packs below the PK directory; the horizon follows the worker.
    t.index();
    t.shard.flush_pk_directory().unwrap();
    eventually("a background compaction", || {
        telemetry
            .snapshot()
            .counter(metric_names::COMPACTION_RUNS, &[])
            .is_some_and(|n| n >= 1)
    });
    let shard = IDENTITY.label();
    let lag = |name| {
        telemetry
            .snapshot()
            .gauge(name, &[("shard", shard.as_str())])
            .unwrap()
    };
    eventually("the lag gauges at zero", || {
        lag(metric_names::VISIBILITY_LAG) == 0.0 && lag(metric_names::COMPACTION_HORIZON_LAG) == 0.0
    });
}

/// Dropping a Shard interrupts its worker's Delete job mid-scan, without appending a partial
/// chunk: the drop does not wait for the scan, and the reopened Shard resumes the job from the
/// chunks it applied and deletes exactly its matches (z90). Pack reads are slowed while the job
/// resolves, so a scan the drop had to wait for would take about a second.
#[test]
fn dropping_a_shard_interrupts_a_resolving_delete_job_which_the_reopened_shard_completes() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let mut c = config();
    c.visibility.interval = std::time::Duration::from_millis(1);
    c.visibility.delete_chunk_keys = 150;
    c.validate().unwrap();
    let h = harness_with(c);
    let (slow, reads) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let open = || {
        let (slow, reads) = (Arc::clone(&slow), Arc::clone(&reads));
        h.open(Arc::new(HookedReads(
            ".pack",
            Arc::new(move || {
                if slow.load(Ordering::SeqCst) {
                    reads.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }),
        )))
    };
    let shard = open();
    // About 50 small Packs; every tenth key red, so each chunk scans half of them.
    let pk = |i: usize| format!("pk-{i}");
    for b in 0..30 {
        let docs = (b * 100..(b + 1) * 100)
            .map(|i| doc(&pk(i), if i % 10 == 0 { "red" } else { "blue" }))
            .collect();
        append(&shard, &format!("b{b}"), docs).unwrap();
    }
    seal_now(&h, &shard);
    let committed = shard.committed_seq();
    eventually("the worker catches up", || {
        shard.pin().manifest().derived_checkpoints.visibility_seq >= committed
    });
    slow.store(true, Ordering::SeqCst);
    block_on(submit_delete_job(&shard, &h.config, 1, &red())).unwrap();
    eventually("the job's first chunk applied", || {
        let v = shard.pin().manifest().visibility.clone();
        v.pending_jobs.first().is_some_and(|j| j.chunks == 1)
    });
    // Only the job's payload scan reads Packs: the second chunk's has started.
    let before = reads.load(Ordering::SeqCst);
    eventually("the second chunk's scan", || {
        reads.load(Ordering::SeqCst) > before
    });
    let committed = shard.committed_seq();
    let started = std::time::Instant::now();
    drop(shard);
    let took = started.elapsed();
    assert!(
        took < std::time::Duration::from_millis(500),
        "the drop waited {took:?} for the scan"
    );
    // Still slow: the reopened worker's own scan cannot have appended yet.
    let shard = open();
    assert_eq!(
        shard.committed_seq(),
        committed,
        "no partial chunk appended"
    );
    slow.store(false, Ordering::SeqCst);
    eventually("the Delete job completes", || {
        let v = shard.pin().manifest().visibility.clone();
        v.pending_jobs.is_empty() && v.completed_jobs.contains(&1)
    });
    for i in 0..3000 {
        let got = shard.get(pk(i).as_bytes()).unwrap();
        assert_eq!(got.is_none(), i % 10 == 0, "{}", pk(i));
    }
}

/// The Shard's own worker resolves a Delete job's indexed Segments through the filter indexes,
/// and the Seqs no Segment covers from the active log's payloads (ds2.44). Of the Packs it
/// reads only each match's Put, once, for its pk (ds2.39), never the payload scan's every Put.
#[test]
fn the_shards_own_worker_resolves_indexed_matches_without_reading_packs() {
    let mut c = config();
    c.visibility.interval = std::time::Duration::from_millis(1);
    c.validate().unwrap();
    let h = harness_with(c);
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    for b in 0..4 {
        let docs = (0..10)
            .map(|i| {
                doc(
                    &format!("pk-{b}-{i}"),
                    if i % 2 == 0 { "red" } else { "blue" },
                )
            })
            .collect();
        append(&t.shard, &format!("b{b}"), docs).unwrap();
    }
    t.index();
    let committed = t.shard.committed_seq();
    eventually("the worker consumes the log", || {
        t.shard.pin().manifest().derived_checkpoints.visibility_seq >= committed
    });
    // A red document no Segment covers yet.
    append(&t.shard, "tail", vec![doc("pk-tail", "red")]).unwrap();
    let pack_bytes: u64 = t.shard.packs().iter().map(|p| p.bytes).sum();
    let reads = fs.reads("pack");
    t.submit(1, &red());
    eventually("the Delete job completes", || {
        let v = t.shard.pin().manifest().visibility.clone();
        v.pending_jobs.is_empty() && v.completed_jobs.contains(&1)
    });
    // 20 red matches in the Packs: at most one block read each, through the block cache.
    assert!(
        fs.reads("pack") - reads <= 20,
        "the filter indexes answered for the Packs: {} reads of {pack_bytes} bytes",
        fs.reads("pack") - reads
    );
    assert!(
        t.shard.get(b"pk-tail").unwrap().is_none(),
        "the tail's match"
    );
    for b in 0..4 {
        for i in 0..10 {
            let got = t.shard.get(format!("pk-{b}-{i}").as_bytes()).unwrap();
            assert_eq!(got.is_none(), i % 2 == 0, "pk-{b}-{i}");
        }
    }
}

/// The lag gauges follow the committed log and the worker within a maintenance tick, with the
/// Shard's own worker off: committed minus `visibility_seq` and minus the horizon (VG9), which
/// counts the worker's applies only once a compaction run has synced them (VG3).
#[test]
fn the_lag_gauges_follow_commits_and_steps() {
    use thoth_engine::log::metric_names;
    use thoth_engine::telemetry::Telemetry;
    let h = harness_with(config());
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    let label = IDENTITY.label();
    let lag = |name| {
        telemetry
            .snapshot()
            .gauge(name, &[("shard", label.as_str())])
            .unwrap()
    };
    append(
        &shard,
        "a",
        (0..4).map(|i| doc(&format!("pk-{i}"), "red")).collect(),
    )
    .unwrap();
    let committed = shard.committed_seq() as f64;
    eventually("the writer's report", || {
        lag(metric_names::VISIBILITY_LAG) == committed
    });
    assert_eq!(lag(metric_names::COMPACTION_HORIZON_LAG), committed);
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    run(&mut w, &shard);
    eventually("the worker caught up", || {
        lag(metric_names::VISIBILITY_LAG) == 0.0
    });
    // The PK directory is not flushed yet: the horizon still lags.
    assert_eq!(lag(metric_names::COMPACTION_HORIZON_LAG), committed);
    shard.flush_pk_directory().unwrap();
    eventually("the writer's report of the flush", || {
        lag(metric_names::PK_DIRECTORY_LAG) == 0.0
    });
    // The worker's applies are journaled, not synced (5bq): they do not count yet.
    assert_eq!(lag(metric_names::COMPACTION_HORIZON_LAG), committed);
    // A compaction run syncs the journal before it reads the horizon (VG3).
    shard.compact().unwrap();
    eventually("the horizon caught up", || {
        lag(metric_names::COMPACTION_HORIZON_LAG) == 0.0
    });
    // On reopen, what `vis` reads back is not counted as synced until a compaction run.
    drop(shard);
    let shard = telemetry.in_scope(|| h.open_real());
    // One more commit, so the gauges come from the reopened writer: the worker and the PK
    // directory both trail it by that one Seq.
    append(&shard, "b", vec![doc("pk-new", "red")]).unwrap();
    let now = shard.committed_seq() as f64;
    eventually("the reopened writer's report", || {
        lag(metric_names::VISIBILITY_LAG) == now - committed
    });
    assert_eq!(lag(metric_names::COMPACTION_HORIZON_LAG), now);
    shard.compact().unwrap();
    eventually("the horizon caught up after the reopen", || {
        lag(metric_names::COMPACTION_HORIZON_LAG) == now - committed
    });
}

/// A caller's worker steps from its own thread while the Shard's runs, under ingest: they take
/// turns, so neither fails, and the generation excludes exactly the dead Revisions (VG9).
#[test]
fn a_callers_worker_and_the_shards_take_turns() {
    let mut c = config();
    c.visibility.interval = std::time::Duration::from_millis(1);
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = Arc::new(h.open_real());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let caller = {
        let (shard, stop, config) = (shard.clone(), stop.clone(), h.config.clone());
        std::thread::spawn(move || {
            let mut steps = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let mut w = VisibilityWorker::new(&shard, None, config.clone()).unwrap();
                for _ in 0..20 {
                    w.step(&shard).unwrap();
                    steps += 1;
                }
            }
            steps
        })
    };
    for i in 0..200 {
        let op = format!("op-{i}");
        let k = format!("pk-{}", i % 13);
        let body = if i % 5 == 4 {
            delete(&k)
        } else {
            doc(&k, "red")
        };
        append(&shard, &op, vec![body]).unwrap();
        if i % 50 == 49 {
            seal_now(&h, &shard);
        }
    }
    eventually("the workers catch up", || {
        shard.pin().manifest().derived_checkpoints.visibility_seq == shard.committed_seq()
    });
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(join_within(caller, "the caller's worker") > 0);
    // Index everything so deferred exclusions count, then let the Shard's worker activate them.
    seal_now(&h, &shard);
    let s = searcher(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    eventually("the deferred runs activate", || {
        let m = shard.pin().manifest().clone();
        m.visibility
            .deferred
            .iter()
            .all(|d| d.activate_at > m.segment_coverage())
    });
    let all = puts(&shard);
    let live: BTreeSet<DocKey> = all.iter().filter(|(_, c)| *c).map(|(k, _)| *k).collect();
    assert_eq!(visible(&shard, all.iter().map(|(k, _)| *k)), live);
}

/// A Shard whose filter definitions are indexed through four Batches, with `tails` red
/// documents sealed after them in a Pack each that no Segment covers yet, a Delete job on red
/// submitted, and Delete jobs waiting up to `index_wait` for the indexes.
fn lagging_index(index_wait: std::time::Duration, tails: usize) -> (Setup, Arc<ReadCountingFs>) {
    let mut c = config();
    c.visibility.index_wait = index_wait;
    c.validate().unwrap();
    let h = harness_with(c);
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    for b in 0..4 {
        let docs = (0..6)
            .map(|i| doc(&format!("pk-{b}-{i}"), ["red", "blue"][i % 2]))
            .collect();
        append(&t.shard, &format!("b{b}"), docs).unwrap();
    }
    t.index();
    for i in 0..tails {
        let pk = format!("pk-tail-{i}");
        append(&t.shard, &pk, vec![doc(&pk, "red")]).unwrap();
        seal_now(&t.h, &t.shard);
    }
    t.submit(1, &red());
    (t, fs)
}

fn deleted_every_red(t: &Setup) {
    for i in 0..3 {
        let pk = format!("pk-tail-{i}");
        assert!(t.shard.get(pk.as_bytes()).unwrap().is_none(), "{pk}");
    }
    for b in 0..4 {
        for i in 0..6 {
            let got = t.shard.get(format!("pk-{b}-{i}").as_bytes()).unwrap();
            assert_eq!(got.is_none(), i % 2 == 0, "pk-{b}-{i}");
        }
    }
}

/// While the Deriver lags, a Delete job whose filter the indexes answer resolves the covered
/// Segments, then waits for the rest instead of reading every unindexed Put's payload
/// (ds2.49); once the Segments cover its cut it completes from the indexes alone.
#[test]
fn a_delete_job_waits_for_the_indexes_instead_of_reading_unindexed_payloads() {
    let (t, fs) = lagging_index(std::time::Duration::from_secs(3600), 1);
    let packs = t.h.root.join("docs").join("segments");
    let mut w = t.worker();
    let submitted = t.shard.committed_seq();
    let consumed = |t: &Setup| t.shard.pin().manifest().derived_checkpoints.visibility_seq;
    while consumed(&t) < submitted {
        w.step(&t.shard).unwrap();
    }
    // The indexed matches' Puts are read for their pks (ds2.39); a payload read of the sealed
    // tail, which no Segment covers, would read the tail's Packs.
    let tail: Vec<std::path::PathBuf> = (t.shard.packs().iter())
        .filter(|p| p.first_seq > t.shard.pin().manifest().segment_coverage())
        .map(|p| packs.join(format!("doc-{:06}.pack", p.pack_id)))
        .collect();
    assert!(!tail.is_empty());
    let tail_read = |fs: &ReadCountingFs| tail.iter().map(|p| fs.bytes_read(p)).sum::<u64>();
    let read = tail_read(&fs);
    let mut steps = Vec::new();
    while !matches!(steps.last(), Some(VisibilityStep::Waiting { .. })) {
        steps.push(w.step(&t.shard).unwrap());
        assert!(steps.len() < 100, "{steps:?}");
    }
    assert_eq!(
        tail_read(&fs),
        read,
        "no payload read while waiting: {steps:?}"
    );
    assert_eq!(t.shard.pin().manifest().visibility.pending_jobs.len(), 1);
    assert_eq!(
        w.step(&t.shard).unwrap(),
        VisibilityStep::Waiting { job_id: 1 }
    );
    t.index();
    run(&mut w, &t.shard);
    assert!(t
        .shard
        .pin()
        .manifest()
        .visibility
        .completed_jobs
        .contains(&1));
    deleted_every_red(&t);
}

/// A Deriver that covers nothing more for `index_wait` (paused, or not running) leaves the job
/// to the payloads, so it still completes.
#[test]
fn a_delete_job_reads_the_payloads_once_the_indexes_stop_advancing() {
    let wait = std::time::Duration::from_secs(30);
    let (t, _) = lagging_index(wait, 1);
    let mut w = t.worker();
    while w.step(&t.shard).unwrap() != (VisibilityStep::Waiting { job_id: 1 }) {}
    t.h.clock.advance(wait);
    run(&mut w, &t.shard);
    assert!(t
        .shard
        .pin()
        .manifest()
        .visibility
        .completed_jobs
        .contains(&1));
    deleted_every_red(&t);
}

/// The wait restarts whenever the Segments cover more of the job: only `index_wait` without
/// progress sends it to the payloads.
#[test]
fn a_delete_jobs_wait_restarts_whenever_the_indexes_advance() {
    let secs = std::time::Duration::from_secs;
    let (t, _) = lagging_index(secs(30), 2);
    let mut w = t.worker();
    let waiting = VisibilityStep::Waiting { job_id: 1 };
    while w.step(&t.shard).unwrap() != waiting {}
    t.h.clock.advance(secs(20));
    // The first tail's Pack only: the tests' Deriver builds one Pack per step.
    let mut d = deriver_for(&t.h, &t.shard, &t.searcher);
    assert!(matches!(
        d.step().unwrap(),
        thoth_engine::derived::Step::Built { .. }
    ));
    while w.step(&t.shard).unwrap() != waiting {}
    t.h.clock.advance(secs(20));
    assert_eq!(
        w.step(&t.shard).unwrap(),
        waiting,
        "20 s since the indexes advanced"
    );
    t.h.clock.advance(secs(15));
    run(&mut w, &t.shard);
    assert!(t
        .shard
        .pin()
        .manifest()
        .visibility
        .completed_jobs
        .contains(&1));
    deleted_every_red(&t);
}

/// Each visibility step reads about its own records from the active log, not the whole log
/// before and after them: steps under ingest read the log about once in all (ds2.53).
#[test]
fn visibility_steps_read_the_active_log_from_their_own_records() {
    let mut c = config();
    c.log.seal_size_bytes = 1 << 20;
    // Ten Batches a step: each step's records outweigh the read chunk it rounds up to.
    c.visibility.step_records = 70;
    c.validate().unwrap();
    let h = harness_with(c);
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    for b in 0..300 {
        let docs = (0..5).map(|i| doc(&format!("pk-{b}-{i}"), "red")).collect();
        append(&shard, &format!("b{b}"), docs).unwrap();
    }
    assert!(shard.packs().is_empty(), "every record in the active log");
    let active = h.root.join("docs").join("active.log");
    let len = std::fs::metadata(&active).unwrap().len();
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    let before = fs.bytes_read_under(&active);
    let steps = run(&mut w, &shard);
    let read = fs.bytes_read_under(&active) - before;
    assert!(steps.len() > 25, "{} steps", steps.len());
    assert!(
        read < 3 * len,
        "{read} bytes read in {} steps from a {len}-byte log",
        steps.len()
    );
    assert_eq!(
        shard.pin().manifest().derived_checkpoints.visibility_seq,
        shard.committed_seq()
    );
}

/// On a quiet log the Shard's own worker resolves pending Delete jobs one after another: the
/// records a job appends do not make it wait `visibility.apply_interval` before the next.
#[test]
fn the_shards_worker_resolves_pending_delete_jobs_without_waiting_between_them() {
    let mut c = config();
    c.visibility.interval = std::time::Duration::from_millis(1);
    let c_apply_interval = std::time::Duration::from_secs(4);
    c.visibility.apply_interval = c_apply_interval;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    for i in 0..8 {
        let pk = format!("pk-{i}");
        append(&shard, &pk, vec![doc(&pk, "red")]).unwrap();
    }
    let committed = shard.committed_seq();
    eventually("the worker catches up", || {
        shard.pin().manifest().derived_checkpoints.visibility_seq >= committed
    });
    // The step that caught up was an apply step with no job pending, so the worker is now in
    // its `apply_interval` wait: all eight jobs are submitted before it steps again, and no
    // step can land between two submissions and cost a wait of its own.
    for job in 1..=8 {
        block_on(submit_delete_job(&shard, &h.config, job, &red())).unwrap();
    }
    // Judge the jobs by the longest stretch without progress, not by their total time: steps
    // take as long as the machine makes them, but a wait between jobs is `apply_interval`.
    let progress = || {
        let pin = shard.pin();
        let m = pin.manifest();
        let v = &m.visibility;
        (
            shard.committed_seq(),
            m.derived_checkpoints.visibility_seq,
            v.generation,
            v.pending_jobs.len(),
            v.completed_jobs.len(),
        )
    };
    let done = || {
        let v = shard.pin().manifest().visibility.clone();
        v.pending_jobs.is_empty() && (1..=8).all(|j| v.completed_jobs.contains(&j))
    };
    let (mut last, mut changed) = (progress(), std::time::Instant::now());
    let mut woke = false;
    let mut longest = std::time::Duration::ZERO;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while !done() {
        assert!(
            std::time::Instant::now() < deadline,
            "the jobs never completed"
        );
        let now = progress();
        if now != last {
            // The first change ends the rest of the one wait; gaps count from there.
            if woke {
                longest = longest.max(changed.elapsed());
            }
            (last, changed, woke) = (now, std::time::Instant::now(), true);
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(
        longest < c_apply_interval,
        "the worker idled {longest:?} between two steps of the jobs: it waited the {c_apply_interval:?} apply_interval"
    );
    assert!(shard.get(b"pk-0").unwrap().is_none());
}

/// Under continuous appends, the Shard's own worker lets `visibility.apply_interval` of log
/// gather after a step that caught up, instead of stepping after every commit, so its
/// flushes stay few; once appends stop it catches up and excludes every deleted Revision.
#[test]
fn the_shards_worker_gathers_the_log_between_apply_steps() {
    let mut c = config();
    c.visibility.interval = std::time::Duration::from_millis(1);
    c.visibility.apply_interval = std::time::Duration::from_millis(100);
    c.visibility.step_records = 10_000;
    c.visibility.consolidate_at_runs = 1000;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let generation = |s: &Shard| s.pin().manifest().visibility.generation;
    let mut first = Vec::new();
    for i in 0..20 {
        let pk = format!("pk-{i}");
        append(&shard, &pk, vec![doc(&pk, "red")]).unwrap();
        first.push(shard.get(pk.as_bytes()).unwrap().unwrap().doc_key);
    }
    let (started, before) = (std::time::Instant::now(), generation(&shard));
    for b in 0..200 {
        let mut batch = vec![doc(&format!("pk-new-{b}"), "blue")];
        if b < 20 {
            batch.push(RecordBody::DeleteById {
                pk: format!("pk-{b}").into(),
            });
        }
        append(&shard, &format!("b{b}"), batch).unwrap();
    }
    let steps = generation(&shard) - before;
    let gathered = started.elapsed().as_millis() as u64 / 100 + 2;
    // A generation per apply step: one per 100 ms gathered, not one per commit.
    assert!(
        steps <= gathered,
        "{steps} apply steps for 200 commits, {gathered} allowed"
    );
    let committed = shard.committed_seq();
    eventually("the worker catches up", || {
        shard.pin().manifest().derived_checkpoints.visibility_seq >= committed
    });
    let view = shard.search_view();
    for k in first {
        assert!(!view.is_current(k).unwrap(), "{k:?} deleted");
    }
}

/// thoth-ng-5eyq.118: between the Segments covering a Put and the Shard's visibility worker
/// consuming it, a search showed the document twice, its old Revision and its new. The new one
/// waits for the worker, so the document shows once throughout, and `indexed_seq` says so.
#[test]
fn a_document_replaced_shows_once_while_the_segments_are_ahead_of_the_visibility_worker() {
    let mut c = config();
    // The Shard's own worker consumes the first Batch, then lets the log gather for longer than
    // this test runs: the test steps in its place.
    c.visibility.interval = std::time::Duration::from_millis(1);
    c.visibility.apply_interval = std::time::Duration::from_secs(3600);
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    // The documents found, and the Seq the search says it covers.
    let search = || {
        let q = Query {
            top_k: 1000,
            ..Default::default()
        };
        let r = t.searcher.search(&t.shard.search_view(), &q).unwrap();
        let mut found: Vec<DocKey> = r.hits.iter().map(|h| h.doc_key).collect();
        found.sort_unstable_by_key(|k| k.put_seq);
        (found, r.freshness.indexed_seq)
    };
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "red")]).unwrap();
    let first = t.shard.committed_seq();
    eventually("the first Batch consumed", || {
        let m = Arc::clone(t.shard.pin().manifest());
        m.derived_checkpoints.visibility_seq == first
    });
    t.index();
    let old = vec![t.key("pk-a"), t.key("pk-b")];
    assert_eq!(search(), (old.clone(), first));

    append(&t.shard, "b", vec![doc("pk-a", "red"), doc("pk-c", "red")]).unwrap();
    t.index();
    let m = Arc::clone(t.shard.pin().manifest());
    assert!(m.segment_coverage() > m.derived_checkpoints.visibility_seq);
    assert_eq!(search(), (old, first), "`pk-a` once, as it was");
    let new = vec![t.key("pk-b"), t.key("pk-a"), t.key("pk-c")];
    // A view that checks the PK snapshot excludes the old Revision itself: it waits for nothing.
    let latest = t.shard.search_view_latest();
    assert!(new.iter().all(|k| latest.is_current(*k).unwrap()));

    let mut w = VisibilityWorker::new(&t.shard, None, t.h.config.clone()).unwrap();
    run(&mut w, &t.shard);
    assert_eq!(search(), (new, t.shard.committed_seq()));
}

/// A mutation of one key of three, each a Batch of its own; every Put sealed and in Segments;
/// or a step of the visibility worker, of so many records.
#[derive(Debug, Clone)]
enum Ahead {
    Put(u8),
    Delete(u8),
    Index,
    Step(u32),
}

fn ahead() -> impl Strategy<Value = Ahead> {
    prop_oneof![
        4 => (0..3u8).prop_map(Ahead::Put),
        1 => (0..3u8).prop_map(Ahead::Delete),
        3 => Just(Ahead::Index),
        3 => (1..4u32).prop_map(Ahead::Step),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]

    /// thoth-ng-5eyq.118: however far the Segments and the visibility worker are ahead of each
    /// other, a search finds each key as it was at the Seq it says it covers, once at most:
    /// its last Put by then, unless the worker has consumed a delete after it.
    #[test]
    fn each_key_shows_once_at_most_and_as_it_was_at_the_seq_the_search_covers(
        ops in proptest::collection::vec(ahead(), 1..24)
    ) {
        let mut c = config();
        // As in the test above: the Shard's own worker consumes the first Batch alone.
        c.visibility.interval = std::time::Duration::from_millis(1);
        c.visibility.apply_interval = std::time::Duration::from_secs(3600);
        c.validate().unwrap();
        let h = harness_with(c);
        let shard = h.open_real();
        let searcher = Arc::new(searcher(&h, &shard));
        let t = Setup { h, shard, searcher };
        append(&t.shard, "first", vec![doc("pk-other", "red")]).unwrap();
        let consumed = || t.shard.pin().manifest().derived_checkpoints.visibility_seq;
        eventually("the first Batch consumed", || consumed() == t.shard.committed_seq());
        // Each mutation's Seq, key and whether it is a Put.
        let mut log: Vec<(u64, u8, bool)> = Vec::new();
        for (i, op) in ops.iter().enumerate() {
            match op {
                Ahead::Put(k) | Ahead::Delete(k) => {
                    let pk = format!("pk-{k}");
                    let put = matches!(op, Ahead::Put(_));
                    let record = if put { doc(&pk, "red") } else { delete(&pk) };
                    append(&t.shard, &format!("op-{i}"), vec![record]).unwrap();
                    // Between its Batch's first record and its last.
                    log.push((t.shard.committed_seq() - 1, *k, put));
                }
                Ahead::Index => t.index(),
                Ahead::Step(records) => {
                    let mut c = t.h.config.clone();
                    c.visibility.step_records = *records;
                    VisibilityWorker::new(&t.shard, None, c).unwrap().step(&t.shard).unwrap();
                }
            }
            let q = Query { top_k: 1000, ..Default::default() };
            let r = t.searcher.search(&t.shard.search_view(), &q).unwrap();
            let covered = t.shard.pin().manifest().segment_coverage().min(consumed());
            prop_assert_eq!(r.freshness.indexed_seq, covered);
            let shows = |k: u8| {
                let of = || log.iter().filter(move |(_, key, _)| *key == k);
                let deleted = of().filter(|(seq, _, put)| !put && *seq <= consumed());
                let deleted = deleted.map(|(seq, ..)| *seq).max().unwrap_or(0);
                let put = of().filter(|(seq, _, put)| *put && *seq <= covered);
                put.map(|(seq, ..)| *seq).max().filter(|seq| *seq > deleted)
            };
            let expected: BTreeSet<u64> = (0..3).filter_map(shows).collect();
            let mut found: Vec<u64> = r.hits.iter().map(|h| h.doc_key.put_seq).collect();
            found.sort_unstable();
            // The first Batch's Put is at Seq 2.
            found.retain(|seq| *seq != 2);
            prop_assert_eq!(found, expected.into_iter().collect::<Vec<_>>(), "after {:?}", op);
        }
    }
}

/// Two Segments of three keys each, the first key of each deleted and consumed into one run
/// spanning both, on a Shard reading through `fs`.
fn two_segments_with_a_run(
    fs: Arc<ReadCountingFs>,
) -> (Harness, Shard, Searcher, VisibilityWorker) {
    let h = harness_with(config());
    let shard = h.open(fs);
    let s = searcher(&h, &shard);
    for seg in 0..2 {
        let docs = (0..3)
            .map(|i| doc(&format!("pk-{seg}-{i}"), "red"))
            .collect();
        append(&shard, &format!("put-{seg}"), docs).unwrap();
        seal_now(&h, &shard);
        derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    }
    assert_eq!(shard.pin().manifest().segments.len(), 2);
    append(&shard, "del", vec![delete("pk-0-0"), delete("pk-1-0")]).unwrap();
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    run(&mut w, &shard);
    (h, shard, s, w)
}

/// A generation that adds one run costs a later view that run alone: the runs an earlier
/// generation's views loaded stay cached (thoth-ng-6rl: keyed by generation, every step made
/// the next view rebuild every Segment's set from every run overlapping it).
#[test]
fn a_step_costs_later_views_only_the_runs_it_added() {
    let fs = Arc::new(ReadCountingFs::default());
    let (_h, shard, _s, mut w) = two_segments_with_a_run(fs.clone());
    let keys: Vec<DocKey> = puts(&shard).into_iter().map(|(k, _)| k).collect();
    visible(&shard, keys.iter().copied());
    let warm = fs.opens("tsr");
    visible(&shard, keys.iter().copied());
    assert_eq!(
        fs.opens("tsr"),
        warm,
        "a second view of one generation reads no run"
    );
    append(&shard, "del-again", vec![delete("pk-1-1")]).unwrap();
    run(&mut w, &shard);
    let v = shard.pin().manifest().visibility.clone();
    assert_eq!(v.direct.runs.len(), 2, "no consolidation: {v:?}");
    let before = fs.opens("tsr");
    visible(&shard, keys.iter().copied());
    assert_eq!(fs.opens("tsr") - before, 1, "only the new run is read");
}

/// Reusing cached runs across generations misses no tombstone: a key a later step deletes
/// in an already searched Segment leaves later views at once, an upsert's predecessor once
/// coverage reaches its successor, and views pinned before keep their answers.
#[test]
fn a_later_steps_tombstones_in_a_searched_segment_are_excluded() {
    let fs = Arc::new(ReadCountingFs::default());
    let (h, shard, s, mut w) = two_segments_with_a_run(fs);
    let live = |shard: &Shard| -> BTreeSet<DocKey> {
        puts(shard)
            .into_iter()
            .filter(|(_, c)| *c)
            .map(|(k, _)| k)
            .collect()
    };
    let keys = |shard: &Shard| puts(shard).into_iter().map(|(k, _)| k);
    assert_eq!(visible(&shard, keys(&shard)), live(&shard));
    let old = shard.search_view();
    let killed = shard.get(b"pk-1-1").unwrap().unwrap().doc_key;
    let upserted = shard.get(b"pk-1-2").unwrap().unwrap().doc_key;
    assert!(old.is_current(killed).unwrap() && old.is_current(upserted).unwrap());
    let mutations = vec![delete("pk-1-1"), doc("pk-1-2", "blue")];
    append(&shard, "mutate", mutations).unwrap();
    run(&mut w, &shard);
    let view = shard.search_view();
    assert!(!view.is_current(killed).unwrap(), "deleted");
    assert!(
        view.is_current(upserted).unwrap(),
        "shown until its successor is indexed"
    );
    assert!(
        old.is_current(killed).unwrap(),
        "the old view keeps its generation"
    );
    seal_now(&h, &shard);
    derive_all(&mut deriver_for(&h, &shard, &s), &shard);
    let covered = shard.search_view();
    assert!(
        !covered.is_current(upserted).unwrap(),
        "coverage reached its killer"
    );
    assert!(
        view.is_current(upserted).unwrap(),
        "the earlier view keeps its coverage"
    );
    run(&mut w, &shard);
    let v = shard.pin().manifest().visibility.clone();
    assert!(v.deferred.is_empty(), "activated: {v:?}");
    assert_eq!(visible(&shard, keys(&shard)), live(&shard));
}

/// Under steady ingest the log is never all consumed: a pending job resolves between apply
/// steps, once its last record is applied, instead of waiting for ingest to stop (ADR-0007).
#[test]
fn a_pending_job_resolves_between_apply_steps_while_the_log_grows() {
    let h = harness_with(config());
    let shard = h.open_real();
    append(&shard, "a", vec![doc("pk-1", "red"), doc("pk-2", "blue")]).unwrap();
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    block_on(submit_delete_job(&shard, &h.config, 1, &red())).unwrap();
    let mut steps = Vec::new();
    for i in 0..20 {
        append(
            &shard,
            &format!("b{i}"),
            vec![doc(&format!("x{i}"), "blue")],
        )
        .unwrap();
        let visibility_seq = shard.pin().manifest().derived_checkpoints.visibility_seq;
        assert!(
            shard.committed_seq() > visibility_seq,
            "every step finds log left"
        );
        let step = w.step(&shard).unwrap();
        let done = matches!(step, VisibilityStep::Resolving { job_id: 1, .. });
        steps.push(step);
        if done {
            break;
        }
    }
    assert!(
        matches!(
            steps.last(),
            Some(VisibilityStep::Resolving { job_id: 1, .. })
        ),
        "{steps:?}"
    );
    run(&mut w, &shard);
    assert!(shard.pin().manifest().visibility.pending_jobs.is_empty());
    assert!(shard.get(b"pk-1").unwrap().is_none(), "the job deleted it");
}

/// ds2.39: closes the Shard, loses its fjall directories (Operation, PK, `vis`) and reopens
/// it, so the PK directory is rebuilt from the log.
fn rebuilt(t: Setup) -> Setup {
    let Setup { h, shard, .. } = t;
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived").join("directories")).unwrap();
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    Setup { h, shard, searcher }
}

/// The Puts of `pk` the log still holds.
fn puts_of(shard: &Shard, pk: &str) -> usize {
    puts_through(shard, u64::MAX)
        .iter()
        .filter(|(_, p)| p.pk == pk.as_bytes())
        .count()
}

/// Compacts `packs` once the worker has consumed the log.
fn compact(
    t: &Setup,
    w: &mut VisibilityWorker,
    packs: &[u64],
) -> thoth_engine::log::CompactionReport {
    run(w, &t.shard);
    t.shard.flush_pk_directory().unwrap();
    match t.shard.compact_packs(packs).unwrap() {
        CompactionOutcome::Compacted(r) => r,
        other => panic!("{other:?}"),
    }
}

fn pack_ids(shard: &Shard) -> Vec<u64> {
    shard.packs().iter().map(|p| p.pack_id).collect()
}

/// ds2.39: a completed job retires its keys from the PK directory, so compaction reclaims
/// their Puts, and a PK directory rebuilt from the log names none of them.
#[test]
fn compaction_reclaims_the_puts_a_completed_delete_job_deleted() {
    let t = setup();
    let docs = vec![doc("pk-a", "red"), doc("pk-b", "blue"), doc("pk-c", "red")];
    append(&t.shard, "a", docs).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    t.submit(1, &red());
    t.finish(&mut w);
    let r = compact(&t, &mut w, &pack_ids(&t.shard));
    assert_eq!(r.dead_puts, 2, "the job's Puts are reclaimed: {r:?}");
    assert_eq!(puts_of(&t.shard, "pk-a") + puts_of(&t.shard, "pk-c"), 0);
    assert!(t.shard.get(b"pk-a").unwrap().is_none());
    let t = rebuilt(t);
    assert!(t.shard.get(b"pk-a").unwrap().is_none());
    assert!(t.shard.get(b"pk-c").unwrap().is_none());
    assert!(t.shard.get(b"pk-b").unwrap().is_some());
}

/// ds2.39: the job deleted A2; compaction drops A2 but not the older A1, sealed apart. A PK
/// directory rebuilt from the log reads A1 back, then the job's chunk, which names A2's pk:
/// it retires the key, since A1 is older than what the job deleted.
#[test]
fn a_pk_rebuild_after_compaction_dropped_a_job_deleted_put_never_resurrects_an_older_revision() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "blue")]).unwrap();
    t.index();
    append(&t.shard, "b", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    t.submit(1, &red());
    t.finish(&mut w);
    let packs = pack_ids(&t.shard);
    let r = compact(&t, &mut w, &packs[1..]);
    assert!(r.dead_puts >= 1, "{r:?}");
    assert_eq!(
        puts_of(&t.shard, "pk-a"),
        1,
        "A1 survives in the first Pack"
    );
    let t = rebuilt(t);
    assert!(
        t.shard.get(b"pk-a").unwrap().is_none(),
        "the rebuilt directory resurrected A1"
    );
    assert!(t.shard.get(b"pk-b").unwrap().is_some());
}

/// ds2.39: a Put of the key after the cut, before the job completes, is not the job's: the
/// retirement leaves it, through compaction and a rebuild.
#[test]
fn a_later_put_of_a_job_deleted_key_survives_completion_compaction_and_a_rebuild() {
    let t = setup();
    append(&t.shard, "a", vec![doc("pk-a", "red"), doc("pk-b", "blue")]).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    t.submit(1, &red());
    let later = append(&t.shard, "b", vec![doc("pk-a", "blue")]).unwrap();
    t.finish(&mut w);
    let a2 = DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: later.first_seq + 1,
    };
    assert_eq!(t.key("pk-a"), a2);
    compact(&t, &mut w, &pack_ids(&t.shard));
    assert_eq!(t.key("pk-a"), a2);
    let t = rebuilt(t);
    assert_eq!(t.key("pk-a"), a2);
}

/// ds2.39: the Shard closes between a job's chunk and its `DeleteJobDone`, and its PK
/// directory is lost: the rebuild holds the chunk's keys until the reopened worker appends
/// the `DeleteJobDone`, which retires them.
#[test]
fn a_job_chunk_held_across_a_reopen_and_a_pk_rebuild_is_retired_by_its_done() {
    let t = setup();
    let docs = (0..5).map(|i| doc(&format!("pk-{i}"), "red")).collect();
    append(&t.shard, "a", docs).unwrap();
    append(&t.shard, "b", vec![doc("pk-blue", "blue")]).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    t.submit(1, &red());
    while !matches!(
        w.step(&t.shard).unwrap(),
        VisibilityStep::Resolved { job_id: 1, .. }
    ) {}
    drop(w);
    let t = rebuilt(t);
    let mut w = t.worker();
    t.finish(&mut w);
    assert_eq!(t.shard.pin().manifest().visibility.completed_jobs, [1]);
    let gone =
        |t: &Setup| (0..5).all(|i| t.shard.get(format!("pk-{i}").as_bytes()).unwrap().is_none());
    assert!(gone(&t));
    let r = compact(&t, &mut w, &pack_ids(&t.shard));
    assert_eq!(r.dead_puts, 5, "{r:?}");
    drop(w);
    let t = rebuilt(t);
    assert!(gone(&t));
    assert!(t.shard.get(b"pk-blue").unwrap().is_some());
}

/// ds2.39: a job that appended a chunk and then aborts deletes nothing: its keys stay named,
/// through compaction and a rebuild.
#[test]
fn a_job_aborted_after_a_chunk_retires_none_of_its_keys() {
    let t = setup();
    let pks: Vec<String> = (0..6).map(|i| format!("pk-{i}")).collect();
    let docs = pks
        .iter()
        .enumerate()
        .map(|(i, pk)| doc(pk, if i % 2 == 0 { "red" } else { "blue" }))
        .collect();
    append(&t.shard, "a", docs).unwrap();
    t.index();
    let mut w = t.worker();
    run(&mut w, &t.shard);
    t.submit(1, &Filter::Or(vec![red(), tagged("blue")]));
    while !matches!(
        w.step(&t.shard).unwrap(),
        VisibilityStep::Resolved { job_id: 1, .. }
    ) {}
    let mut tight = t.h.config.clone();
    tight.text_index.max_filter_leaves = 1;
    tight.validate().unwrap();
    let mut w = VisibilityWorker::new(&t.shard, Some(Arc::clone(&t.searcher)), tight).unwrap();
    let steps = t.finish(&mut w);
    assert!(
        steps
            .iter()
            .any(|s| matches!(s, VisibilityStep::Aborted { job_id: 1, .. })),
        "{steps:?}"
    );
    let named = |t: &Setup| {
        pks.iter()
            .all(|pk| t.shard.get(pk.as_bytes()).unwrap().is_some())
    };
    assert!(named(&t));
    let r = compact(&t, &mut w, &pack_ids(&t.shard));
    assert_eq!(r.dead_puts, 0, "{r:?}");
    assert!(named(&t));
    let t = rebuilt(t);
    assert!(named(&t));
}

/// thoth-ng-rgp, accepted: a merge after pk-a's new Revision was covered dropped the old one
/// from its Segment (R4), so a rollback below the new one cannot show it. The key is absent,
/// never shown twice, the results' freshness says the Segments are behind its upsert, and the
/// rebuild brings it back.
#[test]
fn a_rollback_below_a_merge_that_dropped_the_old_revision_hides_the_key_until_the_rebuild() {
    let mut c = config();
    c.segments.merge_fan_in = 2;
    let h = harness_with(c);
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    let t = Setup { h, shard, searcher };
    // Three Packs: the first two Segments merge, the third (pk-a's upsert) stays alone.
    append(&t.shard, "old", vec![doc("pk-a", "red")]).unwrap();
    seal_now(&t.h, &t.shard);
    let filler = append(&t.shard, "filler", vec![doc("pk-f", "red")]).unwrap();
    seal_now(&t.h, &t.shard);
    let new = append(&t.shard, "new", vec![doc("pk-a", "blue")]).unwrap();
    seal_now(&t.h, &t.shard);
    let mut w = t.worker();
    run(&mut w, &t.shard);
    let mut d = deriver_for(&t.h, &t.shard, &t.searcher);
    while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
    run(&mut w, &t.shard);
    drop((d, w));
    let key = |seq| DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: seq,
    };
    let (f0, a1) = (key(filler.first_seq + 1), key(new.first_seq + 1));
    let m = t.shard.pin().manifest().clone();
    let lost = m.segments.last().unwrap();
    assert_eq!(
        m.segments[0].last_seq,
        lost.first_seq - 1,
        "merged, then alone"
    );
    assert!(lost.first_seq <= a1.put_seq);
    std::fs::remove_file(
        t.h.root
            .join(thoth_engine::manifest::rowset_path(lost.rowset_id)),
    )
    .unwrap();
    let mut d = deriver_for(&t.h, &t.shard, &t.searcher);
    let q = Query {
        top_k: 1000,
        ..Default::default()
    };
    let r = t.searcher.search(&t.shard.search_view(), &q).unwrap();
    let all: Vec<DocKey> = r.hits.iter().map(|h| h.doc_key).collect();
    assert_eq!(all, [f0], "pk-a is absent, not shown twice");
    assert!(
        r.freshness.indexed_seq < a1.put_seq,
        "and the results say why"
    );
    while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
    let mut all = t.search_all();
    all.sort();
    assert_eq!(all, [f0, a1]);
}

/// thoth-ng-knfu: the `vis` entries that let a job count a Revision killed after its cut cost
/// the same however many jobs are pending, and are gone once no pending job needs them.
#[test]
fn a_jobs_count_entries_do_not_grow_with_the_pending_jobs() {
    let entries = |jobs: u64| {
        let mut config = config();
        // One apply step takes every command and every kill after them.
        config.visibility.step_records = 1000;
        let h = harness_with(config);
        let shard = h.open_real();
        let searcher = Arc::new(searcher(&h, &shard));
        let t = Setup { h, shard, searcher };
        let docs = (0..10).map(|i| doc(&format!("pk-{i}"), "red")).collect();
        append(&t.shard, "a", docs).unwrap();
        for job in 1..=jobs {
            t.submit(job, &red());
        }
        let docs = (0..5).map(|i| doc(&format!("pk-{i}"), "blue")).collect();
        append(&t.shard, "b", docs).unwrap();
        append(&t.shard, "c", vec![delete("pk-5")]).unwrap();
        let mut w = t.worker();
        assert!(matches!(
            w.step(&t.shard).unwrap(),
            VisibilityStep::Applied { .. }
        ));
        let pending = thoth_engine::visibility::cut_kill_entries(&t.shard).unwrap();
        t.finish(&mut w);
        let v = t.shard.pin().manifest().visibility.clone();
        assert_eq!(v.delete_job(1).unwrap().resolved, Some(10));
        let left = thoth_engine::visibility::cut_kill_entries(&t.shard).unwrap();
        (pending, left)
    };
    let (one, left) = entries(1);
    assert!(one > 0);
    assert_eq!(left, 0);
    assert_eq!(entries(8), (one, 0));
}

/// thoth-ng-knfu: jobs pending together, with cuts between the same Revisions' kills, count
/// the same whichever `vis` apply a failure loses (the reopened worker's replay notes those
/// kills again, against the jobs pending then), and no count entry outlives the jobs.
#[test]
fn overlapping_jobs_count_the_same_whichever_vis_apply_is_lost() {
    use thoth_engine::fs::FaultFs;
    let point = "visibility.published";
    // Some(n): the n-th publish fails before its `vis` apply. Returns the counts and the hits.
    let counts = |lost: Option<u64>| {
        let h = harness_with(config());
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let shard = h.open(fault.clone());
        let searcher = Arc::new(searcher(&h, &shard));
        let t = Setup { h, shard, searcher };
        let reds = |n: usize| (0..n).map(|i| doc(&format!("pk-{i}"), "red")).collect();
        append(&t.shard, "a", reds(10)).unwrap();
        t.submit(1, &red());
        append(&t.shard, "b", reds(5)).unwrap();
        t.submit(2, &red());
        append(&t.shard, "c", reds(3)).unwrap();
        append(&t.shard, "d", vec![delete("pk-5")]).unwrap();
        t.submit(3, &red());
        append(&t.shard, "e", vec![doc("pk-6", "blue")]).unwrap();
        if let Some(n) = lost {
            fault.fail_crash_point_at(point, n);
        }
        let mut w = t.worker();
        let failed = loop {
            match w.step(&t.shard) {
                Ok(VisibilityStep::Idle) => break false,
                Ok(_) => {}
                Err(_) => break true,
            }
        };
        assert_eq!(failed, lost.is_some());
        let hits = fault.crash_point_hits(point);
        drop(w);
        let Setup { h, shard, .. } = t;
        drop(shard);
        let shard = h.open_real();
        let searcher = Arc::new(common::search::searcher(&h, &shard));
        let t = Setup { h, shard, searcher };
        t.finish(&mut t.worker());
        let v = t.shard.pin().manifest().visibility.clone();
        let counts = [1, 2, 3].map(|j| v.delete_job(j).unwrap().resolved.unwrap());
        let left = thoth_engine::visibility::cut_kill_entries(&t.shard).unwrap();
        (counts, left, hits)
    };
    // Job 1: the 10 documents. Job 2: pk-0..4, put again after job 1's cut. Job 3: pk-0..2,
    // put again after job 2's; pk-5 is deleted by id and pk-6 put blue after its cut.
    let (clean, left, hits) = counts(None);
    assert_eq!((clean, left), ([10, 5, 3], 0));
    assert!(hits > 3, "{hits}");
    for n in 1..=hits {
        let (counts, left, _) = counts(Some(n));
        assert_eq!((counts, left), (clean, 0), "publish {n} lost its vis apply");
    }
}

/// A one-copy Shard whose apply step takes in every job and every put after their cuts before
/// any job resolves, with `chunk_keys` keys a chunk, merging two Segments into one if `merge`.
fn one_copy(chunk_keys: u32, merge: bool, tweak: impl FnOnce(&mut EngineConfig)) -> Setup {
    let mut c = config();
    c.visibility.step_records = 1000;
    c.visibility.delete_chunk_keys = chunk_keys;
    if merge {
        c.segments.merge_fan_in = 2;
    }
    tweak(&mut c);
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open_real();
    let searcher = Arc::new(searcher(&h, &shard));
    Setup { h, shard, searcher }
}

/// Seals and builds Segments, merging as the config says; the Revisions merges dropped.
fn index_merging(t: &Setup) -> u64 {
    seal_now(&t.h, &t.shard);
    let mut d = deriver_for(&t.h, &t.shard, &t.searcher);
    let mut dropped = 0;
    loop {
        match d.step().unwrap() {
            thoth_engine::derived::Step::Idle => return dropped,
            thoth_engine::derived::Step::Merged { dropped: n, .. } => dropped += n,
            _ => {}
        }
    }
}

/// Runs one step of `w`, which must apply the log.
fn apply_step(t: &Setup, w: &mut VisibilityWorker) {
    let step = w.step(&t.shard).unwrap();
    assert!(matches!(step, VisibilityStep::Applied { .. }), "{step:?}");
}

/// The put_seqs of the keys of `job`'s chunks, in log order.
fn chunk_keys_of(shard: &Shard, job: u64) -> Vec<u64> {
    let mut out = Vec::new();
    shard
        .replay(1, |r| match &r.body {
            RecordBody::DeleteDocKeys(c) if c.job_id == job => {
                out.extend(c.doc_keys.iter().map(|k| k.put_seq))
            }
            _ => {}
        })
        .unwrap();
    out
}

fn resolved(t: &Setup, job: u64) -> Option<u64> {
    let job = t.shard.pin().manifest().visibility.delete_job(job).unwrap();
    assert_eq!(job.state, DeleteJobState::Completed);
    job.resolved
}

/// A job of red on a one-copy Shard over pk-a (`a_at_cut` at the cut) and pk-b (red), indexed;
/// pk-a put red again after the cut, applied in the step that takes in the job, then indexed,
/// merged with the first Segment if `merge`; then, if `compact`, every Pack and every Projection
/// chunk compacted that can be. Its count, and the Revisions merges dropped.
fn one_copy_count_after_a_put_over(
    merge: bool,
    a_at_cut: &str,
    compact: bool,
) -> (Option<u64>, u64) {
    let t = one_copy(3, merge, |_| {});
    append(
        &t.shard,
        "a",
        vec![doc("pk-a", a_at_cut), doc("pk-b", "red")],
    )
    .unwrap();
    index_merging(&t);
    t.submit(7, &red());
    append(&t.shard, "b", vec![doc("pk-a", "red")]).unwrap();
    let mut w = t.worker();
    apply_step(&t, &mut w);
    let dropped = index_merging(&t);
    assert_eq!(
        t.shard.pin().manifest().segments.len(),
        if merge { 1 } else { 2 }
    );
    if compact {
        t.shard.flush_pk_directory().unwrap();
        let packs = pack_ids(&t.shard);
        let outcome = t.shard.compact_packs(&packs).unwrap();
        assert!(
            matches!(outcome, CompactionOutcome::Compacted(_)),
            "{outcome:?}"
        );
        assert_eq!(
            puts_of(&t.shard, "pk-a"),
            2,
            "the Put live at the cut is held"
        );
        let mut chunks = 0;
        while let CompactionOutcome::ProjectionCompacted { .. } =
            t.shard.compact_projections().unwrap()
        {
            chunks += 1;
        }
        assert!(chunks > 0, "a Projection chunk compacted");
    }
    t.finish(&mut w);
    (resolved(&t, 7), dropped)
}

/// thoth-ng-5eyq.89: pk-a's red Revision, live at the cut and put over after it, which a merge
/// dropped from the Segments once they covered the put, still counts; left in the Segments, it
/// counts once, though the indexes and the `vis` keyspace both list it.
#[test]
fn a_one_copy_shards_job_counts_a_revision_killed_after_its_cut_once_merged_away_or_not() {
    assert_eq!(
        one_copy_count_after_a_put_over(true, "red", false),
        (Some(2), 1)
    );
    assert_eq!(
        one_copy_count_after_a_put_over(false, "red", false),
        (Some(2), 0)
    );
}

/// thoth-ng-5eyq.89: pk-a blue at the cut and put red after it: its blue Revision, merged away,
/// is matched on its Put and not counted.
#[test]
fn a_job_does_not_count_a_merged_away_revision_killed_after_its_cut_that_did_not_match() {
    assert_eq!(
        one_copy_count_after_a_put_over(true, "blue", false),
        (Some(1), 1)
    );
}

/// thoth-ng-5eyq.89 review: Pack compaction and Projection compaction run while the job is
/// pending, after the merge: the Put of pk-a's Revision live at the cut is held (`job_floor`),
/// read back and counted.
#[test]
fn a_put_killed_after_a_pending_jobs_cut_survives_pack_and_projection_compaction_and_counts() {
    assert_eq!(
        one_copy_count_after_a_put_over(true, "red", true),
        (Some(2), 1)
    );
}

/// thoth-ng-5eyq.89 review: Revisions killed after the cut whose rows a merge dropped come out
/// among the index matches in put_seq order (before one, between two, two in a row, after the
/// last), each once whatever the chunk size, chunks ending inside that walk included.
#[test]
fn killed_revisions_merge_with_the_index_matches_in_order_across_chunk_boundaries() {
    for chunk_keys in [1, 2, 3] {
        let t = one_copy(chunk_keys, true, |_| {});
        let pks: Vec<String> = (0..7).map(|i| format!("pk-{i}")).collect();
        append(&t.shard, "a", pks.iter().map(|pk| doc(pk, "red")).collect()).unwrap();
        let at_cut: Vec<u64> = pks.iter().map(|pk| t.key(pk).put_seq).collect();
        index_merging(&t);
        t.submit(7, &red());
        // Killed after the cut, the indexes keeping pk-0, pk-2 and pk-5: pk-1 between two of
        // them, pk-3 and pk-4 in a row between two, pk-6 after the last.
        let over = [1, 3, 4, 6].map(|i| doc(&pks[i], "red"));
        append(&t.shard, "b", over.into_iter().collect()).unwrap();
        let mut w = t.worker();
        apply_step(&t, &mut w);
        assert_eq!(index_merging(&t), 4, "chunk_keys {chunk_keys}");
        t.finish(&mut w);
        assert_eq!(resolved(&t, 7), Some(7), "chunk_keys {chunk_keys}");
        assert_eq!(
            chunk_keys_of(&t.shard, 7),
            at_cut,
            "chunk_keys {chunk_keys}"
        );
    }
}

/// thoth-ng-5eyq.89 review: two jobs pending at once, each counting from the same `vis` entries.
/// pk-1 is put blue by the last Put before job 2's cut, the nearest a kill gets to it (the cut
/// is its command Batch's BatchStart): its red Revision counts for job 1 and is no key of job 2.
/// pk-3, put red between the cuts, is put again by the first Put after job 2's cut, the nearest
/// a kill gets above it: job 2 counts it. pk-0, put again after both cuts, is deleted by job 1,
/// queued ahead, at a Seq above job 2's cut: job 2 counts it not, nor pk-2.
#[test]
fn two_pending_jobs_count_revisions_killed_around_their_cuts_once_merged_away() {
    let t = one_copy(3, true, |_| {});
    let reds = (0..3).map(|i| doc(&format!("pk-{i}"), "red")).collect();
    append(&t.shard, "a", reds).unwrap();
    let (p0, p1, p2) = (t.key("pk-0"), t.key("pk-1"), t.key("pk-2"));
    index_merging(&t);
    t.submit(1, &red());
    let between = append(&t.shard, "b", vec![doc("pk-3", "red"), doc("pk-1", "blue")]).unwrap();
    let p3 = DocKey {
        origin_shard_id: IDENTITY.shard_id,
        put_seq: between.first_seq + 1,
    };
    t.submit(2, &red());
    let after = append(&t.shard, "c", vec![doc("pk-3", "red"), doc("pk-0", "red")]).unwrap();
    let mut w = t.worker();
    apply_step(&t, &mut w);
    let cut = |job| {
        let m = t.shard.pin().manifest().clone();
        let j = m.visibility.pending_jobs.iter().find(|j| j.job_id == job);
        j.unwrap().snapshot_cut
    };
    let (pk1_killed, pk3_killed) = (between.last_seq - 1, after.first_seq + 1);
    assert_eq!(
        pk1_killed + 2,
        cut(2),
        "pk-1's kill, then a BatchCommit, then the cut"
    );
    assert_eq!(
        pk3_killed,
        cut(2) + 4,
        "the command, a BatchCommit, a BatchStart"
    );
    assert_eq!(
        index_merging(&t),
        3,
        "pk-0's, pk-1's and pk-3's first Revisions"
    );
    t.finish(&mut w);
    assert_eq!(resolved(&t, 1), Some(3));
    assert_eq!(chunk_keys_of(&t.shard, 1), [p0, p1, p2].map(|k| k.put_seq));
    assert_eq!(resolved(&t, 2), Some(1));
    assert_eq!(chunk_keys_of(&t.shard, 2), [p0, p2, p3].map(|k| k.put_seq));
}

/// thoth-ng-5eyq.89 review: a Revision killed after the cut and put above what the Segments
/// cover is the payload replay's, not the killed walk's: counted once.
#[test]
fn a_revision_killed_after_the_cut_above_the_segments_counts_once_from_the_payloads() {
    let t = one_copy(3, false, |c| {
        c.visibility.index_wait = std::time::Duration::ZERO;
    });
    append(&t.shard, "a", vec![doc("pk-a", "red")]).unwrap();
    t.index();
    append(&t.shard, "b", vec![doc("pk-b", "red")]).unwrap();
    let (pa, pb) = (t.key("pk-a"), t.key("pk-b"));
    t.submit(7, &red());
    append(&t.shard, "c", vec![doc("pk-b", "red")]).unwrap();
    let mut w = t.worker();
    apply_step(&t, &mut w);
    assert!(t.shard.pin().manifest().segment_coverage() < pb.put_seq);
    t.finish(&mut w);
    assert_eq!(resolved(&t, 7), Some(2));
    assert_eq!(chunk_keys_of(&t.shard, 7), [pa.put_seq, pb.put_seq]);
}

// A Shard with a Replication group (INVARIANTS.md RS11): its Replicas append no job record; its
// Primary Replica proposes each Batch `next_job_batch` gives to the group, and every Replica
// applies the committed ones (`apply_committed`).

/// A Shard opened with a Replication group, entries handed to it as its group commits them.
struct Group {
    _h: Harness,
    config: EngineConfig,
    shard: Shard,
    index: std::cell::Cell<u64>,
}

impl Group {
    fn new() -> Self {
        Self::with(config())
    }

    fn with(config: EngineConfig) -> Self {
        let h = harness_with(config);
        let directories = h.root.join("derived").join("directories");
        let engine = thoth_engine::log::Engine::open(&directories, h.config.clone()).unwrap();
        let fs: Arc<dyn thoth_engine::fs::Fs> = Arc::new(thoth_engine::fs::RealFs);
        let shard = (engine.open_replicated_shard(fs, &h.root, IDENTITY, h.clock.clone())).unwrap();
        Group {
            config: h.config.clone(),
            _h: h,
            shard,
            index: std::cell::Cell::new(0),
        }
    }

    /// Commits `batch` as the group's next entry and applies it.
    fn commit(
        &self,
        batch: thoth_engine::log::ReplicatedBatch,
    ) -> Result<thoth_engine::log::Appended, AppendError> {
        self.index.set(self.index.get() + 1);
        let committed = thoth_engine::log::CommittedBatch {
            entry: thoth_format::EntryId {
                primary_term: 1,
                index: self.index.get(),
            },
            proposed_at_ms: 1_000,
            op_id_retention_ms: 3_600_000,
            batch,
        };
        block_on(self.shard.apply_committed(committed))
    }

    fn write(&self, op: &str, mutations: Vec<RecordBody>) -> u64 {
        let prepared = (self.shard).prepare_replicated(op.into(), mutations, 1_000, 3_600_000);
        self.commit(prepared.unwrap().0).unwrap().ack.last_seq
    }

    /// Commits the engine Batch `name`; its last Seq.
    fn engine(&self, name: &str, records: Vec<RecordBody>) -> Result<u64, AppendError> {
        let (batch, _) = self.shard.prepare_engine_replicated(name, records).unwrap();
        self.commit(batch).map(|a| a.ack.last_seq)
    }

    fn submit(&self, job_id: u64) -> u64 {
        let (name, records) =
            thoth_engine::visibility::delete_job_batch(&self.config, job_id, &red()).unwrap();
        self.engine(&name, records).unwrap()
    }

    fn job(&self, job_id: u64) -> Option<DeleteJobStatus> {
        self.shard.pin().manifest().visibility.delete_job(job_id)
    }
}

/// pk-0..9, the even ones red; then pk-1 put red and pk-2 deleted, all before the cut. Red and
/// live at the cut: pk-0, pk-1, pk-4, pk-6, pk-8.
fn group_with_reds() -> Group {
    let g = Group::new();
    let docs = (0..10).map(|i| doc(&format!("pk-{i}"), if i % 2 == 0 { "red" } else { "blue" }));
    g.write("a", docs.collect());
    g.write("b", vec![doc("pk-1", "red"), delete("pk-2")]);
    g
}

#[test]
fn a_replicated_shards_own_worker_appends_no_job_record_and_leaves_the_job_pending() {
    let g = group_with_reds();
    g.submit(7);
    let committed = g.shard.committed_seq();
    let mut w = VisibilityWorker::new(&g.shard, None, g.config.clone()).unwrap();
    // Before thoth-ng-5eyq.26.12 the worker resolved here, and its append was refused
    // `Replicated`: every step with the job pending failed.
    let steps = run(&mut w, &g.shard);
    assert_eq!(steps.last(), Some(&VisibilityStep::Idle), "{steps:?}");
    assert_eq!(g.shard.committed_seq(), committed, "nothing appended");
    assert_eq!(g.job(7).map(|j| j.state), Some(DeleteJobState::Pending));
    assert!(thoth_engine::visibility::delete_jobs_pending(&g.shard));
}

#[test]
fn a_replicated_shards_job_resolves_through_its_group_alike_and_holds_back_until_consumed() {
    let g = group_with_reds();
    let submitted = g.submit(7);
    // After the cut: pk-11 is new and red, pk-4 put blue (its red Revision live at the cut).
    g.write("c", vec![doc("pk-11", "red"), doc("pk-4", "blue")]);
    // What a job's state read waits for: the job's records, not the writes after them.
    assert_eq!(g.shard.job_records_applied_through(), submitted);
    let mut own = VisibilityWorker::new(&g.shard, None, g.config.clone()).unwrap();
    let mut jobs = VisibilityWorker::for_jobs(&g.shard, g.config.clone()).unwrap();
    // Nothing until the generation holds the job.
    assert_eq!(jobs.next_job_batch(&g.shard, 0, &|| false).unwrap(), None);
    run(&mut own, &g.shard);
    let mut consumed = 0;
    let mut batches = Vec::new();
    while let Some((name, records)) = jobs.next_job_batch(&g.shard, consumed, &|| false).unwrap() {
        consumed = g.engine(&name, records.clone()).unwrap();
        assert_eq!(g.shard.job_records_applied_through(), consumed);
        // The next waits for the generation to consume this one: computed now, it would be
        // this one again.
        assert_eq!(
            jobs.next_job_batch(&g.shard, consumed, &|| false).unwrap(),
            None
        );
        // Proposed again under its name, by another Primary Replica that computed it from the
        // same agreed chunks: deduplicated; with other keys: refused, nothing written.
        assert_eq!(g.engine(&name, records.clone()).unwrap(), consumed);
        let mut other = records.clone();
        if let Some(RecordBody::DeleteDocKeys(c)) = other.first_mut() {
            c.live_count = c.live_count.map(|n| n + 1);
            let refused = g.engine(&name, other);
            assert!(
                matches!(refused, Err(AppendError::OpIdConflict)),
                "{refused:?}"
            );
        }
        assert_eq!(g.shard.committed_seq(), consumed);
        batches.push(name);
        run(&mut own, &g.shard);
        assert!(batches.len() < 10, "{batches:?}");
    }
    // Five matches, three a chunk, then the job's completion.
    let chunks = [
        "delete-job-7-chunk-0",
        "delete-job-7-chunk-1",
        "delete-job-7-done",
    ];
    assert_eq!(batches, chunks);
    let job = g.job(7).unwrap();
    assert_eq!(
        (job.state, job.resolved),
        (DeleteJobState::Completed, Some(5))
    );
    for pk in ["pk-0", "pk-1", "pk-6", "pk-8"] {
        assert!(g.shard.get(pk.as_bytes()).unwrap().is_none(), "{pk}");
    }
    for pk in ["pk-4", "pk-11", "pk-3"] {
        assert!(g.shard.get(pk.as_bytes()).unwrap().is_some(), "{pk}");
    }
    assert!(!thoth_engine::visibility::delete_jobs_pending(&g.shard));
    // The submit sent again: deduplicated, the job not run again.
    let (name, records) = thoth_engine::visibility::delete_job_batch(&g.config, 7, &red()).unwrap();
    let before = g.shard.committed_seq();
    g.engine(&name, records).unwrap();
    assert_eq!(g.shard.committed_seq(), before);
    run(&mut own, &g.shard);
    assert_eq!(jobs.next_job_batch(&g.shard, 0, &|| false).unwrap(), None);
}

/// thoth-ng-5eyq.89: on a Shard with a Replication group, pk-a's red Revision, live at the cut
/// and put over after it, which a merge dropped from the Segments once they covered the put,
/// still counts in the chunks its Primary Replica proposes.
#[test]
fn a_replicated_shards_job_counts_a_revision_killed_after_its_cut_that_a_merge_dropped() {
    let mut config = config();
    config.segments.merge_fan_in = 2;
    config.validate().unwrap();
    let g = Group::with(config);
    let s = Arc::new(searcher(&g._h, &g.shard));
    let index = || {
        seal_now(&g._h, &g.shard);
        derive_all(&mut deriver_for(&g._h, &g.shard, &s), &g.shard)
    };
    g.write("a", vec![doc("pk-a", "red"), doc("pk-b", "red")]);
    index();
    g.submit(7);
    g.write("b", vec![doc("pk-a", "red")]);
    let merged = index()
        .into_iter()
        .any(|s| matches!(s, thoth_engine::derived::Step::Merged { dropped: 1, .. }));
    assert!(merged, "the merge dropped pk-a's Revision live at the cut");
    let mut own = VisibilityWorker::new(&g.shard, None, g.config.clone()).unwrap();
    run(&mut own, &g.shard);
    let mut jobs = VisibilityWorker::new(&g.shard, Some(Arc::clone(&s)), g.config.clone()).unwrap();
    let mut consumed = 0;
    while let Some((name, records)) = jobs.next_job_batch(&g.shard, consumed, &|| false).unwrap() {
        consumed = g.engine(&name, records).unwrap();
        run(&mut own, &g.shard);
    }
    let job = g.job(7).unwrap();
    assert_eq!(
        (job.state, job.resolved),
        (DeleteJobState::Completed, Some(2))
    );
}

/// thoth-ng-5eyq.89 review: the walk over the Revisions killed after a job's cut reads each
/// once over the whole job, not once a chunk. Ten matches, then forty Revisions killed after
/// the cut that do not match, a key a chunk: the resolver asks whether to stop once per index
/// match and per entry walked, and reads a Put only for an entry walked, so about fifty asks,
/// where a walk that ran ahead of each chunk's last key asked ten times forty.
#[test]
fn a_jobs_walk_over_revisions_killed_after_its_cut_is_linear_over_its_chunks() {
    let mut config = config();
    config.visibility.delete_chunk_keys = 1;
    config.validate().unwrap();
    let g = Group::with(config);
    let s = Arc::new(searcher(&g._h, &g.shard));
    let index = || {
        seal_now(&g._h, &g.shard);
        derive_all(&mut deriver_for(&g._h, &g.shard, &s), &g.shard);
    };
    let (matches, killed) = (10u64, 40u64);
    let reds = (0..matches).map(|i| doc(&format!("pk-r{i}"), "red"));
    let blues = (0..killed).map(|i| doc(&format!("pk-b{i}"), "blue"));
    g.write("a", reds.chain(blues).collect());
    index();
    g.submit(7);
    let greens = (0..killed).map(|i| doc(&format!("pk-b{i}"), "green"));
    g.write("b", greens.collect());
    index();
    let mut own = VisibilityWorker::new(&g.shard, None, g.config.clone()).unwrap();
    run(&mut own, &g.shard);
    let mut jobs = VisibilityWorker::new(&g.shard, Some(Arc::clone(&s)), g.config.clone()).unwrap();
    let asks = std::cell::Cell::new(0u64);
    let stopped = || {
        asks.set(asks.get() + 1);
        false
    };
    let mut consumed = 0;
    while let Some((name, records)) = jobs.next_job_batch(&g.shard, consumed, &stopped).unwrap() {
        consumed = g.engine(&name, records).unwrap();
        run(&mut own, &g.shard);
    }
    let job = g.job(7).unwrap();
    assert_eq!(
        (job.state, job.resolved),
        (DeleteJobState::Completed, Some(matches))
    );
    assert!(
        asks.get() <= 2 * (matches + killed),
        "{} asks to stop for {matches} matches and {killed} entries",
        asks.get()
    );
}

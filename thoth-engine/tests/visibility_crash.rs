//! Power cuts and I/O failures while the visibility worker publishes generations and resolves
//! a Delete job: recovery finds an old or a new generation, a rerun completes the job, nothing
//! once excluded becomes visible again, and the result equals an uninterrupted run's.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::{LogError, Shard};
use thoth_engine::search::{Filter, FilterValue, Searcher};
use thoth_engine::visibility::{
    submit_delete_job, VisibilityError, VisibilityStep, VisibilityWorker,
};
use thoth_format::{encode_payload, DocKey, PayloadEncoding, Put, RecordBody};

fn copy_dir(from: &Path, to: &Path) {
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

fn doc(pk: &str, tag: &str) -> RecordBody {
    RecordBody::Put(Put {
        pk: pk.into(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[(TAG, Value::Text(tag.into()))]),
    })
}

fn red() -> Filter {
    Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    }
}

/// Indexed documents, upserts and deletes the worker has not consumed, and a submitted job
/// over the red ones: the run publishes several generations, chunks the job and completes it.
fn template() -> Harness {
    let mut c = search_config(64);
    c.visibility.step_records = 9;
    c.visibility.consolidate_at_runs = 3;
    c.visibility.delete_chunk_keys = 3;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open(unsynced_fs());
    let s = searcher(&h, &shard);
    let docs: Vec<RecordBody> = (0..12)
        .map(|i| doc(&format!("pk-{i}"), if i % 3 == 0 { "blue" } else { "red" }))
        .collect();
    append(&shard, "a", docs).unwrap();
    for i in 0..6 {
        let mut b = vec![doc(&format!("pk-{}", i * 2), "red")];
        if i % 2 == 1 {
            b.push(delete(&format!("pk-{}", i + 6)));
        }
        append(&shard, &format!("u-{i}"), b).unwrap();
    }
    seal_now(&h, &shard);
    let mut d = deriver_for(&h, &shard, &s);
    loop {
        if d.step().unwrap() == thoth_engine::derived::Step::Idle {
            break;
        }
    }
    block_on(submit_delete_job(&shard, &h.config, 9, &red())).unwrap();
    h
}

fn fresh(t: &Harness) -> Harness {
    let h = harness_with(t.config.clone());
    copy_dir(&t.root, &h.root);
    h
}

/// Every Put of the log.
fn put_keys(shard: &Shard) -> Vec<DocKey> {
    puts_through(shard, u64::MAX)
        .into_iter()
        .map(|(seq, _)| DocKey {
            origin_shard_id: IDENTITY.shard_id,
            put_seq: seq,
        })
        .collect()
}

fn excluded(shard: &Shard) -> BTreeSet<DocKey> {
    let view = shard.search_view();
    put_keys(shard)
        .into_iter()
        .filter(|k| !view.is_current(*k).unwrap())
        .collect()
}

/// Seals what the active log holds, as `seal_now`, but gives up once the fault has cut power.
fn seal(h: &Harness, shard: &Shard, cut: &dyn Fn() -> bool) -> Result<(), String> {
    let committed = shard.committed_seq();
    h.clock.advance(h.config.log.seal_age);
    let started = std::time::Instant::now();
    while shard.packs().last().is_none_or(|p| p.last_seq != committed) {
        if cut() {
            return Err("cut while sealing".into());
        }
        if started.elapsed() > std::time::Duration::from_secs(60) {
            panic!("timed out waiting for the active log to seal");
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    Ok(())
}

/// Runs the worker until the job is complete and the generation reaches the log, sealing and
/// indexing whenever it is idle or waits; stops at the first error (a cut or a fault).
fn work(h: &Harness, shard: &Shard, cut: &dyn Fn() -> bool) -> Result<(), String> {
    let e = |e: &dyn std::fmt::Display| e.to_string();
    let s = Arc::new(Searcher::new(shard, definitions(), &h.config).map_err(|x| e(&x))?);
    let mut w =
        VisibilityWorker::new(shard, Some(Arc::clone(&s)), h.config.clone()).map_err(|x| e(&x))?;
    for _ in 0..200 {
        if w.step(shard).map_err(|x| e(&x))? != VisibilityStep::Idle {
            continue;
        }
        let m = shard.pin().manifest().clone();
        if m.visibility.pending_jobs.is_empty()
            && m.derived_checkpoints.visibility_seq >= shard.committed_seq()
        {
            return Ok(());
        }
        // After a power cut the writer cannot seal: stop rather than wait for it.
        if cut() {
            return Err("cut".into());
        }
        seal(h, shard, cut)?;
        let mut d = thoth_engine::derived::Deriver::new(
            shard,
            thoth_engine::derived::IndexBuildPool::new(&h.config),
            s.builders(),
            h.config.clone(),
        )
        .map_err(|x| e(&x))?;
        while d.step().map_err(|x| e(&x))? != thoth_engine::derived::Step::Idle {}
    }
    Err("the worker never went idle".into())
}

/// After recovery: what was excluded stays excluded, a rerun reaches `expected`, the job is
/// complete, get agrees, and GC leaves no visibility file unreferenced.
fn check(h: &Harness, fs: Arc<dyn Fs>, expected: &BTreeSet<DocKey>, what: &str) {
    let shard = h
        .try_open(fs.clone())
        .unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
    let recovered = excluded(&shard);
    assert!(recovered.is_subset(expected), "{what}: wrongly excluded");
    work(h, &shard, &|| false).unwrap_or_else(|e| panic!("{what}: rerun: {e}"));
    let after = excluded(&shard);
    assert!(recovered.is_subset(&after), "{what}: an exclusion was lost");
    assert_eq!(
        &after, expected,
        "{what}: the rerun reaches the same generation"
    );
    assert_eq!(
        shard.pin().manifest().visibility.completed_jobs,
        [9],
        "{what}"
    );
    for i in 0..12 {
        let pk = format!("pk-{i}");
        if let Some(r) = shard.get(pk.as_bytes()).unwrap() {
            assert!(
                !after.contains(&r.doc_key),
                "{what}: get returns excluded {pk}"
            );
        }
    }
    shard.publish(Default::default()).unwrap();
    shard.publish(Default::default()).unwrap();
    shard.gc().unwrap();
    let listed: Vec<String> = shard
        .pin()
        .manifest()
        .visibility
        .files()
        .map(|r| r.path())
        .collect();
    for n in std::fs::read_dir(h.root.join("visibility")).unwrap() {
        let n = n.unwrap().file_name().into_string().unwrap();
        assert!(
            listed.contains(&format!("visibility/{n}")),
            "{what}: {n} left behind"
        );
    }
    // ds2.39: the job's keys left the PK directory, so compacting every Pack reclaims every
    // Put of a key get says is gone, and neither that nor a PK directory rebuilt from the log
    // changes a get.
    let gets = |shard: &Shard| -> Vec<Option<DocKey>> {
        (0..12)
            .map(|i| {
                let pk = format!("pk-{i}");
                shard.get(pk.as_bytes()).unwrap().map(|r| r.doc_key)
            })
            .collect()
    };
    let before = gets(&shard);
    shard.flush_pk_directory().unwrap();
    let ids: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    shard
        .compact_packs(&ids)
        .unwrap_or_else(|e| panic!("{what}: compaction: {e}"));
    assert_eq!(gets(&shard), before, "{what}: after compaction");
    let sealed = shard.packs().last().unwrap().last_seq;
    for (seq, put) in puts_through(&shard, sealed) {
        let i: usize = std::str::from_utf8(&put.pk).unwrap()[3..].parse().unwrap();
        assert!(before[i].is_some(), "{what}: Seq {seq} of gone pk-{i} kept");
    }
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived").join("directories")).unwrap();
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: rebuild: {e}"));
    assert_eq!(gets(&shard), before, "{what}: after a PK rebuild");
}

/// Opens the Shard on `fault`, arms it, runs the worker.
fn run(h: &Harness, fault: &Arc<FaultFs>, arm: impl FnOnce()) {
    let Ok(shard) = h.try_open(fault.clone()) else {
        return;
    };
    arm();
    let _ = work(h, &shard, &|| fault.crashed());
}

#[test]
fn a_crash_at_every_step_of_visibility_and_a_delete_job_recovers_without_resurrection() {
    let t = template();
    let (expected, points, counts) = {
        let h = fresh(&t);
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let mut before = Vec::new();
        let mut start = Vec::new();
        run(&h, &fault, || {
            before = fault
                .crash_points_seen()
                .iter()
                .map(|p| (p.clone(), fault.crash_point_hits(p)))
                .collect();
            start = OpKind::ALL
                .iter()
                .map(|&k| (k, fault.op_count(k)))
                .collect();
        });
        let points: Vec<(String, u64, u64)> = fault
            .crash_points_seen()
            .into_iter()
            .map(|p| {
                let base = before.iter().find(|(q, _)| *q == p).map_or(0, |(_, n)| *n);
                let n = fault.crash_point_hits(&p);
                (p, base, n - base)
            })
            .filter(|(_, _, n)| *n > 0)
            .collect();
        let counts: Vec<(OpKind, u64, u64)> = start
            .iter()
            .map(|&(k, base)| (k, base, fault.op_count(k) - base))
            .collect();
        let shard = h.open(unsynced_fs());
        let expected = excluded(&shard);
        assert_eq!(shard.pin().manifest().visibility.completed_jobs, [9]);
        assert!(expected.len() > 6, "{expected:?}");
        (expected, points, counts)
    };
    for p in [
        "visibility.runs_synced",
        "visibility.published",
        "visibility.directory_applied",
        "visibility.consolidated",
        "commit.synced",
        "manifest.synced",
    ] {
        assert!(
            points.iter().any(|(q, _, _)| q == p),
            "{p} not reached: {points:?}"
        );
    }
    let mut cuts = 0;
    for (point, base, n) in &points {
        for nth in 1..=*n {
            let h = fresh(&t);
            let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), nth));
            run(&h, &fault, || fault.arm_crash_point_at(point, base + nth));
            assert!(fault.crashed(), "{point} #{nth}");
            check(&h, fault.recover(), &expected, &format!("{point} #{nth}"));
            cuts += 1;
        }
    }
    for (op, base, n) in &counts {
        if ![
            OpKind::Create,
            OpKind::Append,
            OpKind::SyncData,
            OpKind::Rename,
            OpKind::SyncDir,
        ]
        .contains(op)
        {
            continue;
        }
        // A spread of each kind: every named point above already cuts each step's boundaries.
        let stride = if *op == OpKind::Append { 8 } else { 3 };
        for nth in (1..=*n).step_by(stride) {
            let h = fresh(&t);
            let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), nth));
            run(&h, &fault, || fault.crash_at(*op, base + nth));
            check(&h, fault.recover(), &expected, &format!("{op:?} #{nth}"));
            cuts += 1;
        }
    }
    eprintln!("{cuts} power cuts checked");
}

#[test]
fn a_failed_write_while_publishing_a_generation_publishes_nothing_and_a_reopen_recovers() {
    let t = template();
    let expected = {
        let h = fresh(&t);
        let shard = h.open(unsynced_fs());
        work(&h, &shard, &|| false).unwrap();
        excluded(&shard)
    };
    let mut failed = 0;
    for op in [OpKind::SyncData, OpKind::Rename, OpKind::SyncDir] {
        for nth in 1..=4 {
            let h = fresh(&t);
            let fault = Arc::new(FaultFs::new(unsynced_fs()));
            let shard = h.try_open(fault.clone()).unwrap();
            let manifest = shard.pin().manifest().manifest_id;
            fault.fail_at(op, fault.op_count(op) + nth);
            let first = work(&h, &shard, &|| false);
            let what = format!("{op:?} #{nth}");
            if first.is_err() {
                failed += 1;
                // A failed sync is final for the store that saw it (S3): reopen.
                let excluded_before = excluded(&shard);
                assert!(excluded_before.is_subset(&expected), "{what}");
                assert!(shard.pin().manifest().manifest_id >= manifest);
                drop(shard);
                let shard = h.try_open(fault.clone()).unwrap();
                work(&h, &shard, &|| false).unwrap_or_else(|e| panic!("{what}: after reopen: {e}"));
                assert_eq!(excluded(&shard), expected, "{what}");
            } else {
                assert_eq!(excluded(&shard), expected, "{what}");
            }
        }
    }
    assert!(failed >= 6, "faults fired in {failed} cases");
}

/// Review D3: a power cut after a generation is published but before the `vis` keyspace is
/// applied leaves `vis` behind the manifest, and the reopened worker replays that range from
/// the log. A compaction run in between must keep every Put the replay needs: if it dropped
/// X1 (dead by the PK directory once X2 is durable there), the replay would never map pk-x to
/// X1, consuming X2 would exclude nothing, and Snapshot search would hold pk-x twice.
#[test]
fn compaction_between_a_cut_and_the_workers_replay_keeps_what_the_replay_needs() {
    let h = harness_with(search_config(64));
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = h.try_open(fault.clone()).unwrap();
    append(&shard, "a", vec![doc("pk-x", "red"), doc("pk-y", "red")]).unwrap();
    seal_now(&h, &shard);
    let x1 = shard.get(b"pk-x").unwrap().unwrap().doc_key;
    fault.arm_crash_point_at("visibility.published", 1);
    let s = Arc::new(searcher(&h, &shard));
    let mut w = VisibilityWorker::new(&shard, Some(s), h.config.clone()).unwrap();
    assert!(w.step(&shard).is_err() && fault.crashed());
    drop((w, shard));

    let shard = h.try_open(fault.recover()).unwrap();
    let m = shard.pin().manifest().clone();
    assert!(
        m.derived_checkpoints.visibility_seq >= x1.put_seq,
        "the generation consuming X1 was published before the cut"
    );
    append(&shard, "b", vec![doc("pk-x", "blue")]).unwrap();
    seal_now(&h, &shard);
    shard.flush_pk_directory().unwrap();
    let x2 = shard.get(b"pk-x").unwrap().unwrap().doc_key;
    let packs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    // Refused or partial is fine; dropping X1 before the replay is not.
    let early = shard.compact_packs(&packs);
    eprintln!("compaction before the replay: {early:?}");
    work(&h, &shard, &|| false).unwrap();
    // Index X2, so X1's deferred exclusion counts, and let the worker activate it.
    let s = Arc::new(searcher(&h, &shard));
    let mut d = deriver_for(&h, &shard, &s);
    while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
    let mut w = VisibilityWorker::new(&shard, Some(s), h.config.clone()).unwrap();
    while w.step(&shard).unwrap() != VisibilityStep::Idle {}
    let view = shard.search_view();
    assert!(view.is_current(x2).unwrap());
    assert!(
        !view.is_current(x1).unwrap(),
        "X1 resurrected next to X2: the replay missed a Put compaction dropped"
    );
    // Caught up and durable: the same compaction may now drop X1, and nothing changes.
    shard.compact_packs(&packs).unwrap();
    let view = shard.search_view();
    assert!(view.is_current(x2).unwrap() && !view.is_current(x1).unwrap());
}

/// As above, compacting only the first Pack, which the horizon admits unless `vis_durable`
/// starts from the manifest's `visibility_seq` instead of the `vis` keyspace at open.
#[test]
fn compacting_the_first_pack_between_a_cut_and_the_replay_keeps_what_the_replay_needs() {
    let h = harness_with(search_config(64));
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = h.try_open(fault.clone()).unwrap();
    append(&shard, "a", vec![doc("pk-x", "red"), doc("pk-y", "red")]).unwrap();
    seal_now(&h, &shard);
    let x1 = shard.get(b"pk-x").unwrap().unwrap().doc_key;
    fault.arm_crash_point_at("visibility.published", 1);
    let s = Arc::new(searcher(&h, &shard));
    let mut w = VisibilityWorker::new(&shard, Some(s), h.config.clone()).unwrap();
    assert!(w.step(&shard).is_err() && fault.crashed());
    drop((w, shard));

    let shard = h.try_open(fault.recover()).unwrap();
    let m = shard.pin().manifest().clone();
    assert!(
        m.derived_checkpoints.visibility_seq >= x1.put_seq,
        "the generation consuming X1 was published before the cut"
    );
    append(&shard, "b", vec![doc("pk-x", "blue")]).unwrap();
    seal_now(&h, &shard);
    shard.flush_pk_directory().unwrap();
    let x2 = shard.get(b"pk-x").unwrap().unwrap().doc_key;
    let packs: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    // Refused or partial is fine; dropping X1 before the replay is not.
    assert!(packs.len() > 1, "{packs:?}");
    let _ = shard.compact_packs(&packs[..1]);
    work(&h, &shard, &|| false).unwrap();
    // Index X2, so X1's deferred exclusion counts, and let the worker activate it.
    let s = Arc::new(searcher(&h, &shard));
    let mut d = deriver_for(&h, &shard, &s);
    while d.step().unwrap() != thoth_engine::derived::Step::Idle {}
    let mut w = VisibilityWorker::new(&shard, Some(s), h.config.clone()).unwrap();
    while w.step(&shard).unwrap() != VisibilityStep::Idle {}
    let view = shard.search_view();
    assert!(view.is_current(x2).unwrap());
    assert!(
        !view.is_current(x1).unwrap(),
        "X1 resurrected next to X2: the replay missed a Put compaction dropped"
    );
    // Caught up and durable: the same compaction may now drop X1, and nothing changes.
    shard.compact_packs(&packs).unwrap();
    let view = shard.search_view();
    assert!(view.is_current(x2).unwrap() && !view.is_current(x1).unwrap());
}

/// The `vis` keyspace is applied only after its generation is durable, so one ahead of the
/// manifest means the manifest went back (damage, a restored copy). Rebuilding it from the log
/// would miss the Puts compaction has dropped since, so the worker refuses to start instead.
#[test]
fn a_visibility_directory_ahead_of_the_manifest_is_refused_never_rebuilt() {
    let mut c = search_config(64);
    c.visibility.step_records = 2;
    c.validate().unwrap();
    let h = harness_with(c);
    let shard = h.open(unsynced_fs());
    let docs = (0..4).map(|i| doc(&format!("pk-{i}"), "red")).collect();
    append(&shard, "a", docs).unwrap();
    let seq = |s: &Shard| s.pin().manifest().derived_checkpoints.visibility_seq;
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    w.step(&shard).unwrap();
    let (first, current) = (seq(&shard), std::fs::read(h.root.join("CURRENT")).unwrap());
    while w.step(&shard).unwrap() != VisibilityStep::Idle {}
    assert!(seq(&shard) > first);
    drop((w, shard));
    // The manifest goes back a generation; `vis` stays applied through the later one.
    std::fs::write(h.root.join("CURRENT"), current).unwrap();
    let shard = h.open(unsynced_fs());
    assert_eq!(seq(&shard), first);
    let r = VisibilityWorker::new(&shard, None, h.config.clone());
    assert!(
        matches!(r, Err(VisibilityError::Log(LogError::Inconsistent { .. }))),
        "{:?}",
        r.err()
    );
}

/// The Shard's own worker meets a `vis` keyspace ahead of the manifest: only a reopened Shard
/// clears that, so it stops after one failure instead of retrying every interval (VG9).
#[test]
fn the_shards_worker_stops_on_a_visibility_directory_ahead_of_the_manifest() {
    use thoth_engine::log::metric_names;
    use thoth_engine::telemetry::Telemetry;
    let mut c = search_config(64);
    c.visibility.step_records = 2;
    c.validate().unwrap();
    let mut h = harness_with(c);
    let shard = h.open(unsynced_fs());
    append(
        &shard,
        "a",
        (0..4).map(|i| doc(&format!("pk-{i}"), "red")).collect(),
    )
    .unwrap();
    let mut w = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    w.step(&shard).unwrap();
    let current = std::fs::read(h.root.join("CURRENT")).unwrap();
    while w.step(&shard).unwrap() != VisibilityStep::Idle {}
    drop((w, shard));
    std::fs::write(h.root.join("CURRENT"), current).unwrap();
    h.config.visibility.interval = std::time::Duration::from_millis(1);
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(unsynced_fs()));
    let label = IDENTITY.label();
    let failures = || {
        telemetry
            .snapshot()
            .counter(
                metric_names::VISIBILITY_FAILURES,
                &[("shard", label.as_str())],
            )
            .unwrap_or(0)
    };
    eventually("the worker's failure", || failures() >= 1);
    // At 1 ms, a retrying worker would fail dozens of times by now.
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert_eq!(failures(), 1);
    drop(shard);
}

/// The keys current in Snapshot search once the Shard's own worker caught up on four Puts, a
/// delete and an upsert; with `fail`, its first step fails between publishing a generation and
/// applying `vis`. Also returns the worker's failure count.
fn background_run(fail: bool) -> (BTreeSet<DocKey>, Option<u64>) {
    use thoth_engine::log::metric_names;
    use thoth_engine::telemetry::Telemetry;
    let mut c = search_config(64);
    c.visibility.step_records = 2;
    c.visibility.interval = std::time::Duration::from_millis(1);
    c.validate().unwrap();
    let h = harness_with(c);
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    if fail {
        fault.fail_crash_point_at("visibility.published", 1);
    }
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open(fault.clone()));
    append(
        &shard,
        "a",
        (0..4).map(|i| doc(&format!("pk-{i}"), "red")).collect(),
    )
    .unwrap();
    append(&shard, "b", vec![delete("pk-1"), doc("pk-2", "blue")]).unwrap();
    eventually("the worker catches up", || {
        shard.pin().manifest().derived_checkpoints.visibility_seq == shard.committed_seq()
    });
    assert!(!fault.crashed());
    let view = shard.search_view();
    let current = put_keys(&shard)
        .into_iter()
        .filter(|k| view.is_current(*k).unwrap())
        .collect();
    let label = IDENTITY.label();
    let failures = telemetry.snapshot().counter(
        metric_names::VISIBILITY_FAILURES,
        &[("shard", label.as_str())],
    );
    (current, failures)
}

/// A step of the Shard's own worker fails between publishing a generation and applying `vis`:
/// it reopens, `recover` replays the generation forward, and it excludes exactly what an
/// uninterrupted run does (VG9).
#[test]
fn the_shards_worker_reopens_after_a_step_fails_before_applying_vis() {
    let (expected, none) = background_run(false);
    assert_eq!(none.unwrap_or(0), 0);
    let (current, failures) = background_run(true);
    assert_eq!(failures, Some(1), "the injected failure, once");
    assert_eq!(current, expected);
    assert_eq!(
        expected.len(),
        4,
        "pk-1 deleted; pk-2's old Revision waits for indexing"
    );
}

/// Worker A publishes a generation and fails before applying `vis` (notes/41 #6). Neither A
/// nor B, opened before, may step from the manifest with `vis` behind it: X2 would miss its
/// predecessor X1, and deleting the key would leave X1 visible. Each step replays `vis`
/// forward first, so both step on without a reopen.
#[test]
fn live_workers_replay_a_failed_vis_apply_before_stepping_on() {
    let h = harness_with(search_config(64));
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let shard = h.open(fault.clone());
    append(&shard, "a", vec![doc("pk-x", "red")]).unwrap();
    let mut b = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    let mut a = VisibilityWorker::new(&shard, None, h.config.clone()).unwrap();
    fault.fail_crash_point_at("visibility.published", 1);
    assert!(a.step(&shard).is_err() && !fault.crashed());
    append(&shard, "b", vec![doc("pk-x", "blue")]).unwrap();
    while b.step(&shard).unwrap() != VisibilityStep::Idle {}
    append(&shard, "c", vec![delete("pk-x")]).unwrap();
    while a.step(&shard).unwrap() != VisibilityStep::Idle {}
    assert_eq!(
        shard.pin().manifest().derived_checkpoints.visibility_seq,
        shard.committed_seq()
    );
    let view = shard.search_view();
    let shown: Vec<DocKey> = put_keys(&shard)
        .into_iter()
        .filter(|k| view.is_current(*k).unwrap())
        .collect();
    assert!(shown.is_empty(), "a deleted key shows: {shown:?}");
}

//! A Move's bootstrap copy of a Shard (docs/design/clustering-design.md section 8.1): `Shard::export`
//! pins the Manifest and snapshots the `ops`, `pk` and `vis` keyspaces under the visibility
//! turn; `Engine::import_shard` loads them, the Manifest's files and the Canonical log's frames
//! past them into another Engine, where they open as the same Shard. The cross-Node copy of the
//! files is thoth-ng-yyyx.37; here they are copied on the local filesystem. The frames come from
//! `Shard::ship_log`, whole while the export's retention pin is held (INVARIANTS CL9).
mod common;
use ciborium::Value;
use common::derived::seal_now;
use common::search::*;
use common::*;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::derived::Step;
use thoth_engine::fs::{FaultFs, Fs};
use thoth_engine::log::{
    Ack, AppendError, Directory, Engine, LogError, SearchView, Shard, ShardExport,
};
use thoth_engine::manifest::{Manifest, ReplicaRole, ReplicaState};
use thoth_engine::search::{FieldBoost, Filter, FilterValue, Query, Searcher, TextQuery};
use thoth_engine::visibility::{submit_delete_job, VisibilityStep, VisibilityWorker};
use thoth_format::{encode_payload, LogRecord, PayloadEncoding, Put, RecordBody};

const MOVE: &str = "move-1";

/// One directory keyspace's entries, in key order.
type Entries = Vec<(Vec<u8>, Vec<u8>)>;

/// What an import needs, read out of a [`ShardExport`] once, for imports run many times.
struct Copied {
    manifest: Manifest,
    through: u64,
    directories: [Entries; 3],
    frames: Vec<LogRecord>,
}

fn entries(export: &ShardExport, d: Directory) -> Entries {
    let scan = |after: Option<&[u8]>| -> Entries {
        let scan = export.scan(d, after).map(|e| {
            let (k, v) = e.unwrap();
            (k.as_ref().to_vec(), v.as_ref().to_vec())
        });
        scan.collect()
    };
    let all = scan(None);
    // A scan begun past a key reads what follows it.
    if let Some((first, _)) = all.first() {
        assert_eq!(scan(Some(first)), all[1..], "{d:?}");
    }
    all
}

/// The frames from the export's Manifest's last Pack + 1 through its committed Seq.
fn frames(src: &Shard, export: &ShardExport) -> Vec<LogRecord> {
    let from = export.manifest().canonical_checkpoint() + 1;
    let mut frames = src.ship_log(from, u64::MAX).unwrap();
    // `L` ends a Batch: what follows it the source committed after the export.
    frames.retain(|r| r.seq <= export.through());
    frames
}

fn copied(src: &Shard, export: &ShardExport) -> Copied {
    Copied {
        manifest: export.manifest().clone(),
        through: export.through(),
        directories: Directory::ALL.map(|d| entries(export, d)),
        frames: frames(src, export),
    }
}

/// Copies every file `m` names from `src_root` to `dst`.
fn copy_files(src_root: &Path, m: &Manifest, dst: &Path) {
    for rel in m.files() {
        let to = dst.join(&rel);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::copy(src_root.join(&rel), to).unwrap();
    }
}

/// Imports `export` of `src` (rooted at `src_root`) at `dst` into `engine`, streaming each
/// directory from the export's snapshot.
fn import(
    src: &Shard,
    src_root: &Path,
    export: &ShardExport,
    engine: &Engine,
    fs: Arc<dyn Fs>,
    dst: &Path,
) -> Result<(), LogError> {
    let m = export.manifest();
    let mut import = engine.import_shard(fs, dst, m.clone(), export.through())?;
    copy_files(src_root, m, dst);
    for d in Directory::ALL {
        import.load_directory(d, export.scan(d, None))?;
    }
    import.finish(frames(src, export).into_iter().map(Ok))
}

/// [`import`] from a [`Copied`].
fn import_copied(
    c: &Copied,
    src_root: &Path,
    engine: &Engine,
    fs: Arc<dyn Fs>,
    dst: &Path,
) -> Result<(), LogError> {
    let mut import = engine.import_shard(fs, dst, c.manifest.clone(), c.through)?;
    copy_files(src_root, &c.manifest, dst);
    for (d, entries) in Directory::ALL.into_iter().zip(&c.directories) {
        import.load_directory(d, entries.iter().map(|(k, v)| Ok((k, v))))?;
    }
    import.finish(c.frames.iter().cloned().map(Ok))
}

fn applied(entries: &Entries) -> u64 {
    let m = entries.iter().find(|(k, _)| k == b"m");
    m.map_or(0, |(_, v)| u64::from_le_bytes(v[..].try_into().unwrap()))
}

/// What makes the copy open as the source answered (design 8.1): `ops` and `pk` (one fjall
/// batch) not past the frames, `vis` not past the Manifest's visibility_seq, nor that past them.
fn check(export: &ShardExport) {
    let [ops, pk, vis] = Directory::ALL.map(|d| applied(&entries(export, d)));
    let visibility_seq = export.manifest().derived_checkpoints.visibility_seq;
    assert_eq!(ops, pk, "the directories are applied in one fjall batch");
    assert!(pk <= export.through(), "{pk} > {}", export.through());
    assert!(vis <= visibility_seq, "vis {vis} ahead of {visibility_seq}");
    assert!(visibility_seq <= export.through());
}

fn doc(pk: &str, n: u64) -> RecordBody {
    const WORDS: [&str; 7] = ["alpha", "beta", "gamma", "delta", "eps", "zeta", "eta"];
    let word = |i: u64| WORDS[(i % 7) as usize];
    RecordBody::Put(Put {
        pk: pk.into(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[
            (TITLE, Value::Text(format!("{} {}", word(n), word(n / 3)))),
            (BODY, Value::Text(format!("fox {} {pk}", word(n / 5)))),
            (TAG, Value::Text(["red", "blue"][(n % 2) as usize].into())),
        ]),
    })
}

fn queries() -> Vec<Query> {
    let text = |t: &str, fields: &[u16]| TextQuery {
        text: t.into(),
        fields: fields
            .iter()
            .map(|&field_id| FieldBoost {
                field_id,
                boost: 1.0 + f64::from(field_id),
            })
            .collect(),
    };
    let tag = |t: &str| Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text(t.into()),
    };
    vec![
        Query {
            text: Some(text("fox", &[BODY])),
            top_k: 10_000,
            ..Default::default()
        },
        Query {
            text: Some(text("alpha gamma eta", &[TITLE, BODY])),
            top_k: 50,
            ..Default::default()
        },
        Query {
            filter: Some(tag("red")),
            top_k: 10_000,
            ..Default::default()
        },
        Query {
            text: Some(text("beta delta", &[TITLE])),
            filter: Some(tag("blue")),
            top_k: 10_000,
            ..Default::default()
        },
    ]
}

/// The destination's searches answer as the source's did through the copied Manifest.
fn assert_searches_match(src: &Searcher, view: &SearchView, dst_searcher: &Searcher, dst: &Shard) {
    let dst_view = dst.search_view();
    let hits = |s: &Searcher, v: &SearchView, q: &Query| -> Vec<(u64, u64)> {
        let r = s.search(v, q).unwrap();
        r.hits
            .iter()
            .map(|h| (h.doc_key.put_seq, h.score.to_bits()))
            .collect()
    };
    for q in queries() {
        let want = hits(src, view, &q);
        assert!(!want.is_empty(), "{q:?} finds something");
        assert_eq!(hits(dst_searcher, &dst_view, &q), want, "{q:?}");
    }
}

/// One acknowledged Batch.
#[derive(Clone)]
struct Written {
    op_id: String,
    mutations: Vec<RecordBody>,
    ack: Ack,
}

/// Each Primary key's Current revision `(put_seq, Put)` after the Batches through `through`;
/// `None` for one deleted, or written only later.
type State = BTreeMap<Vec<u8>, Option<(u64, Put)>>;

fn state_at(written: &[Written], through: u64) -> State {
    let mut state = BTreeMap::new();
    let mut batches: Vec<&Written> = written.iter().collect();
    batches.sort_by_key(|w| w.ack.first_seq);
    for w in batches {
        for (i, m) in w.mutations.iter().enumerate() {
            let seq = w.ack.first_seq + 1 + i as u64;
            let (pk, now) = match m {
                RecordBody::Put(p) => (&p.pk, Some((seq, p.clone()))),
                RecordBody::DeleteById { pk } => (pk, None),
                _ => unreachable!(),
            };
            let entry = state.entry(pk.clone()).or_insert(None);
            if w.ack.last_seq <= through {
                *entry = now;
            }
        }
    }
    state
}

fn assert_gets_match(dst: &Shard, state: &State) {
    for (pk, want) in state {
        let got = dst.get(pk).unwrap().map(|r| (r.doc_key.put_seq, r.payload));
        let want = want.as_ref().map(|(seq, p)| (*seq, p.payload.clone()));
        assert_eq!(got, want, "{}", String::from_utf8_lossy(pk));
    }
}

/// Sets the flag when dropped, also by a panic, so the scope's threads stop.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn write(src: &Shard, written: &Mutex<Vec<Written>>, n: u64, keys: u64) {
    let mutations = (0..1 + n % 4)
        .map(|i| {
            let pk = format!("pk-{:03}", (n * 7 + i * 13) % keys);
            match (n + i) % 9 {
                0 => RecordBody::DeleteById { pk: pk.into() },
                _ => doc(&pk, n),
            }
        })
        .collect::<Vec<_>>();
    let op_id = format!("w-{n}");
    let ack = append(src, &op_id, mutations.clone()).unwrap();
    (written.lock().unwrap()).push(Written {
        op_id,
        mutations,
        ack,
    });
}

/// A Batch through `wait` on a Shard that admits it at once.
fn retry(dst: &Shard, w: &Written) -> Result<thoth_engine::log::Appended, AppendError> {
    let wait = Duration::from_secs(30);
    block_on(dst.append_batch_within(w.op_id.clone().into(), w.mutations.clone(), wait))
}

/// Criteria 1 to 4: an export taken while the Shard is written to, sealed, derived and its
/// visibility worker steps, imported into an Engine that never held the Shard, opens and
/// answers every get, search and Op id lookup as the source did: gets and Op ids at the
/// shipped log's end, searches through the pinned Manifest. Made the Primary Replica, it
/// deduplicates every retried Op id the source applied and carries on.
#[test]
fn an_export_taken_under_writes_imports_into_another_engine_and_answers_as_the_source_did() {
    const KEYS: u64 = 300;
    let mut c = search_config(64);
    // The Shard's own visibility worker steps beside the export.
    c.visibility.interval = Duration::from_millis(1);
    c.visibility.apply_interval = Duration::from_millis(1);
    c.validate().unwrap();
    let h = harness_with(c);
    let src = h.open(unsynced_fs());
    let s = searcher(&h, &src);
    let written = Mutex::new(Vec::new());
    // A history the Manifest carries compacted: rewrites, deletes, Segments, a compaction.
    for n in 0..400 {
        write(&src, &written, n, KEYS);
    }
    let mut d = deriver_for(&h, &src, &s);
    derive_all(&mut d, &src);
    flush_for_compaction(&src, &h.config);
    let mut compacted = 0;
    while let thoth_engine::log::CompactionOutcome::Compacted(_) = src.compact().unwrap() {
        compacted += 1;
    }
    assert!(compacted > 0, "the pinned Manifest holds compacted Packs");

    let (stop, deriving) = (AtomicBool::new(false), AtomicBool::new(true));
    let dst = h.root.with_file_name("replica");
    let engine = Engine::open(
        &h.root.with_file_name("replica-directories"),
        h.config.clone(),
    );
    let engine = engine.unwrap();
    let (view, export) = std::thread::scope(|scope| {
        let _stop = StopOnDrop(&stop);
        scope.spawn(|| {
            for n in 400.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                write(&src, &written, n, KEYS);
            }
        });
        let deriver = scope.spawn(|| {
            while deriving.load(Ordering::Relaxed) && !stop.load(Ordering::Relaxed) {
                if matches!(d.step().unwrap(), Step::Idle | Step::BackedOff) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        });
        let batches = || written.lock().unwrap().len();
        eventually("writes under way", || batches() >= 600);
        // The turn keeps every export lined up while the visibility worker steps.
        for i in 0..20 {
            let holder = format!("probe-{i}");
            check(&src.export(&holder).unwrap());
            src.release_retention_pin(&holder).unwrap();
        }
        // The source's search through the pinned Manifest is what the copy must answer: a view
        // of the same Manifest, taken before the pin with nothing published between. Writes and
        // seals go on; Segments and generations change only as the source's search would see.
        deriving.store(false, Ordering::Relaxed);
        deriver.join().unwrap();
        let (view, export) = loop {
            let view = src.search_view();
            let export = src.export(MOVE).unwrap();
            if view.manifest().manifest_id == export.manifest().manifest_id {
                break (view, export);
            }
            drop(export);
            src.release_retention_pin(MOVE).unwrap();
        };
        assert_eq!(**view.manifest(), *export.manifest(), "the pinned Manifest");
        check(&export);
        eventually("more writes after the export", || {
            batches() >= 900 && src.committed_seq() > export.through()
        });
        // Imported while the source is still written to.
        import(&src, &h.root, &export, &engine, unsynced_fs(), &dst).unwrap();
        (view, export)
    });
    // Its holder is done with it.
    src.release_retention_pin(MOVE).unwrap();
    assert!(src.retention_pins().is_empty());
    let written = written.into_inner().unwrap();
    // The frames past the copied Packs hold Seqs the directories and the generation consumed.
    assert!(export.manifest().canonical_checkpoint() < export.through());

    let replica = engine
        .open_shard(unsynced_fs(), &dst, IDENTITY, h.clock.clone())
        .unwrap();
    assert_eq!(
        replica.replica(),
        ReplicaState {
            role: ReplicaRole::SecondaryReplica,
            primary_term: 0
        },
        "a copy is a Secondary Replica until a hand-over"
    );
    assert_eq!(replica.committed_seq(), export.through());
    // The visibility state recovers to the pinned Manifest without a refusal.
    VisibilityWorker::new(&replica, None, h.config.clone()).unwrap();
    let rs = Searcher::new(&replica, definitions(), &h.config).unwrap();
    assert_searches_match(&s, &view, &rs, &replica);
    assert_gets_match(&replica, &state_at(&written, export.through()));

    // The hand-over: made the Primary Replica under the next Primary term, it finds every
    // Batch through the export recorded with its Ack, and the next one is new.
    let primary = ReplicaState {
        role: ReplicaRole::PrimaryReplica,
        primary_term: 1,
    };
    block_on(replica.set_replica(primary)).unwrap();
    let mut ordered: Vec<Written> = written;
    ordered.sort_by_key(|w| w.ack.first_seq);
    let (through, after): (Vec<Written>, Vec<Written>) =
        (ordered.into_iter()).partition(|w| w.ack.last_seq <= export.through());
    for w in &through {
        let r = retry(&replica, w).unwrap();
        assert!(r.deduped && r.ack == w.ack, "{}", w.op_id);
    }
    let r = retry(&replica, &after[0]).unwrap();
    assert!(!r.deduped && r.ack.first_seq > export.through());
    let mut history = through;
    history.push(Written {
        ack: r.ack,
        ..after[0].clone()
    });

    // The Replica carries on with its own workers: once its Segments and its generation cover
    // its log, a search sees exactly the live Revisions.
    seal_now(&h, &replica);
    derive_all(&mut deriver_for(&h, &replica, &rs), &replica);
    let state = state_at(&history, r.ack.last_seq);
    assert_gets_match(&replica, &state);
    for tag in ["red", "blue"] {
        let f = Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text(tag.into()),
        };
        let q = Query {
            filter: Some(f.clone()),
            top_k: 10_000,
            ..Default::default()
        };
        let hits = rs.search(&replica.search_view(), &q).unwrap().hits;
        let mut got: Vec<u64> = hits.iter().map(|h| h.doc_key.put_seq).collect();
        let live = state.values().flatten().filter(|(_, p)| matches(&f, p));
        let mut want: Vec<u64> = live.map(|(seq, _)| *seq).collect();
        got.sort_unstable();
        want.sort_unstable();
        assert_eq!(got, want, "{tag}");
    }
}

/// A compacted, derived and stepped Shard, quiescent: `(written, the source's Searcher)`.
fn history(h: &Harness, src: &Shard) -> (Vec<Written>, Searcher) {
    let s = searcher(h, src);
    let written = Mutex::new(Vec::new());
    for n in 0..200 {
        write(src, &written, n, 100);
    }
    derive_all(&mut deriver_for(h, src, &s), src);
    flush_for_compaction(src, &h.config);
    while let thoth_engine::log::CompactionOutcome::Compacted(_) = src.compact().unwrap() {}
    for n in 200..240 {
        write(src, &written, n, 100);
    }
    derive_all(&mut deriver_for(h, src, &s), src);
    (written.into_inner().unwrap(), s)
}

/// Criterion 3, the copy used and not rebuilt: an import opens on the exported keyspaces
/// byte for byte, with no directory caught up or rebuilt from the log (a rebuild answers the
/// same gets, so answers alone would not show it), and answers as the source did.
#[test]
fn an_import_opens_on_the_exported_keyspaces_byte_for_byte() {
    let h = harness_with(search_config(64));
    let src = h.open(unsynced_fs());
    let (written, s) = history(&h, &src);
    let view = src.search_view();
    let export = src.export(MOVE).unwrap();
    assert_eq!(**view.manifest(), *export.manifest());
    check(&export);
    let dst = h.root.with_file_name("replica");
    let mut config = h.config.clone();
    // Each Batch a catch-up replays would hit `ops.catch_up_flushed`.
    config.log.op_directory_catch_up_batches = 1;
    let engine = Engine::open(&h.root.with_file_name("replica-directories"), config).unwrap();
    import(&src, &h.root, &export, &engine, unsynced_fs(), &dst).unwrap();
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let replica = engine
        .open_shard(fault.clone(), &dst, IDENTITY, h.clock.clone())
        .unwrap();
    assert_eq!(fault.crash_point_hits("ops.catch_up_flushed"), 0);
    VisibilityWorker::new(&replica, None, h.config.clone()).unwrap();
    let opened = replica.export("check").unwrap();
    for d in Directory::ALL {
        assert!(entries(&opened, d) == entries(&export, d), "{d:?}");
    }
    let rs = Searcher::new(&replica, definitions(), &h.config).unwrap();
    assert_searches_match(&s, &view, &rs, &replica);
    assert_gets_match(&replica, &state_at(&written, export.through()));
}

/// An export whose `vis` is applied past the pinned Manifest's visibility_seq is refused and
/// its retention pin released: the copy's visibility worker would refuse it (VG3). The turn
/// keeps a step from overtaking the pin; a manifest fallback (M4) still can leave `vis` ahead.
#[test]
fn an_export_of_a_vis_ahead_of_its_manifest_is_refused_and_unpinned() {
    let h = harness();
    let src = h.open_real();
    append(&src, "a", vec![put("k", b"1")]).unwrap();
    settle(&src);
    // Held so no GC takes it before the fallback.
    let pin = src.pin();
    let behind = pin.manifest().manifest_id;
    append(&src, "b", vec![put("k", b"2")]).unwrap();
    settle(&src);
    assert!(src.view_manifest_id() > behind);
    drop((pin, src));
    std::fs::write(h.root.join("CURRENT"), format!("MANIFEST-{behind:06}\n")).unwrap();
    let src = h.open_real();
    assert_eq!(src.view_manifest_id(), behind);
    let r = src.export(MOVE);
    assert!(
        matches!(r, Err(LogError::Inconsistent { .. })),
        "{:?}",
        r.err()
    );
    assert!(src.retention_pins().is_empty());
    // A pin its holder held already is moved, and kept when the export is refused.
    src.take_retention_pin(MOVE).unwrap();
    let r = src.export(MOVE);
    assert!(matches!(r, Err(LogError::Inconsistent { .. })));
    assert_eq!(src.retention_pins().len(), 1);
}

/// A Move's source holds its pin from the Move's start: an export for that holder moves the pin
/// onto the committed Manifest, which it copies, keeping when the pin was first taken.
#[test]
fn an_export_moves_the_pin_its_holder_holds_onto_the_committed_manifest() {
    let h = harness();
    let src = h.open(unsynced_fs());
    append(&src, "a", vec![put("k", b"1")]).unwrap();
    settle(&src);
    let first = src.take_retention_pin(MOVE).unwrap();
    append(&src, "b", vec![put("k", b"2")]).unwrap();
    settle(&src);
    let export = src.export(MOVE).unwrap();
    check(&export);
    let pins = src.retention_pins();
    let [pin] = &pins[..] else { panic!("{pins:?}") };
    assert_eq!(
        (&pin.holder[..], pin.taken_at_ms),
        (MOVE, first.taken_at_ms)
    );
    assert_eq!(pin.manifest_id, export.manifest().manifest_id);
    assert!(pin.manifest_id > first.manifest_id);
    assert_eq!(export.through(), src.committed_seq());
}

/// An import refuses what would not open as the exported Shard, and leaves its marker.
#[test]
fn an_import_refuses_a_shard_directory_a_gap_in_its_frames_and_a_missing_directory() {
    let h = harness();
    let src = h.open(unsynced_fs());
    for i in 0..20 {
        append(&src, &format!("op-{i}"), vec![put(&format!("k{i}"), b"v")]).unwrap();
    }
    settle(&src);
    let export = src.export(MOVE).unwrap();
    let c = copied(&src, &export);
    let engine = Engine::open(&h.root.with_file_name("directories"), h.config.clone()).unwrap();
    let fs = unsynced_fs();
    let refused = |r: Result<(), LogError>| match r {
        Err(LogError::Inconsistent { reason, .. }) => reason,
        r => panic!("{r:?}"),
    };
    // The source's own directory holds a Shard.
    let r = engine.import_shard(fs.clone(), &h.root, c.manifest.clone(), c.through);
    assert!(refused(r.map(drop)).contains("a Shard is already here"));

    let dst = h.root.with_file_name("replica");
    let begin = || engine.import_shard(fs.clone(), &dst, c.manifest.clone(), c.through);
    let mut import = begin().unwrap();
    copy_files(&h.root, &c.manifest, &dst);
    for (d, e) in Directory::ALL.into_iter().zip(&c.directories).take(2) {
        import
            .load_directory(d, e.iter().map(|(k, v)| Ok((k, v))))
            .unwrap();
    }
    let unordered = c.directories[2].iter().rev().map(|(k, v)| Ok((k, v)));
    let r = import.load_directory(Directory::Visibility, unordered);
    assert!(refused(r).contains("out of order"));
    let r = import.finish(c.frames.iter().cloned().map(Ok));
    assert!(refused(r).contains("Visibility directory was not imported"));
    let opened = engine.open_shard(fs.clone(), &dst, IDENTITY, h.clock.clone());
    assert!(matches!(opened.err(), Some(LogError::Importing(_))));

    let mut import = begin().unwrap();
    for (d, e) in Directory::ALL.into_iter().zip(&c.directories) {
        import
            .load_directory(d, e.iter().map(|(k, v)| Ok((k, v))))
            .unwrap();
    }
    let gap = c.frames.iter().enumerate().filter(|(i, _)| *i != 3);
    let r = import.finish(gap.map(|(_, r)| Ok(r.clone())));
    assert!(refused(r).contains("expected"), "a gap in the frames");
    let opened = engine.open_shard(fs.clone(), &dst, IDENTITY, h.clock.clone());
    assert!(matches!(opened.err(), Some(LogError::Importing(_))));

    // Begun again, it starts over and finishes, removing what the attempts before left: a
    // partial copy of a file the Manifest it imports does not name.
    let partial = dst.join("docs/segments/doc-999999.pack.tmp");
    std::fs::create_dir_all(partial.parent().unwrap()).unwrap();
    std::fs::write(&partial, b"part of a file").unwrap();
    import_copied(&c, &h.root, &engine, fs.clone(), &dst).unwrap();
    assert!(!partial.exists());
    let replica = engine
        .open_shard(fs, &dst, IDENTITY, h.clock.clone())
        .unwrap();
    assert_eq!(
        replica.get(b"k7").unwrap().unwrap().payload,
        cbor_payload(b"v")
    );
}

/// The files under `dir`, in its subdirectories too.
fn files_under(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => files.extend(files_under(&path)),
            false => files.push(path),
        }
    }
    files
}

/// An import that did not finish, abandoned (`Engine::abandon_import`), leaves its directory
/// without a file and the identity's keyspaces empty, its marker removed last: a Shard opens
/// there empty, holding nothing the import loaded. With no import marked, it changes nothing.
#[test]
fn an_import_abandoned_leaves_a_directory_where_a_shard_opens_empty() {
    let h = harness();
    let src = h.open(unsynced_fs());
    for i in 0..20 {
        append(&src, &format!("op-{i}"), vec![put(&format!("k{i}"), b"v")]).unwrap();
    }
    settle(&src);
    let export = src.export(MOVE).unwrap();
    let c = copied(&src, &export);
    let engine = Engine::open(&h.root.with_file_name("directories"), h.config.clone()).unwrap();
    let fs = unsynced_fs();
    let dst = h.root.with_file_name("replica");
    let begin = engine.import_shard(fs.clone(), &dst, c.manifest.clone(), c.through);
    let mut import = begin.unwrap();
    copy_files(&h.root, &c.manifest, &dst);
    for (d, e) in Directory::ALL.into_iter().zip(&c.directories) {
        let entries = e.iter().map(|(k, v)| Ok((k, v)));
        import.load_directory(d, entries).unwrap();
    }
    drop(import);
    assert!(thoth_engine::log::importing(&*fs, &dst).unwrap());
    engine
        .abandon_import(fs.clone(), &dst, IDENTITY, 0)
        .unwrap();
    assert!(!thoth_engine::log::importing(&*fs, &dst).unwrap());
    assert_eq!(files_under(&dst), Vec::<std::path::PathBuf>::new());
    let opened = engine.open_shard(fs.clone(), &dst, IDENTITY, h.clock.clone());
    let replica = opened.unwrap();
    assert_eq!(replica.get(b"k7").unwrap(), None);
    assert_eq!(replica.op_id_record(b"op-7").unwrap(), None);
    append(&replica, "op-new", vec![put("k-new", b"v")]).unwrap();
    drop(replica);
    engine
        .abandon_import(fs.clone(), &dst, IDENTITY, 0)
        .unwrap();
    let replica = engine
        .open_shard(fs, &dst, IDENTITY, h.clock.clone())
        .unwrap();
    assert!(replica.get(b"k-new").unwrap().is_some());
}

/// An import that finished, its Shard opened and closed again, rejected
/// (`Engine::reject_import`), leaves its directory without a file and the identity's keyspaces
/// empty: a Shard opens there empty, holding nothing the import loaded.
#[test]
fn an_import_rejected_once_finished_leaves_a_directory_where_a_shard_opens_empty() {
    let h = harness();
    let src = h.open(unsynced_fs());
    for i in 0..20 {
        append(&src, &format!("op-{i}"), vec![put(&format!("k{i}"), b"v")]).unwrap();
    }
    settle(&src);
    let export = src.export(MOVE).unwrap();
    let c = copied(&src, &export);
    let engine = Engine::open(&h.root.with_file_name("directories"), h.config.clone()).unwrap();
    let (fs, dst) = (unsynced_fs(), h.root.with_file_name("replica"));
    import_copied(&c, &h.root, &engine, fs.clone(), &dst).unwrap();
    let open = || engine.open_shard(fs.clone(), &dst, IDENTITY, h.clock.clone());
    let replica = open().unwrap();
    assert!(replica.get(b"k7").unwrap().is_some());
    drop(replica);
    engine.reject_import(fs.clone(), &dst, IDENTITY, 0).unwrap();
    assert!(!thoth_engine::log::importing(&*fs, &dst).unwrap());
    assert_eq!(files_under(&dst), Vec::<std::path::PathBuf>::new());
    let replica = open().unwrap();
    assert_eq!(replica.get(b"k7").unwrap(), None);
    assert_eq!(replica.op_id_record(b"op-7").unwrap(), None);
}

/// Two Replica generations of one replicated Shard are open at once in one Engine, each on
/// keyspaces of its own, generation 0's named as every Shard's (INVARIANTS RS7): a Shard snapshot
/// installs beside the generation its Replica serves. A generation's close hook runs once its
/// last handle went and removes it whole, the other untouched; a drop removes every
/// generation's keyspaces.
#[test]
fn two_replica_generations_are_open_at_once_and_each_is_removed_apart() {
    let h = harness();
    let fs: Arc<dyn Fs> = Arc::new(thoth_engine::fs::RealFs);
    let db = h.root.with_file_name("directories");
    let engine = Engine::open(&db, h.config.clone()).unwrap();
    let open = |root: &Path, g| {
        engine.open_replica_generation(fs.clone(), root, (IDENTITY, g), h.clock.clone())
    };
    let src = open(&h.root, 0).unwrap();
    let retention = 3_600_000;
    let prepared = src.prepare_replicated(b"op-1".to_vec(), vec![put("k", b"v")], 1, retention);
    let committed = thoth_engine::log::CommittedBatch {
        entry: thoth_format::EntryId {
            primary_term: 1,
            index: 1,
        },
        proposed_at_ms: 1,
        op_id_retention_ms: retention,
        batch: prepared.unwrap().0,
    };
    block_on(src.apply_committed(committed)).unwrap();
    src.publish(Default::default()).unwrap();
    let export = src.export(MOVE).unwrap();
    let m = export.manifest().clone();
    let gen1 = h.root.join("gen-1");
    // Refused before: the identity was open.
    let mut import =
        (engine.import_generation(fs.clone(), &gen1, m.clone(), export.through(), 1)).unwrap();
    copy_files(&h.root, &m, &gen1);
    for d in Directory::ALL {
        import.load_directory(d, export.scan(d, None)).unwrap();
    }
    import
        .finish(frames(&src, &export).into_iter().map(Ok))
        .unwrap();
    drop(export);
    let copy = open(&gen1, 1).unwrap();
    assert_eq!((src.generation(), copy.generation()), (0, 1));
    assert_eq!(copy.get(b"k").unwrap(), src.get(b"k").unwrap());
    assert!(matches!(open(&gen1, 1), Err(LogError::AlreadyOpen(_))));
    assert!(matches!(
        engine.remove_generation(IDENTITY, 1),
        Err(LogError::AlreadyOpen(_))
    ));
    // Its close hook runs once it has released the identity: its generation is removed whole.
    let (removed, e) = (Arc::new(Mutex::new(None)), engine.clone());
    let r = Arc::clone(&removed);
    copy.on_close(move || *r.lock().unwrap() = Some(e.remove_generation(IDENTITY, 1).is_ok()));
    drop(copy);
    assert_eq!(*removed.lock().unwrap(), Some(true));
    assert!(src.get(b"k").unwrap().is_some(), "generation 0 untouched");
    // Opened again where its keyspaces went, generation 1 holds nothing.
    std::fs::remove_dir_all(&gen1).unwrap();
    let empty = open(&gen1, 1).unwrap();
    assert_eq!(empty.get(b"k").unwrap(), None);
    drop(empty);
    drop(src);
    engine.remove_shard_keyspaces(IDENTITY).unwrap();
    drop(engine);
    let db = fjall::Database::builder(&db).open().unwrap();
    let names: Vec<String> = (db.list_keyspace_names().iter())
        .map(|n| n.to_string())
        .collect();
    let held = |name: &String| name.contains(".7.c011.3");
    assert!(!names.iter().any(held), "{names:?}");
}

/// A Replica retired from an Engine (`Engine::retire_shard_keyspaces`) opens there again only
/// once an import has copied it anew, over what a removal cut short left, after a restart too;
/// one dropped (`Engine::remove_shard_keyspaces`) is claimed by no import, and stays dropped
/// once retired.
#[test]
fn a_retired_replica_opens_again_only_once_imported_anew_and_a_dropped_one_never_does() {
    let h = harness();
    let src = h.open(unsynced_fs());
    for i in 0..20 {
        append(&src, &format!("op-{i}"), vec![put(&format!("k{i}"), b"v")]).unwrap();
    }
    settle(&src);
    let export = src.export(MOVE).unwrap();
    let c = copied(&src, &export);
    let directories = h.root.with_file_name("directories");
    let mut engine = Engine::open(&directories, h.config.clone()).unwrap();
    let (fs, dst) = (unsynced_fs(), h.root.with_file_name("replica"));
    import_copied(&c, &h.root, &engine, fs.clone(), &dst).unwrap();
    let open = |engine: &Engine| engine.open_shard(fs.clone(), &dst, IDENTITY, h.clock.clone());
    drop(open(&engine).unwrap());

    // Retired, its files left as a removal cut between its keyspaces and its files leaves them:
    // it does not open on them, nor after a restart; an import clears them and copies it anew.
    engine.retire_shard_keyspaces(IDENTITY).unwrap();
    assert!(dst.join("docs").exists());
    assert!(matches!(open(&engine).err(), Some(LogError::Dropped(_))));
    drop(engine);
    engine = Engine::open(&directories, h.config.clone()).unwrap();
    assert!(engine.retired(IDENTITY).unwrap());
    assert!(matches!(open(&engine).err(), Some(LogError::Dropped(_))));
    import_copied(&c, &h.root, &engine, fs.clone(), &dst).unwrap();
    assert!(!engine.retired(IDENTITY).unwrap());
    let replica = open(&engine).unwrap();
    assert_eq!(
        replica.get(b"k7").unwrap().unwrap().payload,
        cbor_payload(b"v")
    );
    drop(replica);

    // Retired, then dropped, then retired again: dropped for good, no import claims it.
    engine.retire_shard_keyspaces(IDENTITY).unwrap();
    engine.remove_shard_keyspaces(IDENTITY).unwrap();
    engine.retire_shard_keyspaces(IDENTITY).unwrap();
    assert!(!engine.retired(IDENTITY).unwrap());
    let elsewhere = h.root.with_file_name("elsewhere");
    let begun = engine.import_shard(fs.clone(), &elsewhere, c.manifest.clone(), c.through);
    assert!(matches!(begun.err(), Some(LogError::Dropped(_))));
    assert!(matches!(open(&engine).err(), Some(LogError::Dropped(_))));
}

/// A Replica retired from an Engine opens there empty once its files are removed and its mark
/// lifted (`Engine::unretire_shard`), as a Shard reset onto that Node does; the mark is not
/// lifted while the identity is open, and a drop's stays.
#[test]
fn a_retired_replica_whose_mark_is_lifted_opens_empty_and_a_dropped_one_stays_dropped() {
    let h = harness();
    let directories = h.root.with_file_name("directories");
    let engine = Engine::open(&directories, h.config.clone()).unwrap();
    let (fs, root) = (unsynced_fs(), h.root.with_file_name("replica"));
    let open = |engine: &Engine| engine.open_shard(fs.clone(), &root, IDENTITY, h.clock.clone());
    let shard = open(&engine).unwrap();
    append(&shard, "op-1", vec![put("k1", b"v")]).unwrap();
    let held = engine.unretire_shard(IDENTITY);
    assert!(matches!(held, Err(LogError::AlreadyOpen(_))), "{held:?}");
    drop(shard);
    engine.retire_shard_keyspaces(IDENTITY).unwrap();
    assert!(matches!(open(&engine).err(), Some(LogError::Dropped(_))));
    std::fs::remove_dir_all(&root).unwrap();
    engine.unretire_shard(IDENTITY).unwrap();
    assert!(!engine.retired(IDENTITY).unwrap());
    let shard = open(&engine).unwrap();
    assert_eq!(shard.get(b"k1").unwrap(), None);
    assert_eq!(shard.committed_seq(), 0);
    drop(shard);
    engine.remove_shard_keyspaces(IDENTITY).unwrap();
    engine.unretire_shard(IDENTITY).unwrap();
    assert!(matches!(open(&engine).err(), Some(LogError::Dropped(_))));
}

/// Every key's Current revision: payload and put_seq.
fn gets(shard: &Shard, keys: u64) -> Vec<Option<(Vec<u8>, u64)>> {
    let get = |k| shard.get(format!("pk-{k:03}").as_bytes()).unwrap();
    (0..keys)
        .map(|k| get(k).map(|r| (r.payload, r.doc_key.put_seq)))
        .collect()
}

/// Criterion 5: a power cut at each step of an import, under each seed, leaves a directory
/// that a later open either refuses as an unfinished import, which an import begun again
/// clears and completes, or opens as the whole Shard; so does one at each step of an import
/// over what a Replica retired there left, its removal cut before its files.
#[test]
fn a_crash_at_each_step_of_an_import_leaves_no_shard_or_the_whole_shard() {
    let h = harness_with(search_config(64));
    let src = h.open(unsynced_fs());
    history(&h, &src);
    let export = src.export(MOVE).unwrap();
    let c = copied(&src, &export);
    let want = gets(&src, 100);
    assert!(want.iter().flatten().count() > 50);

    // The import's steps, each crash point as often as it is reached.
    let points = {
        let dir = tempfile::tempdir().unwrap();
        let fault = FaultFs::new(unsynced_fs());
        let engine = Engine::open(&dir.path().join("directories"), h.config.clone()).unwrap();
        let dst = dir.path().join("shard");
        let fs = Arc::new(fault);
        import_copied(&c, &h.root, &engine, fs.clone(), &dst).unwrap();
        let seen = fs.crash_points_seen();
        seen.into_iter()
            .flat_map(|p| (1..=fs.crash_point_hits(&p)).map(move |nth| (p.clone(), nth)))
            .collect::<Vec<_>>()
    };
    let names: BTreeSet<&str> = points.iter().map(|(p, _)| &p[..]).collect();
    for p in [
        "import.marked",
        "import.directory_loaded",
        "active.dir_synced",
        "import.files_synced",
        "current.renamed",
        "import.unmarked",
    ] {
        assert!(names.contains(p), "{p} in {names:?}");
    }
    let cases: Vec<(String, u64, Option<u64>, bool)> = points
        .iter()
        .flat_map(|(p, nth)| {
            [(None, false), (Some(1), false), (None, true)]
                .map(|(seed, retired)| (p.clone(), *nth, seed, retired))
        })
        .collect();
    let (whole, refused) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let next = AtomicUsize::new(0);
    // Each case mostly waits on fjall's real syncs.
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                while let Some((point, nth, seed, retired)) =
                    cases.get(next.fetch_add(1, Ordering::Relaxed))
                {
                    let counter = match crash_case(&h, &c, &want, (point, *nth), *seed, *retired) {
                        true => &whole,
                        false => &refused,
                    };
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    assert!(whole.into_inner() > 0 && refused.into_inner() > 0);
}

/// Imports `c` with a power cut at the `nth` `point`, `retired` over a copy of it retired from
/// the Engine and left whole, then opens the directory on a new Engine over the same Database.
/// Returns whether it opened whole without a second import.
fn crash_case(
    h: &Harness,
    c: &Copied,
    want: &[Option<(Vec<u8>, u64)>],
    (point, nth): (&str, u64),
    seed: Option<u64>,
    retired: bool,
) -> bool {
    let what = format!("{point} #{nth}, entry seed {seed:?}, retired {retired}");
    let dir = tempfile::tempdir().unwrap();
    let (dst, directories) = (dir.path().join("shard"), dir.path().join("directories"));
    let fault = Arc::new(match seed {
        None => FaultFs::new(unsynced_fs()),
        Some(seed) => FaultFs::with_partial_dir_entries(unsynced_fs(), seed),
    });
    fault.arm_crash_point_at(point, nth);
    let engine = Engine::open(&directories, h.config.clone()).unwrap();
    if retired {
        import_copied(c, &h.root, &engine, unsynced_fs(), &dst).unwrap();
        let opened = engine.open_shard(unsynced_fs(), &dst, IDENTITY, h.clock.clone());
        drop(opened.unwrap());
        engine.retire_shard_keyspaces(IDENTITY).unwrap();
    }
    let r = import_copied(c, &h.root, &engine, fault.clone(), &dst);
    assert!(r.is_err() && fault.crashed(), "{what}: {r:?}");
    drop(engine);
    let fs = fault.recover();

    let engine = Engine::open(&directories, h.config.clone()).unwrap();
    let open = || engine.open_shard(fs.clone(), &dst, IDENTITY, h.clock.clone());
    let (shard, whole) = match open() {
        Ok(shard) => (shard, true),
        Err(LogError::Importing(_)) => {
            import_copied(c, &h.root, &engine, fs.clone(), &dst).unwrap();
            (open().unwrap(), false)
        }
        // Cut before the import lifted the retired mark.
        Err(LogError::Dropped(_)) if retired => {
            import_copied(c, &h.root, &engine, fs.clone(), &dst).unwrap();
            (open().unwrap(), false)
        }
        Err(e) => panic!("{what}: {e}"),
    };
    assert_eq!(gets(&shard, 100), want, "{what}");
    assert_eq!(shard.committed_seq(), c.through, "{what}");
    assert_eq!(shard.replica().role, ReplicaRole::SecondaryReplica);
    whole
}

/// v0.0.2's entries of `d`, in thoth-server's frozen fixtures of v0.0.2 (clustering design
/// section 13.5): one per line, its key then its value in hex, a `#` starting a comment.
fn v0_0_2_entries(d: Directory) -> Entries {
    let name = match d {
        Directory::Operation => "ops",
        Directory::Pk => "pk",
        Directory::Visibility => "vis",
    };
    let path = format!(
        "{}/../thoth-server/tests/fixtures/v0.0.2/directories/{name}.hex",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let hex = |s: &str| -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap_or_else(|e| panic!("{path}: {e}")))
            .collect()
    };
    let entry = |line: &str| {
        let mut fields = line.split('#').next().unwrap().split_whitespace();
        // An empty value is written as nothing after its key.
        Some((hex(fields.next()?), hex(fields.next().unwrap_or(""))))
    };
    text.lines().filter_map(entry).collect()
}

/// The `ops`, `pk` and `vis` entries a Move copies as they are (clustering design section 8.1):
/// v0.0.2's, golden, every kind of key included (a Delete job resolving: its first chunk's key
/// waiting in `pk`, the Revisions killed after its cut noted in `vis`). Today's export writes
/// them byte for byte from the same history (the engine's encodings are v0.0.2's), and an
/// import of them answers as v0.0.2's did: each Primary key's Revision, each Batch's Ack, and
/// the job resolved from where it was.
#[test]
fn v0_0_2_s_directory_entries_are_exported_byte_for_byte_and_import_to_the_same_answers() {
    let mut config = small_config();
    // Chunks of one key: the job's first leaves its key waiting for the next.
    config.visibility.delete_chunk_keys = 1;
    config.validate().unwrap();
    let h = harness_with(config);
    let src = h.open(unsynced_fs());
    let keys = ["pk-0", "pk-1", "pk-2", "pk-3"];
    let batch = |op_id: &str, mutations: Vec<RecordBody>| {
        let ack = append(&src, op_id, mutations.clone()).unwrap();
        let op_id = op_id.to_owned();
        Written {
            op_id,
            mutations,
            ack,
        }
    };
    let a = batch("a", keys.map(|pk| doc(pk, 0)).into());
    let red = Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    };
    block_on(submit_delete_job(&src, &h.config, 1, &red)).unwrap();
    // After the job's cut: pk-2 put blue, pk-3 deleted.
    let b = batch("b", vec![doc("pk-2", 1), delete("pk-3")]);
    let mut w = VisibilityWorker::new(&src, None, h.config.clone()).unwrap();
    loop {
        match w.step(&src).unwrap() {
            VisibilityStep::Resolved { job_id: 1, keys: 1 } => break,
            VisibilityStep::Idle => panic!("the job's first chunk"),
            _ => {}
        }
    }
    let export = src.export(MOVE).unwrap();
    let mut copy = copied(&src, &export);
    let golden = Directory::ALL.map(v0_0_2_entries);
    let kinds = |e: &Entries| e.iter().map(|(k, _)| k[0]).collect::<BTreeSet<u8>>();
    let set = |s: &str| s.bytes().collect::<BTreeSet<u8>>();
    assert_eq!(
        golden.each_ref().map(kinds),
        ["emo", "jmp", "comp"].map(set)
    );
    for (d, (got, want)) in Directory::ALL
        .into_iter()
        .zip(copy.directories.iter().zip(&golden))
    {
        assert_eq!(got, want, "{d:?}");
    }

    copy.directories = golden;
    let dst = h.root.with_file_name("replica");
    let engine = Engine::open(
        &h.root.with_file_name("replica-directories"),
        h.config.clone(),
    );
    let engine = engine.unwrap();
    import_copied(&copy, &h.root, &engine, unsynced_fs(), &dst).unwrap();
    let replica = engine
        .open_shard(unsynced_fs(), &dst, IDENTITY, h.clock.clone())
        .unwrap();
    let put_seqs = || {
        keys.map(|pk| {
            replica
                .get(pk.as_bytes())
                .unwrap()
                .map(|r| r.doc_key.put_seq)
        })
    };
    let (a1, b1) = (a.ack.first_seq + 1, b.ack.first_seq + 1);
    assert_eq!(put_seqs(), [Some(a1), Some(a1 + 1), Some(b1), None]);
    let primary = ReplicaState {
        role: ReplicaRole::PrimaryReplica,
        primary_term: 1,
    };
    block_on(replica.set_replica(primary)).unwrap();
    for w in [&a, &b] {
        let r = retry(&replica, w).unwrap();
        assert!(r.deduped && r.ack == w.ack, "{}", w.op_id);
    }
    // The job counts the four red Revisions of its cut, two of them killed after it, and
    // deletes the two still Current, pk-0 waiting already.
    let mut w = VisibilityWorker::new(&replica, None, h.config.clone()).unwrap();
    while w.step(&replica).unwrap() != VisibilityStep::Idle {}
    let job = replica.pin().manifest().visibility.delete_job(1).unwrap();
    assert_eq!(job.resolved, Some(4));
    assert_eq!(put_seqs(), [None, None, Some(b1), None]);
}

/// The keyspace copy's time per directory, measured locally (the 10M droplet run is still to
/// do). Run in release:
/// `THOTH_COPY_DOCS=1000000 cargo test --release -p thoth-engine --test shard_copy -- --ignored --nocapture`
#[test]
#[ignore]
fn measure_the_directory_copy() {
    let docs: u64 = std::env::var("THOTH_COPY_DOCS").map_or(100_000, |v| v.parse().unwrap());
    let batch: u64 = std::env::var("THOTH_COPY_BATCH").map_or(100, |v| v.parse().unwrap());
    let h = harness_with(small_config());
    let src = h.open(unsynced_fs());
    let started = Instant::now();
    for b in 0..docs / batch {
        let mutations = (b * batch..(b + 1) * batch)
            .map(|i| put(&format!("doc-{i:010}"), &i.to_le_bytes()))
            .collect();
        append(&src, &format!("b-{b}"), mutations).unwrap();
    }
    settle(&src);
    src.flush_pk_directory().unwrap();
    eprintln!(
        "{docs} docs in Batches of {batch}: written and settled in {:.1} s",
        started.elapsed().as_secs_f64()
    );
    let export = src.export(MOVE).unwrap();
    check(&export);
    let engine = Engine::open(&h.root.with_file_name("directories"), h.config.clone()).unwrap();
    let dst = h.root.with_file_name("replica");
    let m = export.manifest().clone();
    let mut import = engine
        .import_shard(unsynced_fs(), &dst, m, export.through())
        .unwrap();
    for d in Directory::ALL {
        let (n, bytes) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let counted = export.scan(d, None).inspect(|e| {
            let (k, v) = e.as_ref().unwrap();
            n.fetch_add(1, Ordering::Relaxed);
            bytes.fetch_add(k.as_ref().len() + v.as_ref().len(), Ordering::Relaxed);
        });
        let t = Instant::now();
        import.load_directory(d, counted).unwrap();
        let took = t.elapsed();
        eprintln!(
            "{d:?}: {} entries, {:.1} MiB; scanned and loaded in {:.3} s, {:.0} ns per document",
            n.into_inner(),
            bytes.into_inner() as f64 / (1 << 20) as f64,
            took.as_secs_f64(),
            took.as_nanos() as f64 / docs as f64,
        );
    }
}

//! A Move's bootstrap copy of a Shard, prototyped (thoth-ng-yyyx.3, docs/clustering-design.md
//! section 8): the pinned Manifest's files, the `ops`, `pk` and `vis` keyspaces read through one
//! fjall snapshot, and the Canonical log's frames past the Manifest's Packs, opened on another
//! Engine. The Pin is in process (the durable `RetentionPin` is thoth-ng-yyyx.26), the keyspaces
//! go through the test-util export and import (the production ones are thoth-ng-yyyx.27), and
//! the frames are written as the new Replica's active log, where a Secondary Replica's append
//! (design section 11, change 4) will put them.
mod common;
use ciborium::Value;
use common::derived::seal_now;
use common::search::*;
use common::*;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::clock::ManualClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::Step;
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Ack, DirectorySnapshot, Engine, LogError, SearchView, Shard};
use thoth_engine::search::{FieldBoost, Filter, FilterValue, Query, Searcher, TextQuery};
use thoth_engine::visibility::{VisibilityError, VisibilityStep, VisibilityWorker};
use thoth_format::{encode_payload, FileHeader, FileKind, PayloadEncoding, Put, RecordBody};

const DIRECTORIES: [&str; 3] = ["ops", "pk", "vis"];

/// What a Move's bootstrap takes from the source in one go.
struct Copy {
    /// Pins the Manifest whose files are copied; the source's search through it is what the
    /// copy must answer.
    view: SearchView,
    directories: DirectorySnapshot,
    /// The source's committed Seq once the snapshot is taken: the frames shipped run through it.
    through: u64,
}

impl Copy {
    /// The rule (design section 8.1): under the Shard's visibility turn, pin the Manifest, then
    /// snapshot the directories, then read the committed Seq.
    fn take(src: &Shard) -> Self {
        let _turn = src.hold_visibility();
        let view = src.search_view();
        let directories = src.directory_snapshot();
        let through = src.committed_seq();
        Copy {
            view,
            directories,
            through,
        }
    }

    /// Each directory's applied Seq (its `m` key, little-endian) through the snapshot.
    fn applied(&self) -> [u64; 3] {
        DIRECTORIES.map(|d| {
            let entries = self.directories.scan(d).unwrap();
            entries
                .iter()
                .find(|(k, _)| k == b"m")
                .map_or(0, |(_, v)| u64::from_le_bytes(v[..].try_into().unwrap()))
        })
    }

    /// What makes the copy open as the source answered: `ops` and `pk` (one fjall batch)
    /// not past the frames, `vis` not past the Manifest's visibility_seq, which is not past
    /// the frames either.
    fn check(&self) {
        let [ops, pk, vis] = self.applied();
        let visibility_seq = self.view.manifest().derived_checkpoints.visibility_seq;
        assert_eq!(ops, pk, "the directories are applied in one fjall batch");
        assert!(pk <= self.through, "{pk} > {}", self.through);
        assert!(vis <= visibility_seq, "vis {vis} ahead of {visibility_seq}");
        assert!(visibility_seq <= self.through);
    }
}

/// Builds a Replica of `src` (rooted at `src_root`) at `dst` from `copy` and opens it on an
/// Engine of its own, with no visibility worker running.
fn bootstrap(
    src: &Shard,
    src_root: &Path,
    copy: &Copy,
    dst: &Path,
    config: &EngineConfig,
    clock: Arc<ManualClock>,
) -> Result<Shard, LogError> {
    let m = copy.view.manifest();
    let cp = |rel: &str| {
        let to = dst.join(rel);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::copy(src_root.join(rel), to).unwrap();
    };
    for p in &m.packs {
        cp(&format!("docs/segments/doc-{:06}.pack", p.pack_id));
        cp(&format!("docs/segments/doc-{:06}.dir", p.pack_id));
    }
    m.derived_files().for_each(|f| cp(&f));
    let name = format!("MANIFEST-{:06}", m.manifest_id);
    cp(&name);
    std::fs::write(dst.join("CURRENT"), format!("{name}\n")).unwrap();
    // The frames past the Manifest's Packs, as the new Replica's active log.
    // shortcut: whole only because these tests compact nothing while they are read; what holds
    // them back from compaction is design section 15's "Shipping a compacted log".
    let header = FileHeader {
        tenant_id: m.tenant_id,
        collection_id: m.collection_id,
        origin_shard_id: m.shard_id,
        pack_id: m.active_pack_id,
        first_seq: m.canonical_checkpoint() + 1,
        block_codec: thoth_format::FRAMES_LAYOUT,
    };
    let mut log = header.encode(FileKind::Pack).to_vec();
    src.replay(header.first_seq, |r| {
        if r.seq <= copy.through {
            r.encode(&mut log).unwrap();
        }
    })
    .unwrap();
    std::fs::write(dst.join("docs/active.log"), log).unwrap();
    let mut config = config.clone();
    config.visibility.interval = Duration::ZERO;
    let engine = Engine::open(&dst.join("derived").join("directories"), config).unwrap();
    for d in DIRECTORIES {
        engine
            .import_directory(IDENTITY, d, &copy.directories.scan(d).unwrap())
            .unwrap();
    }
    engine.open_shard(Arc::new(RealFs), dst, IDENTITY, clock)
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

/// Criterion 2: a copy taken while the Shard is written to, sealed, derived and its visibility
/// worker steps, opens on another Engine and answers every get, search and Op id lookup as the
/// source did: gets and Op ids at the shipped log's end, searches through the copied Manifest.
#[test]
fn a_copy_taken_under_writes_answers_as_the_source_did() {
    const KEYS: u64 = 300;
    let mut c = search_config(64);
    // The Shard's own visibility worker steps beside the copy.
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
    assert!(compacted > 0, "the copied Manifest holds compacted Packs");

    let stop = AtomicBool::new(false);
    let (copy, replica) = std::thread::scope(|scope| {
        let _stop = StopOnDrop(&stop);
        scope.spawn(|| {
            for n in 400.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                write(&src, &written, n, KEYS);
            }
        });
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                if matches!(d.step().unwrap(), Step::Idle | Step::BackedOff) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        });
        let batches = || written.lock().unwrap().len();
        eventually("writes under way", || batches() >= 600);
        // The rule holds for every copy taken while the workers run.
        for _ in 0..50 {
            Copy::take(&src).check();
        }
        let copy = Copy::take(&src);
        copy.check();
        eventually("more writes after the copy", || batches() >= 900);
        let dst = h.root.with_file_name("replica");
        // Built while the source is still written to.
        let replica = bootstrap(&src, &h.root, &copy, &dst, &h.config, h.clock.clone());
        (copy, replica.expect("the replica opens"))
    });
    let written = written.into_inner().unwrap();
    assert!(written.iter().any(|w| w.ack.last_seq > copy.through));
    // The frames past the copied Packs hold Seqs the directories and the generation consumed.
    assert!(copy.view.manifest().canonical_checkpoint() < copy.through);

    // The visibility state recovers to the copied Manifest without a refusal.
    VisibilityWorker::new(&replica, None, h.config.clone()).unwrap();
    let rs = Searcher::new(&replica, definitions(), &h.config).unwrap();
    assert_searches_match(&s, &copy.view, &rs, &replica);
    assert_gets_match(&replica, &state_at(&written, copy.through));
    // Every Batch through the copy is recorded with its Ack; the next one is new here.
    let wait = Duration::from_secs(30);
    let mut ordered = written.clone();
    ordered.sort_by_key(|w| w.ack.first_seq);
    for w in ordered.iter().filter(|w| w.ack.last_seq <= copy.through) {
        let r = block_on(replica.append_batch_within(
            w.op_id.clone().into(),
            w.mutations.clone(),
            wait,
        ))
        .unwrap();
        assert!(r.deduped && r.ack == w.ack, "{}", w.op_id);
    }
    let next = ordered
        .iter()
        .find(|w| w.ack.last_seq > copy.through)
        .unwrap();
    let r = block_on(replica.append_batch_within(
        next.op_id.clone().into(),
        next.mutations.clone(),
        wait,
    ))
    .unwrap();
    assert!(
        !r.deduped && r.ack == next.ack,
        "the Replica's log goes on at the same Seqs"
    );

    // The Replica carries on from the copy with its own workers: once its Segments and its
    // generation cover its log, a search sees exactly the live Revisions.
    seal_now(&h, &replica);
    derive_all(&mut deriver_for(&h, &replica, &rs), &replica);
    let state = state_at(&written, next.ack.last_seq);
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

/// Criterion 3: a `vis` keyspace snapshotted after a step published a newer generation than
/// the pinned Manifest's is ahead of it, and the copy's visibility worker refuses to start
/// (VG3). Taken under the visibility turn, the same step waits, and the copy opens and answers.
#[test]
fn a_vis_ahead_of_the_copied_manifest_is_refused_and_the_turn_keeps_it_behind() {
    let h = harness_with(search_config(64));
    let src = h.open(unsynced_fs());
    let s = searcher(&h, &src);
    let written = Mutex::new(Vec::new());
    for n in 0..200 {
        write(&src, &written, n, 100);
    }
    let mut d = deriver_for(&h, &src, &s);
    derive_all(&mut d, &src);
    let mut w = VisibilityWorker::new(&src, None, h.config.clone()).unwrap();
    for n in 200..220 {
        write(&src, &written, n, 100);
    }

    // The pin, then a step, then the snapshot: `vis` is applied past the pinned generation.
    let view = src.search_view();
    assert!(matches!(
        w.step(&src).unwrap(),
        VisibilityStep::Applied { .. }
    ));
    let ahead = Copy {
        view,
        directories: src.directory_snapshot(),
        through: src.committed_seq(),
    };
    let visibility_seq = ahead.view.manifest().derived_checkpoints.visibility_seq;
    let [ops, pk, vis] = ahead.applied();
    assert!(vis > visibility_seq, "{vis} <= {visibility_seq}");
    assert!(ops == pk && pk <= ahead.through);
    let dst = h.root.with_file_name("ahead");
    let replica = bootstrap(&src, &h.root, &ahead, &dst, &h.config, h.clock.clone()).unwrap();
    let r = VisibilityWorker::new(&replica, None, h.config.clone());
    assert!(
        matches!(r, Err(VisibilityError::Log(LogError::Inconsistent { .. }))),
        "{:?}",
        r.err()
    );
    drop((replica, ahead));

    // Under the turn: the step that would overtake the pin runs only once the snapshot is taken.
    for n in 220..240 {
        write(&src, &written, n, 100);
    }
    let copy = std::thread::scope(|scope| {
        let turn = src.hold_visibility();
        let step = scope.spawn(|| w.step(&src).unwrap());
        let view = src.search_view();
        let directories = src.directory_snapshot();
        let through = src.committed_seq();
        drop(turn);
        assert!(matches!(
            step.join().unwrap(),
            VisibilityStep::Applied { .. }
        ));
        Copy {
            view,
            directories,
            through,
        }
    });
    copy.check();
    let visibility_seq =
        |m: &thoth_engine::manifest::Manifest| m.derived_checkpoints.visibility_seq;
    assert!(visibility_seq(src.pin().manifest()) > visibility_seq(copy.view.manifest()));
    let dst = h.root.with_file_name("behind");
    let replica = bootstrap(&src, &h.root, &copy, &dst, &h.config, h.clock.clone()).unwrap();
    VisibilityWorker::new(&replica, None, h.config.clone()).unwrap();
    // Nothing was written since the copy, so the Replica opens on the copied keyspaces as they
    // are: no directory was rebuilt or caught up.
    for d in DIRECTORIES {
        let opened = replica.directory_snapshot().scan(d).unwrap();
        assert!(opened == copy.directories.scan(d).unwrap(), "{d}");
    }
    let rs = Searcher::new(&replica, definitions(), &h.config).unwrap();
    assert_searches_match(&s, &copy.view, &rs, &replica);
    assert_gets_match(
        &replica,
        &state_at(&written.into_inner().unwrap(), copy.through),
    );
}

/// Criterion 4, measured locally (the 10M droplet run is still to do): the keyspace copy's
/// time per directory. Run in release:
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
    let copy = Copy::take(&src);
    copy.check();
    for d in DIRECTORIES {
        let t = Instant::now();
        let entries = copy.directories.scan(d).unwrap();
        let scanned = t.elapsed();
        let bytes: usize = entries.iter().map(|(k, v)| k.len() + v.len()).sum();
        let dir = h.root.with_file_name(format!("import-{d}"));
        let engine = Engine::open(&dir, h.config.clone()).unwrap();
        let t = Instant::now();
        engine.import_directory(IDENTITY, d, &entries).unwrap();
        let imported = t.elapsed();
        let per_doc = (scanned + imported).as_nanos() as f64 / docs as f64;
        eprintln!(
            "{d}: {} entries, {:.1} MiB; scan {:.3} s, import {:.3} s; {per_doc:.0} ns per document",
            entries.len(),
            bytes as f64 / (1 << 20) as f64,
            scanned.as_secs_f64(),
            imported.as_secs_f64(),
        );
    }
}

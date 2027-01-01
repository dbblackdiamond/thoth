//! Power cuts through `FaultFs` at every write and sync of the Replication WAL: a reopen holds
//! every entry whose flush was reported, drops a torn tail, never returns an older vote, and
//! returns one consistent log, the log as it stood after some prefix of what was written. The
//! indexes of the segments sealed are written after each step, so the cuts fall on each of their
//! operations too, and every reopen holds the same log as one of the segments alone.
mod common;

use common::*;
use openraft::storage::RaftLogStorage;
use openraft::RaftLogReader;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, OpKind};
use thoth_replication::{LogStore, Syncer};

/// A record or two a segment, so most steps seal one and a purge removes files.
const SEGMENT: u64 = 160;
const DIR: &str = "/group";

/// One of openraft's calls on its log store.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// A vote of this term for node 0, committed or not.
    SaveVote(u64, bool),
    /// Entries (term, index), in one append.
    Append(&'static [(u64, u64)]),
    /// Appends written one after the other before any is synced, as openraft pipelines them.
    Burst(&'static [&'static [(u64, u64)]]),
    /// Truncation after this (term, index), or of every entry.
    Truncate(Option<(u64, u64)>),
    /// A purge through this (term, index).
    Purge(u64, u64),
}

use Step::*;

/// A Data Replica's Replication WAL under three Primary Replicas in turn: entries superseded
/// after a truncation, purges, and a last purge past every entry held, as after a Shard
/// snapshot is installed.
const LIFE: &[Step] = &[
    SaveVote(1, false),
    SaveVote(1, true),
    Append(&[(1, 0)]),
    Append(&[(1, 1), (1, 2), (1, 3)]),
    Append(&[(1, 4)]),
    SaveVote(2, false),
    Truncate(Some((1, 2))),
    Append(&[(2, 3), (2, 4), (2, 5)]),
    SaveVote(2, true),
    Append(&[(2, 6)]),
    Purge(2, 3),
    Burst(&[&[(2, 7)], &[(2, 8)]]),
    SaveVote(3, true),
    Truncate(Some((2, 6))),
    Append(&[(3, 7)]),
    Purge(3, 7),
    Append(&[(3, 8), (3, 9)]),
    Purge(4, 12),
    Burst(&[&[(4, 13)], &[(4, 14), (4, 15)], &[(4, 16)]]),
];

fn vote(term: u64, committed: bool) -> Vote {
    if committed {
        Vote::new_committed(term, 0)
    } else {
        Vote::new(term, 0)
    }
}

/// What a store holds: its vote, purged log id and entries.
#[derive(Clone, Debug, Default, PartialEq)]
struct Held {
    vote: Option<Vote>,
    purged: Option<LogId>,
    entries: Vec<Entry>,
}

/// Every state `script` takes a store through, one per record written (an append writes one an
/// entry), and the index of the state each step ends in.
fn states(script: &[Step]) -> (Vec<Held>, Vec<usize>) {
    let mut held = Held::default();
    let (mut states, mut ends) = (vec![held.clone()], Vec::new());
    for step in script {
        match *step {
            SaveVote(term, committed) => {
                held.vote = Some(vote(term, committed));
                states.push(held.clone());
            }
            Append(ids) => append(&mut held, &mut states, ids),
            Burst(appends) => {
                for ids in appends {
                    append(&mut held, &mut states, ids);
                }
            }
            Truncate(last) => {
                let from = last.map_or(0, |(_, index)| index + 1);
                held.entries.retain(|e| e.log_id.index < from);
                states.push(held.clone());
            }
            Purge(term, index) => {
                held.entries.retain(|e| e.log_id.index > index);
                held.purged = Some(log_id(term, index));
                states.push(held.clone());
            }
        }
        ends.push(states.len() - 1);
    }
    (states, ends)
}

fn append(held: &mut Held, states: &mut Vec<Held>, ids: &[(u64, u64)]) {
    for &(term, index) in ids {
        held.entries.retain(|e| e.log_id.index < index);
        held.entries.push(entry(term, index));
        states.push(held.clone());
    }
}

async fn read_back(store: &mut LogStore<Types>) -> Held {
    let state = store.get_log_state().await.unwrap();
    let held = Held {
        vote: store.read_vote().await.unwrap(),
        purged: state.last_purged_log_id,
        entries: store.try_get_log_entries(..).await.unwrap(),
    };
    let last = held.entries.last().map(|e| e.log_id).or(held.purged);
    assert_eq!(state.last_log_id, last, "the last log id of {held:#?}");
    held
}

/// Files that lose what they did not sync at a cut of the power, but for the indexes, each of which
/// stays whole as it was: nothing syncs them, and what a disk keeps by itself is most often all.
struct WholeIndexes {
    fault: Arc<FaultFs>,
    /// The files under `fault`, which knows nothing of the indexes here.
    files: Arc<MemFs>,
}

impl WholeIndexes {
    fn of(&self, path: &Path) -> Result<&dyn Fs, FsError> {
        match path.extension().is_some_and(|e| e == "index") {
            true if self.fault.crashed() => Err(FsError::Crashed),
            true => Ok(&*self.files),
            false => Ok(&*self.fault),
        }
    }
}

impl Fs for WholeIndexes {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.of(path)?.create(path)
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.of(path)?.open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.of(path)?.open_append(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.fault.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.of(path)?.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.fault.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.fault.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.fault.sync_dir(dir)
    }
}

/// The files of the store over `fs` but its indexes, in memory.
fn without_indexes(fs: &dyn Fs) -> Arc<dyn Fs> {
    let copy = MemFs::new();
    for name in fs.list(Path::new(DIR)).unwrap() {
        if name.ends_with(".index") {
            continue;
        }
        let path = Path::new(DIR).join(name);
        let file = fs.open(&path).unwrap();
        let mut bytes = vec![0; file.len() as usize];
        file.read_at(0, &mut bytes).unwrap();
        copy.create(&path).unwrap().append(&bytes).unwrap();
    }
    copy
}

/// Runs `script` on a store opened over `fs`, up to the first failure: the last state whose
/// durability was reported, and the last state the step that failed could have reached. After each
/// step, the indexes of the segments sealed are written, as once a checkpoint covers them.
async fn drive(
    fs: Arc<dyn Fs>,
    syncer: &Syncer,
    script: &[Step],
    ends: &[usize],
) -> (usize, usize) {
    let Ok(mut store) = LogStore::<Types>::open(fs, Path::new(DIR), syncer, SEGMENT) else {
        return (0, 0);
    };
    let (mut acked, mut start) = (0, 0);
    for (step, &end) in script.iter().zip(ends) {
        let done = match *step {
            SaveVote(term, committed) => store.save_vote(&vote(term, committed)).await,
            Append(ids) => {
                let (callback, done) = flushed();
                let entries = ids.iter().map(|&(term, index)| entry(term, index));
                match store.append(entries, callback).await {
                    Ok(()) => done.await,
                    Err(e) => Err(e),
                }
            }
            Truncate(last) => {
                let last = last.map(|(term, index)| log_id(term, index));
                store.truncate_after(last).await
            }
            Purge(term, index) => store.purge(log_id(term, index)).await,
            Burst(appends) => {
                // A store whose sync is held keeps the Syncer's one thread busy while the
                // appends are written: one sync then covers them all, past every seal among them.
                let held = MemFs::new();
                let blocker = Path::new("/blocker");
                let mut blocker =
                    LogStore::<Types>::open(held.clone(), blocker, syncer, SEGMENT).unwrap();
                held.syncs.hold(true);
                blocker.append([entry(1, 0)], flushed().0).await.unwrap();
                let (mut waiting, mut written, mut at) = (Vec::new(), Ok(()), start);
                for ids in appends {
                    let (callback, done) = flushed();
                    let entries = ids.iter().map(|&(term, index)| entry(term, index));
                    if let Err(e) = store.append(entries, callback).await {
                        written = Err(e);
                        break;
                    }
                    at += ids.len();
                    waiting.push((done, at));
                }
                held.syncs.hold(false);
                for (done, at) in waiting {
                    if done.await.is_err() {
                        return (acked, end);
                    }
                    acked = at;
                }
                written
            }
        };
        if done.is_err() {
            return (acked, end);
        }
        store.write_indexes();
        (acked, start) = (end, end);
    }
    (acked, acked)
}

/// How many of each operation a run made.
type Counts = Vec<(OpKind, u64)>;

/// Runs `script` over `fault`, armed or not, then cuts the power: what the disk holds, the
/// last state whose durability was reported, the last state the run reached, and the count of
/// each operation it made. With `whole`, the files under `fault`, each index stays whole.
fn cut(
    fault: FaultFs,
    whole: Option<Arc<MemFs>>,
    script: &[Step],
) -> (Arc<dyn Fs>, (usize, usize), Counts) {
    let (_, ends) = states(script);
    let fault = Arc::new(fault);
    let syncer = Syncer::new(1).unwrap();
    let fs: Arc<dyn Fs> = match whole {
        None => fault.clone(),
        Some(files) => Arc::new(WholeIndexes {
            fault: fault.clone(),
            files,
        }),
    };
    let reached = run(drive(fs, &syncer, script, &ends));
    let counts = OpKind::ALL.map(|op| (op, fault.op_count(op))).to_vec();
    (fault.recover(), reached, counts)
}

/// Checks that a reopen over `fs` holds one of `script`'s states from `acked`, the last one
/// reported durable, to `reached`, and that the log goes on from there through another reopen.
/// Whether the first read a segment from its index.
fn check(what: &str, fs: Arc<dyn Fs>, script: &[Step], (acked, reached): (usize, usize)) -> bool {
    let (states, _) = states(script);
    let syncer = Syncer::new(1).unwrap();
    let reopen = || LogStore::<Types>::open(Arc::clone(&fs), Path::new(DIR), &syncer, SEGMENT);
    let alone = without_indexes(&*fs);
    run(async {
        let alone = LogStore::<Types>::open(alone, Path::new(DIR), &syncer, SEGMENT);
        let segments = |names: &[String]| names.iter().filter(|n| n.ends_with(".segment")).count();
        let alone = read_back(&mut alone.unwrap()).await;
        let mut store = reopen().unwrap_or_else(|e| panic!("{what}: the reopen failed: {e}"));
        let held = read_back(&mut store).await;
        assert_eq!(
            held, alone,
            "{what}: with the indexes, then the segments alone"
        );
        // Each sealed segment read whole has its index to write again: none has, all were believed.
        let sealed = segments(&fs.list(Path::new(DIR)).unwrap()) > 1;
        let believed = sealed && !store.index_due();
        let names = fs.list(Path::new(DIR)).unwrap();
        let last = names.iter().rfind(|n| n.ends_with(".segment")).unwrap();
        for index in names.iter().filter(|n| n.ends_with(".index")) {
            let segment = index.replace(".index", ".segment");
            let sealed = names.contains(&segment) && segment != *last;
            assert!(sealed, "{what}: {index} is left without a sealed segment");
        }
        let allowed = &states[acked..=reached];
        assert!(
            allowed.contains(&held),
            "{what}: reopened holding {held:#?}, not one of the states from {acked} (its flush \
             reported) to {reached}: {allowed:#?}"
        );
        let index = match (held.entries.last(), held.purged) {
            (Some(last), _) => last.log_id.index + 1,
            (None, purged) => purged.map_or(0, |p| p.index + 1),
        };
        // Under a term above every one of the script's.
        let next = entry(9, index);
        let (callback, done) = flushed();
        store.append([next.clone()], callback).await.unwrap();
        done.await.unwrap();
        drop(store);
        let mut store =
            reopen().unwrap_or_else(|e| panic!("{what}: the second reopen failed: {e}"));
        let mut more = held;
        more.entries.push(next);
        assert_eq!(
            read_back(&mut store).await,
            more,
            "{what}: after an append past the reopen"
        );
        believed
    })
}

/// A cut at every operation `script` makes, each with all unsynced bytes lost, with a seeded
/// prefix of them kept, with a seeded subset of unsynced directory changes kept, and with every
/// index whole beside the unsynced bytes lost; then a torn append at every append, cut in its head,
/// in its body, and later. The count of cuts, and of those after which every segment before the last
/// was read from its index.
fn sweep(script: &[Step]) -> (usize, usize) {
    let (fs, reached, counts) = cut(FaultFs::new(MemFs::new()), None, script);
    check("a cut after the last step", fs, script, reached);
    let (mut runs, mut believed) = (0, 0);
    for (op, count) in counts {
        for nth in 1..=count {
            let whole = MemFs::new();
            let variants = [
                (FaultFs::new(MemFs::new()), None),
                (FaultFs::with_partial_writes(MemFs::new(), nth), None),
                (FaultFs::with_partial_dir_entries(MemFs::new(), nth), None),
                (FaultFs::new(whole.clone()), Some(whole)),
            ];
            for (variant, (fault, whole)) in variants.into_iter().enumerate() {
                fault.crash_at(op, nth);
                let (fs, reached, _) = cut(fault, whole, script);
                let what = format!("a cut at {op:?} #{nth}, variant {variant}");
                believed += usize::from(check(&what, fs, script, reached));
                runs += 1;
            }
        }
        if op == OpKind::Append {
            for nth in 1..=count {
                for keep in [4, 12, 30] {
                    let fault = FaultFs::new(MemFs::new());
                    fault.tear_append(nth, keep);
                    let (fs, reached, _) = cut(fault, None, script);
                    check(
                        &format!("append #{nth} torn after {keep} bytes"),
                        fs,
                        script,
                        reached,
                    );
                    runs += 1;
                }
            }
        }
    }
    (runs, believed)
}

#[test]
fn a_power_cut_at_any_write_or_sync_reopens_to_one_log_holding_every_flushed_entry_and_vote() {
    let (runs, believed) = sweep(LIFE);
    println!("{runs} cuts, {believed} reopened from indexes alone but for the last segment");
    assert!(runs > 500, "only {runs} cuts");
    assert!(believed > 100, "only {believed} of {runs} from indexes");
}

/// A reopen after a torn append cuts the tail, and may give the last segment its BEGIN again:
/// a cut at any of its operations leaves what the next reopen repairs alike.
#[test]
fn a_power_cut_while_a_reopen_repairs_a_torn_tail_leaves_the_same_log() {
    let (_, _, counts) = cut(FaultFs::new(MemFs::new()), None, LIFE);
    let appends = counts
        .iter()
        .find(|(op, _)| *op == OpKind::Append)
        .unwrap()
        .1;
    let syncer = Syncer::new(1).unwrap();
    let mut runs = 0;
    for nth in 1..=appends {
        let torn = MemFs::new();
        let fault = FaultFs::new(torn.clone());
        fault.tear_append(nth, 12);
        let (_, reached, _) = cut(fault, None, LIFE);
        let probe = Arc::new(FaultFs::new(torn.copy()));
        drop(LogStore::<Types>::open(probe.clone(), Path::new(DIR), &syncer, SEGMENT).unwrap());
        for op in OpKind::ALL {
            for k in 1..=probe.op_count(op) {
                let copy = torn.copy();
                let again = Arc::new(FaultFs::new(copy.clone()));
                again.crash_at(op, k);
                let reopened =
                    LogStore::<Types>::open(again.clone(), Path::new(DIR), &syncer, SEGMENT);
                assert!(
                    reopened.is_err(),
                    "the reopen survived a cut at {op:?} #{k}"
                );
                again.recover();
                let what = format!("append #{nth} torn, then the reopen cut at {op:?} #{k}");
                check(&what, copy, LIFE, reached);
                runs += 1;
            }
        }
    }
    assert!(runs > 200, "only {runs} cuts");
}

#[test]
fn truncate_then_append_then_a_power_cut_at_any_step_reopens_to_one_consistent_log() {
    const SCRIPT: &[Step] = &[
        Append(&[(1, 0), (1, 1), (1, 2), (1, 3), (1, 4)]),
        SaveVote(2, false),
        Truncate(Some((1, 1))),
        Append(&[(2, 2), (2, 3)]),
        Truncate(Some((2, 2))),
        Append(&[(2, 3), (2, 4), (2, 5), (2, 6)]),
    ];
    sweep(SCRIPT);
}

/// A purge or truncation whose sync failed is applied in memory: retried, it is refused, not
/// found done, and the retried purge removes no segment, so a power cut then reopens to every
/// entry whose flush was reported.
#[test]
fn a_purge_or_truncation_retried_after_its_sync_failed_is_refused_and_a_reopen_holds_every_flushed_entry(
) {
    for purge in [true, false] {
        let fault = Arc::new(FaultFs::new(MemFs::new()));
        let syncer = Syncer::new(1).unwrap();
        let dir = Path::new(DIR);
        // Nine, so the active segment has room for the record: the sync that fails is the
        // Syncer's, after the record is applied in memory, not a seal's before it.
        let all: Vec<Entry> = (0..9).map(|index| entry(1, index)).collect();
        run(async {
            let mut store = LogStore::<Types>::open(fault.clone(), dir, &syncer, SEGMENT).unwrap();
            for entry in &all {
                let (callback, done) = flushed();
                store.append([entry.clone()], callback).await.unwrap();
                done.await.unwrap();
            }
            fault.fail_at(OpKind::SyncData, fault.op_count(OpKind::SyncData) + 1);
            let segments = fault.op_count(OpKind::Create);
            for attempt in ["first", "retried"] {
                let done = if purge {
                    store.purge(log_id(1, 5)).await
                } else {
                    store.truncate_after(Some(log_id(1, 3))).await
                };
                assert!(
                    done.is_err(),
                    "the {attempt} purge ({purge}) or truncation is done"
                );
            }
            assert_eq!(
                fault.op_count(OpKind::Create),
                segments,
                "no segment was sealed"
            );
        });
        let fs = fault.recover();
        run(async {
            let reopened = LogStore::<Types>::open(fs, dir, &syncer, SEGMENT);
            let mut store = reopened.unwrap_or_else(|e| panic!("purge {purge}: {e}"));
            let held = Held {
                entries: all,
                ..Held::default()
            };
            assert_eq!(read_back(&mut store).await, held, "purge {purge}");
        });
    }
}

#[test]
fn a_failed_sync_fails_every_write_it_was_to_cover_and_the_store_takes_no_more() {
    let fault = Arc::new(FaultFs::new(MemFs::new()));
    let syncer = Syncer::new(1).unwrap();
    let dir = Path::new(DIR);
    run(async {
        let mut store = LogStore::<Types>::open(fault.clone(), dir, &syncer, SEGMENT).unwrap();
        let (callback, done) = flushed();
        store.append([entry(1, 0)], callback).await.unwrap();
        done.await.unwrap();
        fault.fail_at(OpKind::SyncData, fault.op_count(OpKind::SyncData) + 1);
        let (callback, done) = flushed();
        store.append([entry(1, 1)], callback).await.unwrap();
        assert!(done.await.is_err(), "the failed sync is reported");
        let (callback, _) = flushed();
        assert!(store.append([entry(1, 2)], callback).await.is_err());
        assert!(store.save_vote(&vote(2, false)).await.is_err());
        assert!(store.purge(log_id(1, 0)).await.is_err());
    });
    let fs = fault.recover();
    run(async {
        let mut store = LogStore::<Types>::open(fs, dir, &syncer, SEGMENT).unwrap();
        let held = read_back(&mut store).await;
        assert_eq!(
            held.entries,
            [entry(1, 0)],
            "the entry flushed before the failure"
        );
    });
}

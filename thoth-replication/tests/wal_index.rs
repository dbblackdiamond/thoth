//! The indexes beside the Replication WAL's sealed segments (thoth-ng-5eyq.26.4): a reopen holds
//! the same log with them as from the segments alone, whatever became of them; nothing waits for
//! one to be written; and damage in an indexed segment is found as it is read, and by the next
//! reopen. The power cuts are in `crash.rs`.
mod common;

use common::*;
use openraft::entry::RaftEntry;
use openraft::storage::RaftLogStorage;
use openraft::{Membership, RaftLogReader};
use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thoth_engine::fs::{Fs, FsError, FsFile};
use thoth_engine::vector::kmeans::Rng;
use thoth_replication::{state_lost, LogStore, Syncer};

const DIR: &str = "/group";

/// Files in memory, with the segments read whole counted, and what runs as an index is created:
/// its creation fails if that says so.
#[derive(Default)]
struct Watched {
    fs: Arc<MemFs>,
    whole: Arc<AtomicU64>,
    /// Reads of a segment fail, as of a disk that refuses them.
    refused: Arc<AtomicBool>,
    creating: Mutex<Option<Box<dyn FnMut() -> bool + Send>>>,
}

struct Segment(Box<dyn FsFile>, Arc<AtomicU64>, Arc<AtomicBool>);

impl Watched {
    fn new() -> Arc<Self> {
        Arc::default()
    }

    fn names(&self, suffix: &str) -> Vec<String> {
        let names = self.fs.list(Path::new(DIR)).unwrap();
        names.into_iter().filter(|n| n.ends_with(suffix)).collect()
    }

    fn bytes(&self, name: &str) -> Vec<u8> {
        let file = self.fs.open(&path(name)).unwrap();
        let mut bytes = vec![0; file.len() as usize];
        file.read_at(0, &mut bytes).unwrap();
        bytes
    }

    fn put(&self, name: &str, bytes: &[u8]) {
        let _ = self.fs.remove(&path(name));
        let mut file = self.fs.create(&path(name)).unwrap();
        file.append(bytes).unwrap();
    }

    /// The same files, but the indexes.
    fn segments_alone(&self) -> Arc<Self> {
        let fs = self.fs.copy();
        for name in self.names(".index") {
            fs.remove(&path(&name)).unwrap();
        }
        Arc::new(Self {
            fs,
            ..Self::default()
        })
    }
}

fn path(name: &str) -> PathBuf {
    Path::new(DIR).join(name)
}

impl Fs for Watched {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        if path.extension().is_some_and(|e| e == "index") {
            let fails = self.creating.lock().unwrap().as_mut().is_some_and(|f| f());
            if fails {
                return Err(FsError::Io(io::ErrorKind::StorageFull.into()));
            }
        }
        self.fs.create(path)
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let file = self.fs.open(path)?;
        Ok(match path.extension().is_some_and(|e| e == "segment") {
            true => Box::new(Segment(
                file,
                Arc::clone(&self.whole),
                Arc::clone(&self.refused),
            )),
            false => file,
        })
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        self.fs.open_append(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        self.fs.rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        self.fs.remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        self.fs.list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        self.fs.create_dir_all(path)
    }
    fn sync_dir(&self, dir: &Path) -> Result<(), FsError> {
        self.fs.sync_dir(dir)
    }
}

impl FsFile for Segment {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.0.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        if self.2.load(Ordering::SeqCst) {
            return Err(FsError::Io(io::Error::from_raw_os_error(5)));
        }
        if offset == 0 && buf.len() as u64 == self.0.len() {
            self.1.fetch_add(1, Ordering::SeqCst);
        }
        self.0.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        self.0.sync_data()
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.0.sync_all()
    }
}

type Store = LogStore<Types>;

fn open(fs: &Arc<Watched>, segment_bytes: u64) -> io::Result<Store> {
    let fs = Arc::clone(fs) as Arc<dyn Fs>;
    LogStore::open(fs, Path::new(DIR), &Syncer::blocking(), segment_bytes)
}

async fn append(store: &mut Store, entries: Vec<Entry>) {
    let (callback, done) = flushed();
    store.append(entries, callback).await.unwrap();
    done.await.unwrap();
}

/// What a store holds: its vote, purged log id and entries.
#[derive(Clone, Debug, Default, PartialEq)]
struct Held {
    vote: Option<Vote>,
    purged: Option<LogId>,
    entries: Vec<Entry>,
}

async fn held(store: &mut Store) -> Held {
    Held {
        vote: store.read_vote().await.unwrap(),
        purged: store.get_log_state().await.unwrap().last_purged_log_id,
        entries: store.try_get_log_entries(..).await.unwrap(),
    }
}

/// Spoils one of `names`, indexes: a byte of it changed, cut short, grown, another's put in its
/// place, or gone.
fn spoil(fs: &Watched, names: &[String], rng: &mut Rng) {
    let name = &names[rng.below(names.len() as u64) as usize];
    let mut bytes = fs.bytes(name);
    let at = rng.below(bytes.len() as u64) as usize;
    match rng.below(5) {
        0 => bytes[at] ^= 1 << rng.below(8),
        1 => bytes.truncate(at),
        2 => bytes.extend_from_slice(&[0; 9]),
        3 => bytes = fs.bytes(&names[rng.below(names.len() as u64) as usize]),
        _ => return fs.fs.remove(&path(name)).unwrap(),
    }
    fs.put(name, &bytes);
}

/// A random life of a log: appends, some of a Membership or a later term, some over entries held,
/// truncations, purges, votes, its segments of a random size, its checkpoint moving on, their
/// indexes written at random times and, in every other life, spoiled at random. At each reopen it
/// holds what it was given, and the same from the segments alone; and unless some were spoiled, it
/// reads no segment whole that has an index. How many it did not read so.
async fn life(seed: u64) -> u64 {
    let (fs, mut rng, mut want) = (Watched::new(), Rng::new(seed), Held::default());
    let segment_bytes = 1 + rng.below(600);
    let covered = Arc::new(AtomicU64::new(0));
    let begin = || {
        let (store, covered) = (open(&fs, segment_bytes).unwrap(), Arc::clone(&covered));
        store.hold_purge_to(Box::new(move || Some(covered.load(Ordering::SeqCst))));
        store
    };
    let (mut store, mut term, mut spoiled, mut unread) = (begin(), 1, false, 0);
    for _ in 0..80 {
        let first = want.purged.map_or(0, |p| p.index + 1);
        let next = first + want.entries.len() as u64;
        let last = next.saturating_sub(1);
        match rng.below(20) {
            0..=8 => {
                let from = match rng.below(6) {
                    0 => first + rng.below(next - first + 1),
                    _ => next,
                };
                term += u64::from(from < next || rng.below(5) == 0);
                let entries = (from..=from + rng.below(4)).map(|i| match rng.below(8) {
                    0 => {
                        let voters = BTreeSet::from([0, 1 + rng.below(3)]);
                        let m = Membership::new_with_defaults(vec![voters], []);
                        Entry::new_membership(log_id(term, i), m)
                    }
                    _ => Entry::new_normal(log_id(term, i), "x".repeat(rng.below(90) as usize)),
                });
                let entries: Vec<Entry> = entries.collect();
                append(&mut store, entries.clone()).await;
                want.entries.truncate((from - first) as usize);
                want.entries.extend(entries);
            }
            9 | 10 if !want.entries.is_empty() => {
                let kept = rng.below(want.entries.len() as u64) as usize;
                let after = want.entries[..kept]
                    .last()
                    .map(|e| e.log_id)
                    .or(want.purged);
                store.truncate_after(after).await.unwrap();
                want.entries.truncate(kept);
            }
            11 | 12 if !want.entries.is_empty() => {
                let purged = rng.below(want.entries.len() as u64) as usize;
                let through = want.entries[purged].log_id;
                if through.index <= covered.load(Ordering::SeqCst) {
                    store.purge(through).await.unwrap();
                    want.entries.drain(..=purged);
                    want.purged = Some(through);
                }
            }
            13 => {
                term += 1;
                let vote = Vote::new(term, rng.below(3));
                store.save_vote(&vote).await.unwrap();
                want.vote = Some(vote);
            }
            14 | 15 => drop(covered.fetch_max(rng.below(last + 1), Ordering::SeqCst)),
            16 | 17 => store.write_indexes(),
            18 if seed % 2 == 1 => {
                let names = fs.names(".index");
                if !names.is_empty() {
                    spoil(&fs, &names, &mut rng);
                    spoiled = true;
                }
            }
            _ => {
                drop(store);
                let (segments, indexes) = (fs.names(".segment"), fs.names(".index"));
                let alone = held(&mut open(&fs.segments_alone(), 1).unwrap()).await;
                fs.whole.store(0, Ordering::SeqCst);
                store = begin();
                let read = fs.whole.load(Ordering::SeqCst);
                if !spoiled {
                    assert_eq!(read, (segments.len() - indexes.len()) as u64, "seed {seed}");
                    unread += indexes.len() as u64;
                }
                let found = held(&mut store).await;
                assert_eq!(found, alone, "seed {seed}: with the indexes, then without");
                assert_eq!(found, want, "seed {seed}: what it was given");
            }
        }
    }
    unread
}

#[test]
fn a_reopen_from_indexes_holds_the_same_log_as_from_the_segments_whatever_became_of_them() {
    let unread: u64 = (0..600).map(|seed| run(life(seed))).sum();
    assert!(unread > 1_000, "{unread} segments opened from an index");
}

/// A store of `n` entries, each alone in a segment, and their indexes written but the last's, which
/// is open.
async fn indexed(fs: &Arc<Watched>, n: u64) -> Store {
    let mut store = open(fs, 1).unwrap();
    store.save_vote(&Vote::new(1, 0)).await.unwrap();
    for i in 0..n {
        append(&mut store, vec![entry(1, i)]).await;
    }
    assert!(store.index_due());
    store.write_indexes();
    assert!(!store.index_due());
    assert_eq!(fs.names(".index").len() + 1, fs.names(".segment").len());
    store
}

/// The segment that holds entry `index` of [`indexed`]: the vote has one of its own after the first.
fn of(index: u64) -> String {
    format!("{:020}", index + 2)
}

/// A segment has its index once the durable Replication checkpoint covers every entry in it, and not
/// before: what an index stands for, the Engine holds.
#[test]
fn a_segment_has_an_index_only_once_the_checkpoint_covers_it() {
    run(async {
        let fs = Watched::new();
        let (mut store, covered) = (open(&fs, 1).unwrap(), Arc::new(AtomicU64::new(0)));
        let bound = Arc::clone(&covered);
        store.hold_purge_to(Box::new(move || Some(bound.load(Ordering::SeqCst))));
        for i in 0..6 {
            append(&mut store, vec![entry(1, i)]).await;
        }
        // Entry `i` lies in segment `i + 1`; the last is written still.
        for (through, indexes) in [(0, 1), (3, 4), (9, 5)] {
            covered.store(through, Ordering::SeqCst);
            assert!(store.index_due());
            store.write_indexes();
            assert_eq!(fs.names(".index").len(), indexes, "through {through}");
            assert!(!store.index_due());
        }
    });
}

/// An index left from another log, of a segment of the same number and the same length, is not
/// believed: the heads of its first and last records are not this one's.
#[test]
fn an_index_of_another_log_s_segment_is_not_believed() {
    run(async {
        let logs = [Watched::new(), Watched::new()];
        for (fs, term) in logs.iter().zip([1, 2]) {
            let mut store = open(fs, 200).unwrap();
            for i in 0..8 {
                append(&mut store, vec![entry(term, i)]).await;
            }
            store.write_indexes();
        }
        let [fs, other] = logs;
        let names = fs.names(".index");
        assert!(!names.is_empty() && names == other.names(".index"));
        for name in &names {
            let segment = name.replace(".index", ".segment");
            assert_eq!(fs.bytes(&segment).len(), other.bytes(&segment).len());
            fs.put(name, &other.bytes(name));
        }
        fs.whole.store(0, Ordering::SeqCst);
        let found = held(&mut open(&fs, 200).unwrap()).await;
        let want: Vec<Entry> = (0..8).map(|i| entry(1, i)).collect();
        assert_eq!(found.entries, want);
        let read = fs.whole.load(Ordering::SeqCst) as usize;
        assert_eq!(read, fs.names(".segment").len(), "each read whole, once");
    });
}

/// While an index's file is created, held as on a slow disk, the log takes appends and votes, gives
/// its entries and is purged, of the segment that index is for too: no lock of it is held. And that
/// index, its segment gone meanwhile, does not stay. Fails with the index written under any lock
/// one of those takes, which never ends.
#[test]
fn nothing_waits_for_an_index_and_one_of_a_segment_purged_meanwhile_does_not_stay() {
    let fs = Watched::new();
    let mut store = open(&fs, 1).unwrap();
    for i in 0..4 {
        run(append(&mut store, vec![entry(1, i)]));
    }
    let (creating, created) = sync_channel(0);
    let (go_on, goes_on) = channel::<()>();
    let hold = move || {
        // Only the first is held.
        if creating.send(()).is_ok() {
            let _ = goes_on.recv();
        }
        false
    };
    *fs.creating.lock().unwrap() = Some(Box::new(hold));
    let writer = store.clone();
    let writing = std::thread::spawn(move || writer.write_indexes());
    created.recv().unwrap();
    let (done, ended) = channel();
    let mut other = store.clone();
    std::thread::spawn(move || {
        run(async {
            append(&mut other, vec![entry(1, 4)]).await;
            other.save_vote(&Vote::new(7, 0)).await.unwrap();
            assert_eq!(other.try_get_log_entries(0..5).await.unwrap().len(), 5);
            other.purge(log_id(1, 1)).await.unwrap();
        });
        done.send(()).unwrap();
    });
    let ended = ended.recv_timeout(Duration::from_secs(10));
    drop(created);
    drop(go_on);
    assert!(ended.is_ok(), "an append, a vote, a read or a purge waits");
    writing.join().unwrap();
    store.write_indexes();
    let (segments, indexes) = (fs.names(".segment"), fs.names(".index"));
    assert!(!segments
        .iter()
        .any(|s| s.starts_with(&format!("{:020}", 2))));
    let of = |s: &String| s.replace(".segment", ".index");
    let sealed: Vec<String> = segments[..segments.len() - 1].iter().map(of).collect();
    assert_eq!(indexes, sealed);
}

/// An index that cannot be written, as on a full disk, costs its segment that index and nothing
/// else: the log goes on, it is not tried again, and a reopen reads the segment whole, after which
/// it may be written.
#[test]
fn an_index_that_cannot_be_written_changes_nothing_else() {
    run(async {
        let fs = Watched::new();
        let mut store = open(&fs, 1).unwrap();
        for i in 0..3 {
            append(&mut store, vec![entry(1, i)]).await;
        }
        let tried = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&tried);
        let full = move || counted.fetch_add(1, Ordering::SeqCst) < u64::MAX;
        *fs.creating.lock().unwrap() = Some(Box::new(full));
        store.write_indexes();
        let sealed = fs.names(".segment").len() as u64 - 1;
        assert_eq!(tried.load(Ordering::SeqCst), sealed, "each once");
        assert!(!store.index_due(), "tried, and told of, again");
        append(&mut store, vec![entry(1, 3)]).await;
        store.purge(log_id(1, 0)).await.unwrap();
        let before = held(&mut store).await;
        assert_eq!(before.entries.len(), 3);
        *fs.creating.lock().unwrap() = None;
        drop(store);
        let mut store = open(&fs, 1).unwrap();
        assert_eq!(held(&mut store).await, before);
        assert!(store.index_due());
        store.write_indexes();
        assert_eq!(fs.names(".index").len() + 1, fs.names(".segment").len());
    });
}

/// A record of an indexed segment damaged: a reopen, which does not read it, holds the log; each
/// way to read it, to send it or to apply it, is an error that names it and gives nothing, and the
/// others read; the index is gone then and not written again; and the next reopen finds the
/// damage, the Replica's state lost, where it would open and meet it again with the index kept.
#[test]
fn damage_in_an_indexed_segment_is_found_as_it_is_read_and_by_the_next_reopen() {
    run(async {
        for way in ["sent", "applied"] {
            let fs = Watched::new();
            drop(indexed(&fs, 6).await);
            let (segment, index) = (of(2) + ".segment", of(2) + ".index");
            // A byte of the entry, past the segment's BEGIN.
            fs.fs.flip(&path(&segment), fs.bytes(&segment).len() - 2);
            let mut store = open(&fs, 1).unwrap();
            assert!(fs.names(".index").contains(&index));
            let read = match way {
                "sent" => store.limited_get_log_entries(2, 3).await,
                _ => store.load(&[log_id(1, 2)]).await,
            };
            let e = read.unwrap_err();
            assert!(e.to_string().contains("entry T1-N0.2"), "{way}: {e}");
            assert_eq!(store.damage(), Some(&*e.to_string()), "{way}");
            assert!(!fs.names(".index").contains(&index), "{way}: {index} stays");
            store.write_indexes();
            assert!(!fs.names(".index").contains(&index), "{way}: written again");
            assert_eq!(store.try_get_log_entries(3..6).await.unwrap().len(), 3);
            drop(store);
            let e = open(&fs, 1).err().expect("the damage is found");
            assert!(state_lost(&e), "{way}: {e}");
            assert!(e.to_string().contains(&segment), "{way}: {e}");
        }
    });
}

/// A read its disk refuses is not damage: the error is the disk's, and no state is lost for it. The
/// segment's index goes all the same, as the next reopen would else not read where the disk fails.
#[test]
fn a_read_the_disk_refuses_is_no_damage() {
    run(async {
        let fs = Watched::new();
        let mut store = indexed(&fs, 4).await;
        fs.refused.store(true, Ordering::SeqCst);
        let e = store.try_get_log_entries(1..2).await.unwrap_err();
        assert!(!state_lost(&e), "{e}");
        assert_eq!(store.damage(), None);
        assert!(!fs.names(".index").contains(&(of(1) + ".index")));
        fs.refused.store(false, Ordering::SeqCst);
        assert_eq!(store.try_get_log_entries(1..2).await.unwrap().len(), 1);
        drop(store);
        assert_eq!(held(&mut open(&fs, 1).unwrap()).await.entries.len(), 4);
    });
}

/// A reopen removes each index without a segment before the last: one a purge cut short left, and
/// one from a log that was here before, which a later segment of its number would else find.
#[test]
fn a_reopen_removes_the_indexes_left_without_a_sealed_segment() {
    run(async {
        let fs = Watched::new();
        let mut store = indexed(&fs, 5).await;
        let first = of(0) + ".index";
        let old = fs.bytes(&first);
        store.purge(log_id(1, 1)).await.unwrap();
        // The segment written still, which its purge's record began.
        let last = fs.names(".segment").pop().unwrap();
        let last = last.replace(".segment", ".index");
        let (before, kept) = (held(&mut store).await, fs.names(".index"));
        drop(store);
        for name in [&first, &last, &(of(40) + ".index")] {
            fs.put(name, &old);
        }
        let mut store = open(&fs, 1).unwrap();
        assert_eq!(fs.names(".index"), kept);
        assert_eq!(held(&mut store).await, before);
    });
}

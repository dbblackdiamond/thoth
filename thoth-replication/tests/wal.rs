//! The Replication WAL's group sync, its purge, and what a reopen makes of damaged segments.
mod common;

use common::*;
use futures_util::{FutureExt, TryStreamExt};
use openraft::entry::RaftEntry;
use openraft::storage::RaftLogStorage;
use openraft::{Membership, RaftLogReader};
use std::collections::{BTreeSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::fs::Fs;
use thoth_replication::{LogStore, Syncer, SEGMENT_BYTES};

const DIR: &str = "/group";

fn open(fs: Arc<dyn Fs>, syncer: &Syncer, segment_bytes: u64) -> io::Result<LogStore<Types>> {
    LogStore::open(fs, Path::new(DIR), syncer, segment_bytes)
}

async fn append(store: &mut LogStore<Types>, entries: Vec<Entry>) {
    let (callback, done) = flushed();
    store.append(entries, callback).await.unwrap();
    done.await.unwrap();
}

fn segments(fs: &dyn Fs) -> Vec<PathBuf> {
    let names = fs.list(Path::new(DIR)).unwrap();
    names.into_iter().map(|n| Path::new(DIR).join(n)).collect()
}

fn read(fs: &dyn Fs, path: &Path) -> Vec<u8> {
    let file = fs.open(path).unwrap();
    let mut bytes = vec![0; file.len() as usize];
    file.read_at(0, &mut bytes).unwrap();
    bytes
}

fn write(fs: &dyn Fs, path: &Path, bytes: &[u8]) {
    fs.remove(path).unwrap();
    fs.create(path).unwrap().append(bytes).unwrap();
}

/// Where each record of `bytes` starts, from its `len` (the format in `wal`'s docs).
fn records(bytes: &[u8]) -> Vec<usize> {
    let (mut starts, mut at) = (Vec::new(), 0);
    while at < bytes.len() {
        starts.push(at);
        at += 8 + u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    }
    starts
}

#[test]
fn concurrent_appends_share_syncs_and_each_is_reported_only_after_a_sync_covering_it() {
    const APPENDS: u64 = 32;
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    run(async {
        let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
        let before = fs.syncs.count();
        fs.syncs.hold(true);
        let mut waiting = Vec::new();
        for index in 0..APPENDS {
            let (callback, done) = flushed();
            store.append([entry(1, index)], callback).await.unwrap();
            waiting.push(done);
        }
        let entries = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(
            entries.len() as u64,
            APPENDS,
            "readable once append returns"
        );
        // Time for the Syncer to report whatever it would.
        std::thread::sleep(Duration::from_millis(50));
        for done in &mut waiting {
            assert!(done.now_or_never().is_none(), "reported before any sync");
        }
        fs.syncs.hold(false);
        for done in waiting {
            done.await.unwrap();
        }
        // The first sync may begin after the first append, the second covers the rest.
        let syncs = fs.syncs.count() - before;
        assert!(syncs <= 2, "{APPENDS} appends took {syncs} syncs");
    });
}

/// A process's Replication groups share the Syncer's threads: opening a store starts none.
#[test]
fn fifty_replication_groups_are_synced_by_one_thread() {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    run(async {
        let mut stores = Vec::new();
        for group in 0..50 {
            let dir = Path::new("/groups").join(group.to_string());
            stores.push(LogStore::<Types>::open(fs.clone(), &dir, &syncer, SEGMENT_BYTES).unwrap());
        }
        let before = fs.syncs.count();
        fs.syncs.hold(true);
        let mut waiting = Vec::new();
        for index in 0..4 {
            for store in &mut stores {
                let (callback, done) = flushed();
                store.append([entry(1, index)], callback).await.unwrap();
                waiting.push(done);
            }
        }
        fs.syncs.hold(false);
        for done in waiting {
            done.await.unwrap();
        }
        let syncs = fs.syncs.count() - before;
        assert!(syncs <= 100, "200 appends to 50 groups took {syncs} syncs");
    });
}

#[test]
fn a_purge_removes_the_segments_it_empties_and_a_reopen_reports_the_purged_log_id() {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    run(async {
        // A record or two a segment.
        let mut store = open(fs.clone(), &syncer, 160).unwrap();
        // The segment each entry is written to.
        let mut holder = Vec::new();
        for index in 0..20 {
            append(&mut store, vec![entry(1, index)]).await;
            holder.push(segments(&*fs).pop().unwrap());
        }
        store.purge(log_id(1, 13)).await.unwrap();
        let left = segments(&*fs);
        assert!(
            holder[0] < holder[13] && holder[13] < holder[14],
            "{holder:?}"
        );
        assert_eq!(
            left[0], holder[14],
            "the segments of entries 0 to 13 alone are gone"
        );
        let held = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(held, (14..20).map(|i| entry(1, i)).collect::<Vec<_>>());
        store.purge(log_id(1, 19)).await.unwrap();
        assert_eq!(
            segments(&*fs).len(),
            1,
            "every segment but the last one is purged"
        );
        drop(store);
        let mut store = open(fs.clone(), &syncer, 160).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(log_id(1, 19)));
        assert_eq!(state.last_log_id, Some(log_id(1, 19)));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
        append(&mut store, vec![entry(2, 20)]).await;
    });
}

/// The store holds in memory only where each entry lies, and reads it back from its segment each
/// time: damage to a record on disk after it was written is found and named, where an entry held
/// in memory would be returned whole. The others still read.
#[test]
fn entries_are_read_back_from_their_segments_and_damage_there_is_found() {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    run(async {
        let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
        append(&mut store, (0..6).map(|i| entry(1, i)).collect()).await;
        let path = segments(&*fs).pop().unwrap();
        let starts = records(&read(&*fs, &path));
        let all: Vec<Entry> = (0..6).map(|i| entry(1, i)).collect();
        assert_eq!(store.try_get_log_entries(..).await.unwrap(), all);
        // Record 0 is the segment's BEGIN; entry 2 is record 3.
        fs.flip(&path, starts[3] + 12);
        let e = store.try_get_log_entries(..).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
        assert!(e.to_string().contains("no entry T1-N0.2 at byte"), "{e}");
        let rest = store.try_get_log_entries(3..).await.unwrap();
        assert_eq!(rest, all[3..]);
    });
}

/// What openraft sends a Replica in one message (thoth-ng-5eyq.128): 1 MiB of entries from the first
/// asked for, or that one alone, however large, never none of those held; and never past the range
/// asked for, as for a probe's few.
#[test]
fn a_message_carries_a_mebibyte_of_entries_or_one() {
    let syncer = Syncer::new(1).unwrap();
    run(async {
        let mut store = open(MemFs::new(), &syncer, SEGMENT_BYTES).unwrap();
        const KIB: usize = 1 << 10;
        let sizes = [1, 600 * KIB, 400 * KIB, 3_000 * KIB, 1, 1, 600 * KIB];
        let sized =
            |(i, &n): (usize, &usize)| Entry::new_normal(log_id(1, i as u64), "x".repeat(n));
        append(&mut store, sizes.iter().enumerate().map(sized).collect()).await;
        for (start, end, want) in [
            (0, 7, 0..3),
            (1, 2, 1..2),
            (2, 7, 2..3),
            (3, 7, 3..4),
            (3, 4, 3..4),
            (4, 7, 4..7),
            (4, 6, 4..6),
            (6, 7, 6..7),
            (6, 6, 6..6),
        ] {
            let sent = store.limited_get_log_entries(start, end).await.unwrap();
            let sent: Vec<u64> = sent.iter().map(|e| e.index()).collect();
            assert_eq!(sent, want.collect::<Vec<u64>>(), "of {start}..{end}");
        }
    });
}

/// What openraft's state machine worker gathers in memory is each entry's log id, whatever it
/// carries, and its Membership, which it answers a change of it with, after a reopen too; its state
/// machine loads them whole. One the log holds another entry in place of, or none, is an error that
/// names it, never passed over (thoth-ng-5eyq.26.4).
#[test]
fn entries_to_apply_are_streamed_blank_and_loaded_whole_or_not_at_all() {
    let syncer = Syncer::new(1).unwrap();
    run(async {
        let fs = MemFs::new();
        let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
        let mut all: Vec<Entry> = (0..6).map(|i| entry(1, i)).collect();
        let changed = Membership::new_with_defaults(vec![BTreeSet::from([0, 1])], []);
        all[3] = Entry::new_membership(log_id(1, 3), changed);
        append(&mut store, all.clone()).await;
        let mut blanks: Vec<Entry> = (2..6).map(|i| Entry::new_blank(log_id(1, i))).collect();
        blanks[1] = all[3].clone();
        let mut again = open(fs, &syncer, SEGMENT_BYTES).unwrap();
        let blank: Vec<Entry> = (again.entries_stream(2..9).await.try_collect().await).unwrap();
        assert_eq!(blank, blanks, "reopened");
        drop(again);
        let blank: Vec<Entry> = (store.entries_stream(2..9).await.try_collect().await).unwrap();
        assert_eq!(blank, blanks);
        let ids: Vec<LogId> = blank.iter().map(|e| e.log_id()).collect();
        assert_eq!(store.load(&ids).await.unwrap(), all[2..]);
        assert_eq!(store.load(&[]).await.unwrap(), []);
        // Entry 4 replaced, as no committed one is, and entry 5 gone with it.
        append(&mut store, vec![entry(2, 4)]).await;
        for (ids, named) in [(&ids[..], "T1-N0.4"), (&ids[3..], "T1-N0.5")] {
            let e = store.load(ids).await.unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
            assert!(e.to_string().contains(named), "{e}");
        }
        assert_eq!(store.load(&ids[..2]).await.unwrap(), all[2..4]);
    });
}

/// Entries to apply that the log no longer holds are an error in place of those after them, which
/// openraft would count applied with them (thoth-ng-5eyq.26.4).
#[test]
fn entries_to_apply_that_are_not_held_are_an_error_not_passed_over() {
    let syncer = Syncer::new(1).unwrap();
    run(async {
        let mut store = open(MemFs::new(), &syncer, SEGMENT_BYTES).unwrap();
        append(&mut store, (0..6).map(|i| entry(1, i)).collect()).await;
        store.purge(log_id(1, 3)).await.unwrap();
        let given: Result<Vec<Entry>, _> = store.entries_stream(2..6).await.try_collect().await;
        let e = given.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
        assert!(e.to_string().contains("entries 2 to 3"), "{e}");
        let given: Vec<Entry> = (store.entries_stream(4..6).await.try_collect().await).unwrap();
        assert_eq!(given.len(), 2);
    });
}

/// The bytes of the segments on the disk.
fn on_disk(fs: &dyn Fs) -> u64 {
    (segments(fs).iter())
        .map(|path| fs.open(path).unwrap().len())
        .sum()
}

/// A store given a smaller segment size seals the larger one it writes at the next record, and
/// those after at the new size; the log reads as before, and once reopened, its segments of two
/// sizes; what it says it takes is what they take on the disk (thoth-ng-5eyq.26.4).
#[test]
fn a_smaller_segment_size_holds_from_the_next_record_and_an_older_log_still_reads() {
    let (fs, syncer) = (MemFs::new(), Syncer::new(1).unwrap());
    run(async {
        let all: Vec<Entry> = (0..12).map(|i| entry(1, i)).collect();
        let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
        append(&mut store, all[..6].to_vec()).await;
        assert_eq!(segments(&*fs).len(), 1);
        assert_eq!(store.bytes(), on_disk(&*fs));
        store.set_segment_bytes(1);
        for e in &all[6..9] {
            append(&mut store, vec![e.clone()]).await;
        }
        assert_eq!(segments(&*fs).len(), 4);
        assert_eq!(store.bytes(), on_disk(&*fs));
        assert_eq!(store.try_get_log_entries(0..9).await.unwrap(), all[..9]);
        drop(store);
        let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
        assert_eq!(store.try_get_log_entries(0..9).await.unwrap(), all[..9]);
        append(&mut store, all[9..].to_vec()).await;
        assert_eq!(segments(&*fs).len(), 4, "the size it is opened with");
        assert_eq!(store.bytes(), on_disk(&*fs));
        store.purge(log_id(1, 7)).await.unwrap();
        assert_eq!(segments(&*fs).len(), 1);
        assert_eq!(store.bytes(), on_disk(&*fs));
    });
}

/// A cut's entry is the last of a segment: of the fewest oldest ones whose removal leaves the level,
/// never less than the least, nor one past the entry given; none where no segment can go.
#[test]
fn a_cut_gives_back_whole_segments_down_to_the_level_and_leaves_the_least() {
    let (fs, syncer) = (MemFs::new(), Syncer::new(1).unwrap());
    run(async {
        // Ten entries, each alone in a segment of the same size but the first and the last, open.
        let mut store = open(fs.clone(), &syncer, 1).unwrap();
        for i in 0..10 {
            append(&mut store, vec![entry(1, i)]).await;
        }
        let all = store.bytes();
        let one = fs.open(&segments(&*fs)[5]).unwrap().len();
        let point = |level: u64, least: u64, upto: u64| store.purge_point(level, least, upto);
        assert_eq!(point(all, 0, 99), None, "within the level");
        assert_eq!(point(all - 1, 0, 99), Some(0), "over it by a byte");
        assert_eq!(point(4 * one, 0, 99), Some(5));
        assert_eq!(point(0, 4 * one, 99), Some(5), "the least left");
        assert_eq!(point(0, 0, 99), Some(8), "never the one written");
        assert_eq!(point(0, 0, 3), Some(3), "nor past the entry given");
        assert_eq!(point(0, all, 99), None);
        let through = point(4 * one, 0, 99).unwrap();
        // The purge's own record in the segment written, not one of its own.
        store.set_segment_bytes(SEGMENT_BYTES);
        store.purge(log_id(1, through)).await.unwrap();
        let left = store.bytes();
        assert!(left < 5 * one && left > 3 * one, "{left} of {all}");
    });
}

/// A segment of six entries, each in a record of its own.
fn six_entries() -> (Arc<MemFs>, PathBuf, Vec<u8>) {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    run(async {
        let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
        append(&mut store, (0..6).map(|i| entry(1, i)).collect()).await;
    });
    let path = segments(&*fs).pop().unwrap();
    let bytes = read(&*fs, &path);
    (fs, path, bytes)
}

fn reopened(fs: Arc<MemFs>) -> io::Result<Vec<Entry>> {
    let syncer = Syncer::new(1).unwrap();
    let mut store = open(fs, &syncer, SEGMENT_BYTES)?;
    run(store.try_get_log_entries(..))
}

#[test]
fn a_torn_or_corrupt_last_record_is_cut_but_corruption_before_a_whole_record_fails_the_reopen() {
    let (fs, path, bytes) = six_entries();
    let starts = records(&bytes);
    assert_eq!(starts.len(), 7, "a BEGIN and six entries");
    let all: Vec<Entry> = (0..6).map(|i| entry(1, i)).collect();

    let mut torn = bytes.clone();
    torn.truncate(bytes.len() - 3);
    let copy = fs.copy();
    write(&*copy, &path, &torn);
    assert_eq!(reopened(copy.clone()).unwrap(), all[..5]);
    assert_eq!(
        read(&*copy, &path),
        bytes[..starts[6]],
        "the torn tail is cut off"
    );

    let mut zeroed = bytes.clone();
    zeroed.extend([0; 100]);
    let copy = fs.copy();
    write(&*copy, &path, &zeroed);
    assert_eq!(reopened(copy).unwrap(), all, "zeros past the last record");

    let mut flipped = bytes.clone();
    flipped[starts[6] + 12] ^= 1;
    let copy = fs.copy();
    write(&*copy, &path, &flipped);
    assert_eq!(
        reopened(copy).unwrap(),
        all[..5],
        "a corrupt last record is a torn one"
    );

    for at in [starts[2] + 12, starts[2], starts[2] + 5] {
        let mut flipped = bytes.clone();
        flipped[at] ^= 1;
        let copy = fs.copy();
        write(&*copy, &path, &flipped);
        let e = reopened(copy).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
        assert!(e.to_string().contains("before the one at byte"), "{e}");
    }
}

#[test]
fn a_record_of_a_later_format_version_fails_the_reopen() {
    let (fs, path, mut bytes) = six_entries();
    let at = records(&bytes)[3];
    let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    bytes[at + 8] = 2;
    let crc = crc32c::crc32c_append(
        crc32c::crc32c(&bytes[at..at + 4]),
        &bytes[at + 8..at + 8 + len],
    );
    bytes[at + 4..at + 8].copy_from_slice(&crc.to_le_bytes());
    write(&*fs, &path, &bytes);
    let e = reopened(fs).unwrap_err();
    assert!(e.to_string().contains("format version 2"), "{e}");
}

/// What `done` is answered with, waiting up to ten seconds for the Syncer's thread.
fn answer(mut done: impl std::future::Future<Output = io::Result<()>> + Unpin) -> io::Result<()> {
    for _ in 0..1000 {
        if let Some(result) = (&mut done).now_or_never() {
            return result;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("a write never answered");
}

#[test]
fn a_panic_in_a_sync_fails_the_writes_waiting_and_the_syncer_s_thread_serves_on() {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
    run(append(&mut store, vec![entry(1, 0)]));
    fs.syncs.panic(true);
    let (callback, done) = flushed();
    run(store.append([entry(1, 1)], callback)).unwrap();
    let e = answer(done).unwrap_err();
    assert!(e.to_string().contains("panicked"), "{e}");
    fs.syncs.panic(false);
    let (callback, _) = flushed();
    let more = run(store.append([entry(1, 2)], callback));
    assert!(
        more.is_err(),
        "the store takes a write after a panic in its sync"
    );
    // The Syncer's one thread lives on, and syncs another store.
    let mut other = open(MemFs::new(), &syncer, SEGMENT_BYTES).unwrap();
    let (callback, done) = flushed();
    run(other.append([entry(1, 0)], callback)).unwrap();
    answer(done).unwrap();
}

/// An entry is durable once a sync that began after it was written completes. A sync in flight
/// when entries were truncated does not make entries at their indexes durable, so a state
/// machine waiting for a later entry there waits for a later sync (INVARIANTS.md RS2).
#[test]
fn a_sync_in_flight_when_entries_are_truncated_makes_none_at_their_indexes_durable() {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    let mut store = open(fs.clone(), &syncer, SEGMENT_BYTES).unwrap();
    let reader = store.clone();
    run(append(&mut store, (1..=3).map(|i| entry(1, i)).collect()));
    answer(Box::pin(reader.durable(3))).unwrap();
    fs.syncs.hold(true);
    let (callback, first) = flushed();
    run(store.append([entry(1, 4), entry(1, 5)], callback)).unwrap();
    // Time for the Syncer's thread to take the sync, and be held in it.
    std::thread::sleep(Duration::from_millis(50));
    let mut five = Box::pin(reader.durable(5));
    assert!(
        (&mut five).now_or_never().is_none(),
        "durable before any sync"
    );
    let mut truncating = store.clone();
    let truncated = std::thread::spawn(move || run(truncating.truncate_after(Some(log_id(1, 3)))));
    std::thread::sleep(Duration::from_millis(50));
    fs.syncs.let_one_pass();
    answer(first).unwrap();
    // The sync begun before the truncation has passed; the truncation's own is held.
    std::thread::sleep(Duration::from_millis(50));
    let early = (&mut five).now_or_never();
    assert!(
        early.is_none(),
        "entry 5 durable through a sync begun before its truncation"
    );
    let mut four = Box::pin(reader.durable(4));
    assert!(
        (&mut four).now_or_never().is_none(),
        "entry 4 durable while there is none"
    );
    fs.syncs.hold(false);
    truncated.join().unwrap().unwrap();
    run(append(&mut store, vec![entry(2, 4)]));
    answer(four).unwrap();
    assert!(five.now_or_never().is_none(), "entry 5 is no more");
}

/// An entry written into a new segment while a sync of the segment before runs is durable only
/// once a sync of its own segment completes (INVARIANTS.md RS2).
#[test]
fn an_entry_written_into_a_new_segment_during_a_sync_is_durable_only_through_its_own_segment_s() {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    // Each append to a segment that holds an entry starts the next one.
    let mut store = open(fs.clone(), &syncer, 1).unwrap();
    let reader = store.clone();
    run(append(&mut store, vec![entry(1, 1)]));
    answer(Box::pin(reader.durable(1))).unwrap();
    fs.syncs.hold(true);
    // Entry 2 starts segment 2, the seal's sync let through; the Syncer's sync of it is held.
    fs.syncs.let_one_pass();
    let (callback, second) = flushed();
    run(store.append([entry(1, 2)], callback)).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    // Entry 3 starts segment 3 while that sync runs: its seal waits behind it.
    let mut appending = store.clone();
    let third = std::thread::spawn(move || {
        let (callback, done) = flushed();
        run(appending.append([entry(1, 3)], callback)).unwrap();
        done
    });
    std::thread::sleep(Duration::from_millis(50));
    fs.syncs.let_one_pass();
    std::thread::sleep(Duration::from_millis(50));
    fs.syncs.let_one_pass();
    let third = third.join().unwrap();
    answer(second).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let mut three = Box::pin(reader.durable(3));
    let early = (&mut three).now_or_never();
    assert!(
        early.is_none(),
        "durable through a sync of the segment before its own"
    );
    fs.syncs.hold(false);
    answer(third).unwrap();
    answer(three).unwrap();
}

/// Two purges at once remove their segments one after the other, oldest first: a power cut
/// while one is removing finds no later segment gone before an earlier one.
#[test]
fn concurrent_purges_remove_segments_oldest_first() {
    let fs = MemFs::new();
    let syncer = Syncer::new(1).unwrap();
    // A record or two a segment.
    let mut store = open(fs.clone(), &syncer, 160).unwrap();
    for index in 0..20 {
        run(append(&mut store, vec![entry(1, index)]));
    }
    fs.removes.hold(true);
    let purge = |mut store: LogStore<Types>, through| {
        std::thread::spawn(move || run(store.purge(log_id(1, through))))
    };
    let first = purge(store.clone(), 5);
    // The first purge holds in the removal of its oldest segment ...
    std::thread::sleep(Duration::from_millis(200));
    let second = purge(store.clone(), 15);
    // ... while the second, unless it waits, removes one of its own.
    std::thread::sleep(Duration::from_millis(200));
    let cut = fs.copy();
    fs.removes.hold(false);
    first.join().unwrap().unwrap();
    second.join().unwrap().unwrap();
    let held = reopened(cut).unwrap();
    // After the first purge, or after both if the second's record was written by the cut.
    let first = held[0].log_id.index;
    assert!(first == 6 || first == 16, "{held:?}");
    assert_eq!(held, (first..20).map(|i| entry(1, i)).collect::<Vec<_>>());
}

async fn wait(done: impl std::future::Future<Output = io::Result<()>>) {
    done.await.unwrap();
}

/// Appends per second and syncs per entry on the real disk:
/// `cargo test -p thoth-replication --release --test wal -- --ignored --nocapture measure`.
#[test]
#[ignore = "a measure, run in release"]
fn measure_group_sync() {
    // (groups, appends in flight in each, Syncer threads, appends in all)
    for (groups, in_flight, threads, appends) in [
        (1, 1, 1, 300),
        (1, 64, 1, 5_000),
        (50, 1, 1, 2_000),
        (50, 8, 1, 10_000),
        (50, 8, 4, 10_000),
    ] {
        let dir = tempfile::TempDir::new().unwrap();
        let fs = CountedFs::new();
        let syncer = Syncer::new(threads).unwrap();
        let data = "x".repeat(1000);
        run(async {
            let mut stores: Vec<_> = (0..groups)
                .map(|g| {
                    let dir = dir.path().join(g.to_string());
                    LogStore::<Types>::open(fs.clone(), &dir, &syncer, SEGMENT_BYTES).unwrap()
                })
                .collect();
            let mut waiting: Vec<VecDeque<_>> = (0..groups).map(|_| VecDeque::new()).collect();
            let before = fs.0.count();
            let start = Instant::now();
            for i in 0..appends {
                let g = i % groups;
                if waiting[g].len() == in_flight {
                    wait(waiting[g].pop_front().unwrap()).await;
                }
                let index = (i / groups) as u64;
                let (callback, done) = flushed();
                let entry = Entry::new_normal(log_id(1, index), data.clone());
                stores[g].append([entry], callback).await.unwrap();
                waiting[g].push_back(done);
            }
            for done in waiting.into_iter().flatten() {
                wait(done).await;
            }
            let elapsed = start.elapsed();
            let syncs = fs.0.count() - before;
            println!(
                "{groups} groups, {in_flight} appends in flight each, {threads} Syncer threads: \
                 {appends} appends of 1 KiB in {elapsed:.2?}, {:.0} appends/s, {:.3} syncs/entry",
                appends as f64 / elapsed.as_secs_f64(),
                syncs as f64 / appends as f64,
            );
        });
    }
}

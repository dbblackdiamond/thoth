//! Sealing off the writer thread (L7): the writer rotates the active log and keeps acknowledging
//! Batches while a background worker seals the old log into a Pack.
mod common;
use common::*;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use thoth_engine::clock::Clock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::{FaultFs, Fs, FsError, FsFile, OpKind};
use thoth_engine::log::{metric_names, AppendError, CommittedBatch, Engine, Shard};
use thoth_engine::manifest::ManifestDelta;
use thoth_engine::telemetry::Telemetry;
use thoth_format::EntryId;

fn seal_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

/// The real filesystem without real syncs, which can hold one named crash point until released,
/// panic at another and fail the sync of staged block directories.
#[derive(Default)]
struct HookFs {
    pause_at: Mutex<Option<&'static str>>,
    panic_at: Mutex<Option<&'static str>>,
    /// (paused there now, released)
    state: Mutex<(bool, bool)>,
    changed: Condvar,
    fail_pack_sync: Arc<AtomicBool>,
}

impl HookFs {
    fn pause_at(point: &'static str) -> Arc<Self> {
        let fs = Arc::new(Self::default());
        *fs.pause_at.lock().unwrap() = Some(point);
        fs
    }

    fn wait_paused(&self) {
        let mut s = self.state.lock().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !s.0 {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!left.is_zero(), "timed out waiting for the pause");
            s = self.changed.wait_timeout(s, left).unwrap().0;
        }
    }

    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }

    /// Releases the pause when dropped. Declared after the Shard, it drops first, also when an
    /// assertion fails: otherwise the Shard's drop would wait forever for the paused seal.
    fn release_on_drop(self: &Arc<Self>) -> ReleaseOnDrop {
        ReleaseOnDrop(Arc::clone(self))
    }
}

struct ReleaseOnDrop(Arc<HookFs>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct HookFile {
    inner: Box<dyn FsFile>,
    fail_sync: Option<Arc<AtomicBool>>,
}

impl FsFile for HookFile {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn append(&mut self, buf: &[u8]) -> Result<(), FsError> {
        self.inner.append(buf)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), FsError> {
        self.inner.read_at(offset, buf)
    }
    fn set_len(&mut self, len: u64) -> Result<(), FsError> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> Result<(), FsError> {
        if self
            .fail_sync
            .as_ref()
            .is_some_and(|f| f.load(Ordering::SeqCst))
        {
            return Err(std::io::Error::other("injected sync failure of a staged .dir").into());
        }
        Ok(())
    }
    fn sync_all(&self) -> Result<(), FsError> {
        self.sync_data()
    }
}

impl Fs for HookFs {
    fn create(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        let staged_pack = path.to_string_lossy().ends_with(".dir.tmp");
        Ok(Box::new(HookFile {
            inner: unsynced_fs().create(path)?,
            fail_sync: staged_pack.then(|| self.fail_pack_sync.clone()),
        }))
    }
    fn open(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        unsynced_fs().open(path)
    }
    fn open_append(&self, path: &Path) -> Result<Box<dyn FsFile>, FsError> {
        unsynced_fs().open_append(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
        unsynced_fs().rename(from, to)
    }
    fn remove(&self, path: &Path) -> Result<(), FsError> {
        unsynced_fs().remove(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>, FsError> {
        unsynced_fs().list(dir)
    }
    fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        unsynced_fs().create_dir_all(path)
    }
    fn sync_dir(&self, _: &Path) -> Result<(), FsError> {
        Ok(())
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        if *self.panic_at.lock().unwrap() == Some(name) {
            panic!("injected panic at {name}");
        }
        if *self.pause_at.lock().unwrap() == Some(name) {
            let mut s = self.state.lock().unwrap();
            if !s.1 {
                s.0 = true;
                self.changed.notify_all();
                while !s.1 {
                    s = self.changed.wait(s).unwrap();
                }
            }
        }
        Ok(())
    }
}

fn batch(i: usize) -> Vec<thoth_format::RecordBody> {
    vec![put(
        &format!("pk-{i}"),
        format!("payload {i} ").repeat(40).as_bytes(),
    )]
}

fn append_n(shard: &Shard, range: std::ops::Range<usize>) {
    for i in range {
        append(shard, &format!("op-{i}"), batch(i)).unwrap();
    }
}

fn assert_readable(shard: &Shard, range: std::ops::Range<usize>, what: &str) {
    for i in range {
        let rev = shard.get(format!("pk-{i}").as_bytes()).unwrap();
        let payload = rev
            .unwrap_or_else(|| panic!("{what}: pk-{i} unreadable"))
            .payload;
        assert_eq!(
            payload,
            cbor_payload(format!("payload {i} ").repeat(40)),
            "{what}"
        );
    }
}

fn sealing_log(h: &Harness) -> std::path::PathBuf {
    h.docs().join("sealing.log")
}

#[test]
fn batches_are_acknowledged_and_readable_while_a_background_seal_is_held() {
    let h = harness_with(seal_config());
    let fs = HookFs::pause_at("seal.pack_synced");
    let shard = Arc::new(h.open(fs.clone()));
    let _release = fs.release_on_drop();
    // Enough for the active log to reach its seal size: the writer rotates, the worker seals.
    append_n(&shard, 0..12);
    fs.wait_paused();
    assert!(
        sealing_log(&h).exists(),
        "the rotated log waits under its sealing name"
    );
    assert!(shard.packs().is_empty(), "the Pack is not published yet");
    // The writer is not held up by the seal: new Batches commit, and every key reads back,
    // from the sealing log and from the new active log. Three fit the new log beside the
    // first rotation's overflow without filling it, which would hold ingest (nre.11's head
    // CRC made a fourth tip it over).
    append_n(&shard, 12..15);
    assert_readable(&shard, 0..15, "while sealing");
    let mut seqs = Vec::new();
    shard.replay(1, |r| seqs.push(r.seq)).unwrap();
    assert_eq!(
        seqs,
        (1..=shard.committed_seq()).collect::<Vec<_>>(),
        "replay reads both logs"
    );

    fs.release();
    eventually("the background seal publishes its Pack", || {
        !shard.packs().is_empty()
    });
    eventually("the sealing log is removed", || !sealing_log(&h).exists());
    assert_readable(&shard, 0..15, "after the seal");
    drop(shard);
    let shard = h.open(unsynced_fs());
    assert_readable(&shard, 0..15, "after reopen");
}

#[test]
fn a_log_full_again_while_its_predecessor_seals_holds_ingest_until_the_seal_finishes() {
    let h = harness_with(seal_config());
    let fs = HookFs::pause_at("seal.pack_synced");
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open(fs.clone())));
    let _release = fs.release_on_drop();
    append_n(&shard, 0..12);
    fs.wait_paused();
    // The new active log fills up while the first seal is held: the writer waits for the seal
    // before rotating again, and Batches queue behind it instead of growing the log further.
    let writer = {
        let shard = shard.clone();
        std::thread::spawn(move || append_n(&shard, 12..40))
    };
    let waiting = || telemetry.snapshot().gauge(metric_names::SEAL_WAITING, &[]) == Some(1.0);
    eventually("the writer waits for the seal", waiting);
    let committed = shard.committed_seq();
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(!writer.is_finished(), "ingest is held back");
    assert_eq!(
        shard.committed_seq(),
        committed,
        "nothing commits while it waits"
    );
    fs.release();
    join_within(writer, "the held Batches");
    assert!(!waiting());
    let waits = telemetry.snapshot().counter(metric_names::SEAL_WAITS, &[]);
    assert!(waits >= Some(1), "{waits:?}");
    shard.settle_seals().unwrap();
    assert_readable(&shard, 0..40, "after the backlog drained");
    assert!(shard.packs().len() >= 2);
}

#[test]
fn an_fsync_failure_in_the_background_seal_fails_the_writer_and_reopen_seals_again() {
    let h = harness_with(seal_config());
    let fs = Arc::new(HookFs::default());
    fs.fail_pack_sync.store(true, Ordering::SeqCst);
    let shard = h.open(fs.clone());
    let mut acked = 0;
    let failure = loop {
        match append(&shard, &format!("op-{acked}"), batch(acked)) {
            Ok(_) => acked += 1,
            Err(e) => break e,
        }
        assert!(acked < 1000, "the failed seal never stopped the writer");
    };
    assert!(matches!(failure, AppendError::Failed(_)), "{failure:?}");
    assert!(shard.packs().is_empty(), "nothing was published");
    assert!(sealing_log(&h).exists(), "the log waits to be sealed again");
    drop(shard);

    let shard = h.open(unsynced_fs());
    assert_readable(&shard, 0..acked, "while the reopened Shard seals again");
    shard.settle_seals().unwrap();
    assert!(
        !shard.packs().is_empty(),
        "the sealing log was sealed on reopen"
    );
    assert!(!sealing_log(&h).exists());
    assert_readable(&shard, 0..acked, "after the seal");
}

/// Committed Batches and `get` after recovery, against what was acknowledged.
fn check_recovered(h: &Harness, fs: Arc<dyn Fs>, acked: usize, what: &str) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: recovery must open: {e}"));
    assert_readable(&shard, 0..acked, what);
    let mut next = 1;
    shard
        .replay(1, |r| {
            assert_eq!(r.seq, next, "{what}: replay is gapless");
            next += 1;
        })
        .unwrap();
    assert_eq!(next, shard.committed_seq() + 1, "{what}");
    shard.settle_seals().unwrap();
    assert!(
        !sealing_log(h).exists(),
        "{what}: the sealing log is sealed"
    );
    assert_readable(&shard, 0..acked, what);
    let mut seq = 1;
    for p in shard.packs() {
        assert_eq!(p.first_seq, seq, "{what}: Packs are gapless");
        seq = p.last_seq + 1;
    }
}

/// Appends until a write fails (a power cut) or `n` Batches are in; returns how many acked.
fn run_until_failure(h: &Harness, fs: Arc<dyn Fs>, n: usize) -> usize {
    let Ok(shard) = h.try_open(fs) else { return 0 };
    for i in 0..n {
        if append(&shard, &format!("op-{i}"), batch(i)).is_err() {
            return i;
        }
    }
    // The last seal may still be running in the background: let it hit the fault too.
    let _ = shard.settle_seals();
    n
}

#[test]
fn two_logs_at_recovery_read_back_and_the_sealing_log_is_sealed_again() {
    let h = harness_with(seal_config());
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    // A power cut once the Pack is written: the sealing log and the new active log both hold
    // committed Batches on reopen.
    fault.arm_crash_point("seal.dirs_synced");
    let shard = h.open(fault.clone());
    let mut acked = 0;
    while !fault.crashed() && acked < 100 {
        if append(&shard, &format!("op-{acked}"), batch(acked)).is_err() {
            break;
        }
        acked += 1;
    }
    assert!(
        fault.crashed(),
        "the background seal reached its crash point"
    );
    drop(shard);
    let fs = fault.recover();
    assert!(
        sealing_log(&h).exists() && h.active_log().exists(),
        "two logs on disk"
    );
    check_recovered(&h, fs, acked, "two logs");
}

/// A recovered active log already past its seal size is rotated at once, and `settle_seals`
/// covers that rotation: it used to answer before the writer's first tick rotated, so a caller
/// saw a sealing log appear after it (thoth-ng-5vb: recovered logs of 4-5 KiB under load).
#[test]
fn settle_seals_covers_the_rotation_a_recovered_full_log_is_due() {
    let mut h = harness_with({
        let mut c = seal_config();
        c.log.seal_size_bytes = 1 << 20;
        c
    });
    let shard = h.open(unsynced_fs());
    append_n(&shard, 0..40);
    assert!(shard.packs().is_empty(), "everything is in the active log");
    drop(shard);
    h.config = seal_config();
    let shard = h.open(unsynced_fs());
    shard.settle_seals().unwrap();
    assert!(
        !shard.packs().is_empty(),
        "the full log was rotated and sealed"
    );
    assert!(!sealing_log(&h).exists());
    assert_readable(&shard, 0..40, "after the seal");
}

#[test]
fn a_rotation_cut_between_its_renames_is_rolled_back() {
    let h = harness_with(seal_config());
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    // The active log is renamed to its sealing name durably; the next log is not in place.
    fault.arm_crash_point("rotate.sealing_synced");
    let acked = run_until_failure(&h, fault.clone(), 100);
    assert!(fault.crashed());
    let fs = fault.recover();
    assert!(!h.active_log().exists() && sealing_log(&h).exists());
    check_recovered(&h, fs, acked, "rolled back");
    assert!(h.active_log().exists());
}

#[test]
fn a_footer_left_on_the_sealing_log_is_cut_and_the_log_sealed_again() {
    use thoth_format::SealFooter;
    let h = harness_with(seal_config());
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    // The seal appended and synced the footer in place, then the power went.
    fault.arm_crash_point("seal.pack_synced");
    let acked = run_until_failure(&h, fault.clone(), 100);
    assert!(fault.crashed());
    let fs = fault.recover();
    let log = std::fs::read(sealing_log(&h)).unwrap();
    SealFooter::decode(&log).expect("the footer is on the sealing log");
    check_recovered(&h, fs, acked, "footer on the sealing log");
}

#[test]
fn a_log_renamed_into_place_but_still_under_its_sealing_name_is_adopted_once() {
    let h = harness_with(seal_config());
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    // `segments/` is synced after the rename, `docs/` is not: the fs keeps both names.
    fault.arm_crash_point("seal.segments_synced");
    let acked = run_until_failure(&h, fault.clone(), 100);
    assert!(fault.crashed());
    let fs = fault.recover();
    assert!(sealing_log(&h).exists());
    assert!(h.segments().join("doc-000001.pack").exists());
    check_recovered(&h, fs, acked, "both names");
}

/// Runs independent cases on a few threads: each mostly waits on fjall's real syncs.
fn par_for_each<T: Sync>(cases: &[T], run: impl Fn(&T) + Sync) {
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(case) = cases.get(i) else { return };
                run(case);
            });
        }
    });
}

const BATCHES: usize = 24;
const SEEDS: [Option<u64>; 3] = [None, Some(1), Some(2)];

fn fault_fs(seed: Option<u64>) -> Arc<FaultFs> {
    Arc::new(match seed {
        None => FaultFs::new(unsynced_fs()),
        Some(seed) => FaultFs::with_partial_dir_entries(unsynced_fs(), seed),
    })
}

#[test]
fn a_crash_at_every_point_of_rotation_background_seal_and_publish_recovers() {
    let points: Vec<(String, u64)> = {
        let h = harness_with(seal_config());
        let fault = fault_fs(None);
        assert_eq!(run_until_failure(&h, fault.clone(), BATCHES), BATCHES);
        fault
            .crash_points_seen()
            .into_iter()
            .filter(|p| {
                ["rotate.", "seal.", "active.", "manifest.", "current."]
                    .iter()
                    .any(|prefix| p.starts_with(prefix))
            })
            .map(|p| {
                let n = fault.crash_point_hits(&p);
                (p, n)
            })
            .collect()
    };
    for expected in [
        "rotate.sealing_renamed",
        "rotate.sealing_synced",
        "active.renamed",
        "seal.pack_synced",
        "seal.dirs_synced",
        "seal.segments_synced",
        "seal.published",
        "seal.log_removed",
    ] {
        assert!(
            points.iter().any(|(p, _)| p == expected),
            "{expected}: {points:?}"
        );
    }
    let cases: Vec<(String, u64, Option<u64>)> = points
        .iter()
        .flat_map(|(p, n)| (1..=*n).flat_map(move |k| SEEDS.map(|s| (p.clone(), k, s))))
        .collect();
    par_for_each(&cases, |(point, k, seed)| {
        let what = format!("{point} #{k}, entry seed {seed:?}");
        let h = harness_with(seal_config());
        let fault = fault_fs(*seed);
        fault.arm_crash_point_at(point, *k);
        let acked = run_until_failure(&h, fault.clone(), BATCHES);
        assert!(
            fault.crashed(),
            "{what} was reached: {} hits of {point}, {acked} acked, all points {:?}",
            fault.crash_point_hits(point),
            fault.crash_points_seen()
        );
        check_recovered(&h, fault.recover(), acked, &what);
    });
}

#[test]
fn a_crash_at_every_namespace_operation_of_rotation_and_background_seal_recovers() {
    const KINDS: [OpKind; 5] = [
        OpKind::Create,
        OpKind::Rename,
        OpKind::SyncDir,
        OpKind::Remove,
        OpKind::SyncData,
    ];
    let counts: Vec<(OpKind, u64)> = {
        let h = harness_with(seal_config());
        let fault = fault_fs(None);
        run_until_failure(&h, fault.clone(), BATCHES);
        KINDS.iter().map(|&op| (op, fault.op_count(op))).collect()
    };
    let cases: Vec<(OpKind, u64, Option<u64>)> = counts
        .iter()
        .flat_map(|&(op, n)| (1..=n).flat_map(move |k| SEEDS.map(|s| (op, k, s))))
        .collect();
    par_for_each(&cases, |&(op, k, seed)| {
        let what = format!("{op:?} #{k}, entry seed {seed:?}");
        let h = harness_with(seal_config());
        let fault = fault_fs(seed);
        fault.crash_at(op, k);
        let acked = run_until_failure(&h, fault.clone(), BATCHES);
        if !fault.crashed() {
            // The fault fires in the next open's recovery: crash there instead.
            drop(h.try_open(fault.clone()));
        }
        check_recovered(&h, fault.recover(), acked, &what);
    });
}

/// Holds the next seal: one Batch, then an age rotation, so the active log is empty while the
/// seal waits at `seal.pack_synced`.
fn hold_next_seal(h: &Harness, shard: &Shard, fs: &HookFs, op: &str) {
    shard.settle_seals().unwrap();
    *fs.pause_at.lock().unwrap() = Some("seal.pack_synced");
    append(shard, op, vec![put(op, b"held")]).unwrap();
    h.clock.advance(h.config.log.seal_age);
    fs.wait_paused();
}

/// A first Pack, sealed, published and below `pk_directory_seq`, for a compaction to take.
fn first_pack(shard: &Shard) -> u64 {
    append_n(shard, 0..12);
    shard.settle_seals().unwrap();
    flush_for_compaction(shard, &seal_config());
    shard.packs()[0].pack_id
}

#[test]
fn ingest_keeps_acknowledging_while_a_reservation_waits_for_the_seal_in_flight() {
    let h = harness_with(seal_config());
    let fs = Arc::new(HookFs::default());
    let shard = Arc::new(h.open(fs.clone()));
    let _release = fs.release_on_drop();
    let first = first_pack(&shard);
    hold_next_seal(&h, &shard, &fs, "held");
    // A Batch in the new active log: the reservation needs a rotation, which must wait for the
    // held seal. It is parked, and the writer keeps committing.
    append(&shard, "pending", vec![put("pending", b"x")]).unwrap();
    let compaction = {
        let shard = shard.clone();
        std::thread::spawn(move || shard.compact_packs(&[first]))
    };
    let ingest = {
        let shard = shard.clone();
        std::thread::spawn(move || {
            for j in 0..5 {
                append(
                    &shard,
                    &format!("small-{j}"),
                    vec![put(&format!("small-{j}"), b"s")],
                )
                .unwrap();
            }
        })
    };
    join_within(ingest, "Batches acknowledged while a reservation waits");
    assert!(
        !compaction.is_finished(),
        "the reservation waits for the seal"
    );
    fs.release();
    let outcome = join_within(compaction, "the compaction once the seal finished").unwrap();
    assert!(
        matches!(outcome, thoth_engine::log::CompactionOutcome::Compacted(_)),
        "{outcome:?}"
    );
    shard.settle_seals().unwrap();
    assert_readable(&shard, 0..12, "after the reservation");
    for j in 0..5 {
        let got = shard.get(format!("small-{j}").as_bytes()).unwrap();
        assert_eq!(got.unwrap().payload, cbor_payload(b"s"));
    }
}

#[test]
fn a_reservation_on_an_empty_active_log_does_not_wait_for_the_seal_in_flight() {
    let h = harness_with(seal_config());
    let fs = Arc::new(HookFs::default());
    let shard = Arc::new(h.open(fs.clone()));
    let _release = fs.release_on_drop();
    let first = first_pack(&shard);
    hold_next_seal(&h, &shard, &fs, "held");
    // The active log is empty: the reservation only replaces it and needs no sealing log.
    let compaction = {
        let shard = shard.clone();
        std::thread::spawn(move || shard.compact_packs(&[first]))
    };
    let outcome = join_within(compaction, "a reservation that needs no seal").unwrap();
    assert!(
        matches!(outcome, thoth_engine::log::CompactionOutcome::Compacted(_)),
        "{outcome:?}"
    );
    // The held seal publishes after a reservation raised the active Pack id past its own.
    fs.release();
    shard.settle_seals().unwrap();
    assert_readable(&shard, 0..12, "after both");
    assert_eq!(
        shard.get(b"held").unwrap().unwrap().payload,
        cbor_payload(b"held")
    );
    let mut seq = 1;
    for p in shard.packs() {
        assert_eq!(p.first_seq, seq, "Packs are gapless");
        seq = p.last_seq + 1;
    }
    drop(shard);
    let shard = h.open(unsynced_fs());
    assert_eq!(
        shard.get(b"held").unwrap().unwrap().payload,
        cbor_payload(b"held")
    );
}

/// A copy of a sealing log, taken while its seal is held, and the Shard after the seal finished.
fn sealing_log_copy(h: &Harness) -> Vec<u8> {
    let fs = HookFs::pause_at("seal.pack_synced");
    let shard = h.open(fs.clone());
    let release = fs.release_on_drop();
    append_n(&shard, 0..12);
    fs.wait_paused();
    let copy = std::fs::read(sealing_log(h)).unwrap();
    drop(release);
    shard.settle_seals().unwrap();
    copy
}

#[test]
fn a_sealing_log_with_bytes_past_its_last_batch_refuses_to_open() {
    let h = harness_with(seal_config());
    let mut copy = sealing_log_copy(&h);
    copy.extend_from_slice(&[0xAB; 100]);
    std::fs::write(sealing_log(&h), copy).unwrap();
    match h.try_open(unsynced_fs()) {
        Err(thoth_engine::log::LogError::Inconsistent { reason, .. }) => {
            assert!(reason.contains("past its last committed Batch"), "{reason}")
        }
        other => panic!(
            "a damaged sealing log must refuse to open: {:?}",
            other.err()
        ),
    }
}

#[test]
fn a_sealing_log_not_below_the_active_log_refuses_to_open() {
    use thoth_format::{FileHeader, FileKind};
    let h = harness_with(seal_config());
    let mut copy = sealing_log_copy(&h);
    let mut header = FileHeader::decode(&copy[..FileHeader::LEN], FileKind::Pack).unwrap();
    header.pack_id = 999;
    copy[..FileHeader::LEN].copy_from_slice(&header.encode(FileKind::Pack));
    std::fs::write(sealing_log(&h), copy).unwrap();
    match h.try_open(unsynced_fs()) {
        Err(thoth_engine::log::LogError::Inconsistent { reason, .. }) => {
            assert!(reason.contains("not below the active log"), "{reason}")
        }
        other => panic!(
            "a misplaced sealing log must refuse to open: {:?}",
            other.err()
        ),
    }
}

#[test]
fn a_failed_seal_keeps_its_pack_staged_against_gc_after_a_reservation() {
    let h = harness_with(seal_config());
    let shard = h.open(unsynced_fs());
    let first = first_pack(&shard);
    append(&shard, "pending", vec![put("pending", b"x")]).unwrap();
    let m = shard.pin().manifest().clone();
    // The active log becomes Pack `sealed`. The reservation publishes the next manifest with a
    // higher active id; the seal's and the compaction's publishes then meet files in the way.
    let sealed = m.active_pack_id;
    for id in [m.manifest_id + 2, m.manifest_id + 3] {
        std::fs::write(h.root.join(format!("MANIFEST-{id:06}")), b"in the way").unwrap();
    }
    let _ = shard.compact_packs(&[first]);
    assert!(shard.settle_seals().is_err(), "the seal's publish failed");
    let pack = h.segments().join(format!("doc-{sealed:06}.pack"));
    assert!(pack.exists(), "the failed seal wrote its Pack");
    assert!(
        shard.pin().manifest().active_pack_id > sealed,
        "below the active id"
    );
    shard.gc().unwrap();
    assert!(
        pack.exists(),
        "GC never deletes a failed seal's staged Pack"
    );
    drop(shard);
    // GC may already have removed them: names of no live manifest.
    for id in [m.manifest_id + 2, m.manifest_id + 3] {
        let _ = std::fs::remove_file(h.root.join(format!("MANIFEST-{id:06}")));
    }
    let shard = h.open(unsynced_fs());
    assert_readable(&shard, 0..12, "after reopen");
    assert_eq!(
        shard.get(b"pending").unwrap().unwrap().payload,
        cbor_payload(b"x")
    );
}

#[test]
fn a_seal_panicking_past_its_pack_rename_keeps_the_pack_staged_against_gc_after_a_reservation() {
    let h = harness_with(seal_config());
    let fs = Arc::new(HookFs::default());
    let shard = h.open(fs.clone());
    let first = first_pack(&shard);
    append(&shard, "pending", vec![put("pending", b"x")]).unwrap();
    let m = shard.pin().manifest().clone();
    // The active log becomes Pack `sealed`, the only copy of "pending" once renamed into it.
    // The reservation publishes a higher active id first; the seal then panics past the rename,
    // and the compaction's publish meets a file in the way.
    let sealed = m.active_pack_id;
    *fs.panic_at.lock().unwrap() = Some("seal.pack_renamed");
    let in_the_way = h.root.join(format!("MANIFEST-{:06}", m.manifest_id + 2));
    std::fs::write(&in_the_way, b"in the way").unwrap();
    let _ = shard.compact_packs(&[first]);
    assert!(shard.settle_seals().is_err(), "the seal panicked");
    let pack = h.segments().join(format!("doc-{sealed:06}.pack"));
    assert!(pack.exists(), "the seal renamed the log into its Pack");
    assert!(
        shard.pin().manifest().active_pack_id > sealed,
        "below the active id"
    );
    shard.gc().unwrap();
    assert!(
        pack.exists(),
        "GC never deletes the staged Pack of a seal that panicked"
    );
    drop(shard);
    let _ = std::fs::remove_file(&in_the_way);
    let shard = h.open(unsynced_fs());
    assert_readable(&shard, 0..12, "after reopen");
    assert_eq!(
        shard.get(b"pending").unwrap().unwrap().payload,
        cbor_payload(b"x")
    );
}

#[test]
fn op_ids_survive_a_seal_and_a_lost_directory_journal() {
    // FaultFs does not model fjall's files: losing the derived directories whole is the worst a
    // power cut can do to them. The sealed Pack then holds the Batches the directory rebuilds.
    let h = harness_with(seal_config());
    let shard = h.open(unsynced_fs());
    let mut acks = Vec::new();
    for i in 0..12 {
        acks.push(append(&shard, &format!("op-{i}"), batch(i)).unwrap());
    }
    shard.settle_seals().unwrap();
    assert!(!shard.packs().is_empty() && !sealing_log(&h).exists());
    drop(shard);
    std::fs::remove_dir_all(h.root.join("derived")).unwrap();
    let shard = h.open(unsynced_fs());
    for (i, ack) in acks.iter().enumerate() {
        let retry = append(&shard, &format!("op-{i}"), batch(i)).unwrap();
        assert_eq!(&retry, ack, "op-{i} dedupes after the rebuild");
    }
    assert_readable(&shard, 0..12, "after the rebuild");
}

/// Holds every seal at `seal.pack_synced` while `held`, letting `permits` through one at a time.
#[derive(Default)]
struct SealGate {
    /// (held, permits)
    state: Mutex<(bool, u32)>,
    changed: Condvar,
}

impl SealGate {
    fn hold(&self, held: bool) {
        self.state.lock().unwrap().0 = held;
        self.changed.notify_all();
    }

    fn let_one_through(&self) {
        self.state.lock().unwrap().1 += 1;
        self.changed.notify_all();
    }
}

/// Stops holding seals when dropped, so a failing test fails instead of hanging.
struct Unhold(Arc<SealGate>);

impl Drop for Unhold {
    fn drop(&mut self) {
        self.0.hold(false);
    }
}

struct SealGateFs(Arc<SealGate>);

impl Fs for SealGateFs {
    fn create(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        unsynced_fs().create(p)
    }
    fn open(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        unsynced_fs().open(p)
    }
    fn open_append(&self, p: &Path) -> Result<Box<dyn FsFile>, FsError> {
        unsynced_fs().open_append(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> Result<(), FsError> {
        unsynced_fs().rename(a, b)
    }
    fn remove(&self, p: &Path) -> Result<(), FsError> {
        unsynced_fs().remove(p)
    }
    fn list(&self, p: &Path) -> Result<Vec<String>, FsError> {
        unsynced_fs().list(p)
    }
    fn create_dir_all(&self, p: &Path) -> Result<(), FsError> {
        unsynced_fs().create_dir_all(p)
    }
    fn sync_dir(&self, _: &Path) -> Result<(), FsError> {
        Ok(())
    }
    fn crash_point(&self, name: &str) -> Result<(), FsError> {
        if name == "seal.pack_synced" {
            let mut s = self.0.state.lock().unwrap();
            while s.0 && s.1 == 0 {
                s = self.0.changed.wait(s).unwrap();
            }
            if s.0 {
                s.1 -= 1;
            }
        }
        Ok(())
    }
}

#[test]
fn a_parked_reservation_is_served_before_the_next_size_rotation_under_backpressure() {
    let h = harness_with(seal_config());
    let gate = Arc::new(SealGate::default());
    let telemetry = Telemetry::new();
    let shard = Arc::new(telemetry.in_scope(|| h.open(Arc::new(SealGateFs(gate.clone())))));
    let _unhold = Unhold(gate.clone());
    let put_i = |s: &Shard, i: usize| {
        let payload = format!("payload {i} ").repeat(40);
        append(
            s,
            &format!("op-{i}"),
            vec![put(&format!("pk-{}", i % 50), payload.as_bytes())],
        )
        .unwrap();
    };
    let mut i = 0;
    while shard.packs().len() < 3 {
        put_i(&shard, i);
        i += 1;
        shard.settle_seals().unwrap();
    }
    flush_for_compaction(&shard, &h.config);
    let inputs: Vec<u64> = shard.packs().iter().take(2).map(|p| p.pack_id).collect();
    // Hold every seal; rotate once so a seal is in flight; leave a Batch in the new log, so the
    // reservation parks.
    gate.hold(true);
    while !sealing_log(&h).exists() {
        put_i(&shard, i);
        i += 1;
    }
    put_i(&shard, i);
    i += 1;
    let compaction = {
        let shard = shard.clone();
        std::thread::spawn(move || shard.compact_packs(&inputs))
    };
    // Sustained ingest fills the log: the writer waits for the held seal.
    let ingest = {
        let (shard, start) = (shard.clone(), i);
        std::thread::spawn(move || {
            for j in start..start + 200 {
                put_i(&shard, j);
            }
        })
    };
    eventually("the writer waits for the held seal", || {
        telemetry.snapshot().gauge(metric_names::SEAL_WAITING, &[]) == Some(1.0)
    });
    assert!(!compaction.is_finished(), "the reservation is parked");
    // One seal through: the parked reservation goes before the full log's own rotation, so
    // the compaction finishes while every later seal is still held.
    gate.let_one_through();
    let outcome = join_within(
        compaction,
        "the reservation served before the next rotation",
    );
    assert!(
        matches!(
            outcome,
            Ok(thoth_engine::log::CompactionOutcome::Compacted(_))
        ),
        "{outcome:?}"
    );
    gate.hold(false);
    join_within(ingest, "the remaining ingest");
    shard.settle_seals().unwrap();
}

#[test]
fn a_parked_reservation_gets_the_failure_when_the_seal_fails_the_writer() {
    let h = harness_with(seal_config());
    let fs = Arc::new(HookFs::default());
    let shard = Arc::new(h.open(fs.clone()));
    let _release = fs.release_on_drop();
    let first = first_pack(&shard);
    hold_next_seal(&h, &shard, &fs, "held");
    append(&shard, "pending", vec![put("pending", b"x")]).unwrap();
    // The held seal's publish will meet files under the next manifest names and fail.
    let m = shard.pin().manifest().manifest_id;
    for id in [m + 1, m + 2] {
        std::fs::write(h.root.join(format!("MANIFEST-{id:06}")), b"in the way").unwrap();
    }
    let compaction = {
        let shard = shard.clone();
        std::thread::spawn(move || shard.compact_packs(&[first]))
    };
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert!(
        !compaction.is_finished(),
        "the reservation is parked behind the held seal"
    );
    fs.release();
    // The failed seal fails the writer, which answers every parked request instead of leaving
    // the compaction waiting forever.
    let outcome = join_within(compaction, "the parked reservation's answer");
    assert!(
        matches!(outcome, Err(thoth_engine::log::LogError::WriterStopped(_))),
        "{outcome:?}"
    );
}

/// How long the writer may take to answer a write while a manifest publish is held: it answers
/// in milliseconds; a writer waiting on the publisher never answers until the publish ends.
const HELD_PUBLISH_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

fn manifests_on_disk(h: &Harness) -> usize {
    let names = std::fs::read_dir(&h.root)
        .unwrap()
        .map(|e| e.unwrap().file_name());
    names
        .filter(|n| n.to_string_lossy().starts_with("MANIFEST-"))
        .count()
}

/// Holds a manifest publish of another thread inside the publisher lock, just before its
/// `CURRENT` rename, as a rename that takes seconds under disk load would, and lets manifest GC
/// fall due. Each of 20 writes must still be answered within [`HELD_PUBLISH_BOUND`]: the writer
/// never waits on the publisher (thoth-ng-5eyq.74). Released, the publish commits, and the
/// periodic GC, which waited for it off the writer, removes the superseded manifests.
fn writes_are_answered_while_a_publish_is_held(
    h: &Harness,
    shard: Arc<Shard>,
    fs: &HookFs,
    write: impl Fn(&Shard, u64) + Send + 'static,
) {
    for _ in 0..3 {
        shard.publish(ManifestDelta::default()).unwrap();
    }
    assert!(manifests_on_disk(h) > 2);
    *fs.pause_at.lock().unwrap() = Some("current.synced");
    let publisher = {
        let shard = Arc::clone(&shard);
        std::thread::spawn(move || shard.publish(ManifestDelta::default()).map(|_| ()))
    };
    fs.wait_paused();
    h.clock.advance(h.config.manifest.gc_interval);
    // Many writer ticks: one that ran GC on the writer would be waiting on the publisher now.
    std::thread::sleep(std::time::Duration::from_millis(100));
    let (answered, answers) = std::sync::mpsc::channel();
    let writer = {
        let shard = Arc::clone(&shard);
        std::thread::spawn(move || {
            for i in 0..20 {
                write(&shard, i);
                if answered.send(i).is_err() {
                    return;
                }
            }
        })
    };
    for i in 0..20 {
        let got = answers.recv_timeout(HELD_PUBLISH_BOUND);
        assert_eq!(
            got,
            Ok(i),
            "write {i} unanswered within {HELD_PUBLISH_BOUND:?} while a publish is held"
        );
    }
    fs.release();
    join_within(writer, "the writes");
    join_within(publisher, "the held publish").unwrap();
    eventually("periodic GC removes the superseded manifests", || {
        manifests_on_disk(h) <= 2
    });
}

/// Compaction stays off (`compaction.interval` 0): a compaction reservation's publish on the
/// writer still waits out a held publish, which these tests do not cover (thoth-ng-5eyq.84).
fn gc_config() -> EngineConfig {
    let mut c = small_config();
    c.manifest.gc_interval = std::time::Duration::from_secs(1);
    c.validate().unwrap();
    c
}

#[test]
fn one_copy_writes_are_acknowledged_while_a_manifest_publish_is_held_in_its_rename() {
    let h = harness_with(gc_config());
    let fs = Arc::new(HookFs::default());
    let shard = Arc::new(h.open(fs.clone()));
    let _release = fs.release_on_drop();
    writes_are_answered_while_a_publish_is_held(&h, shard.clone(), &fs, |shard, i| {
        append(
            shard,
            &format!("op-{i}"),
            vec![put(&format!("pk-{i}"), b"v")],
        )
        .unwrap();
    });
    for i in 0..20 {
        assert!(shard.get(format!("pk-{i}").as_bytes()).unwrap().is_some());
    }
}

#[test]
fn committed_entries_are_applied_while_a_manifest_publish_is_held_in_its_rename() {
    let h = harness_with(gc_config());
    let fs = Arc::new(HookFs::default());
    let directories = h.root.join("derived").join("directories");
    let engine = Engine::open(&directories, h.config.clone()).unwrap();
    let shard = engine.open_replicated_shard(fs.clone(), &h.root, IDENTITY, h.clock.clone());
    let shard = Arc::new(shard.unwrap());
    let _release = fs.release_on_drop();
    let at = h.clock.now_ms();
    writes_are_answered_while_a_publish_is_held(&h, shard.clone(), &fs, move |shard, i| {
        let op_id = format!("op-{i}").into_bytes();
        let mutations = vec![put(&format!("pk-{i}"), b"v")];
        let batch = shard.prepare_replicated(op_id, mutations, at, 3_600_000);
        let committed = CommittedBatch {
            entry: EntryId {
                primary_term: 1,
                index: i + 1,
            },
            proposed_at_ms: at,
            op_id_retention_ms: 3_600_000,
            batch: batch.unwrap().0,
        };
        block_on(shard.apply_committed(committed)).unwrap();
    });
    assert_eq!(shard.applied().unwrap().entry.unwrap().index, 20);
}

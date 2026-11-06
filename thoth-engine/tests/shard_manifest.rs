//! A Shard publishes each sealed Pack in a new manifest, reconciles the manifest with the log on
//! open, and refuses a manifest that disagrees with the log.
mod common;
use common::*;
use thoth_engine::config::EngineConfig;
use thoth_engine::log::LogError;

fn sealing_config() -> EngineConfig {
    let mut c = small_config();
    c.pack.block_target_min_bytes = 512;
    c.pack.block_target_max_bytes = 2048;
    c.log.seal_size_bytes = 4096;
    c.compaction.small_pack_max_bytes = 4096;
    c.validate().unwrap();
    c
}

/// Fills until at least `packs` Packs are published and returns how many are: a seal that is
/// slow under load lets the appends roll over into more.
fn fill(h: &Harness, packs: usize) -> usize {
    let shard = h.open_real();
    let mut i = 0;
    while shard.packs().len() < packs {
        let payload = format!("payload {i} ").repeat(40);
        append(
            &shard,
            &format!("op-{i}"),
            vec![put(&format!("pk-{i}"), payload.as_bytes())],
        )
        .unwrap();
        i += 1;
    }
    // A later rotation may still be sealing: let it publish, so the Packs are stable.
    shard.settle_seals().unwrap();
    shard.packs().len()
}

fn manifests(h: &Harness) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(&h.root)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("MANIFEST-"))
        .collect();
    names.sort();
    names
}

#[test]
fn each_seal_publishes_its_pack_and_gc_drops_superseded_manifests() {
    let h = harness_with(sealing_config());
    let shard = h.open_real();
    let first = shard.pin();
    assert!(first.manifest().packs.is_empty());
    let mut i = 0;
    while shard.packs().len() < 2 {
        let payload = format!("payload {i} ").repeat(40);
        append(
            &shard,
            &format!("op-{i}"),
            vec![put(&format!("pk-{i}"), payload.as_bytes())],
        )
        .unwrap();
        i += 1;
    }
    // A later rotation may still be sealing in the background.
    shard.settle_seals().unwrap();
    let now = shard.pin();
    let m = now.manifest();
    assert_eq!(m.packs, shard.packs());
    let last = m.packs.last().unwrap();
    assert_eq!(m.active_pack_id, last.pack_id + 1);
    assert!(m.manifest_id >= first.manifest().manifest_id + 2);
    assert_eq!(m.derived_checkpoints.committed_seq, last.last_seq);

    shard.gc().unwrap();
    let kept = manifests(&h);
    let name = |id: u64| format!("MANIFEST-{id:06}");
    assert!(
        kept.contains(&name(first.manifest().manifest_id)),
        "pinned: {kept:?}"
    );
    assert!(kept.contains(&name(m.manifest_id)));
    let first_id = first.manifest().manifest_id;
    drop(first);
    drop(now);
    shard.gc().unwrap();
    let current = shard.pin().manifest().manifest_id;
    assert_eq!(
        manifests(&h),
        vec![name(current - 1), name(current)],
        "the predecessor stays as the fallback"
    );
    assert!(!manifests(&h).contains(&name(first_id)));
}

#[test]
fn a_shard_without_a_manifest_adopts_its_packs() {
    let h = harness_with(sealing_config());
    fill(&h, 2);
    let packs = h.open_real().packs();
    for name in manifests(&h) {
        std::fs::remove_file(h.root.join(name)).unwrap();
    }
    std::fs::remove_file(h.root.join("CURRENT")).unwrap();
    let shard = h.open_real();
    assert_eq!(shard.packs(), packs);
    assert_eq!(shard.pin().manifest().packs, packs);
}

#[test]
fn a_manifest_ahead_of_the_log_is_refused() {
    let short = harness_with(sealing_config());
    let short_packs = fill(&short, 1);
    let long = harness_with(sealing_config());
    fill(&long, short_packs + 1);
    std::fs::copy(long.root.join("CURRENT"), short.root.join("CURRENT")).unwrap();
    for name in manifests(&long) {
        std::fs::copy(long.root.join(&name), short.root.join(&name)).unwrap();
    }
    match short.try_open(std::sync::Arc::new(thoth_engine::fs::RealFs)) {
        Err(LogError::Inconsistent { reason, .. }) => assert!(reason.contains("ahead"), "{reason}"),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened with a manifest ahead of the log"),
    }
}

#[test]
fn a_manifest_listing_a_missing_pack_is_refused() {
    let h = harness_with(sealing_config());
    fill(&h, 2);
    for ext in ["pack", "dir"] {
        std::fs::remove_file(h.segments().join(format!("doc-000001.{ext}"))).unwrap();
    }
    match h.try_open(std::sync::Arc::new(thoth_engine::fs::RealFs)) {
        Err(LogError::Inconsistent { reason, .. }) => {
            assert!(reason.contains("missing"), "{reason}")
        }
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened without a listed Pack"),
    }
}

#[test]
fn a_shard_without_a_manifest_missing_its_first_pack_is_refused_and_publishes_nothing() {
    let h = harness_with(sealing_config());
    fill(&h, 2);
    for name in manifests(&h) {
        std::fs::remove_file(h.root.join(name)).unwrap();
    }
    std::fs::remove_file(h.root.join("CURRENT")).unwrap();
    for ext in ["pack", "dir"] {
        std::fs::remove_file(h.segments().join(format!("doc-000001.{ext}"))).unwrap();
    }
    match h.try_open(std::sync::Arc::new(thoth_engine::fs::RealFs)) {
        Err(LogError::Inconsistent { reason, .. }) => {
            assert!(reason.contains("but 1 was expected"), "{reason}")
        }
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("opened with a hole before the first Pack"),
    }
    assert!(manifests(&h).is_empty(), "a refused open publishes nothing");
}

#[test]
fn gc_during_a_replay_never_deletes_a_pack_the_replay_still_reads() {
    use std::sync::mpsc;
    use thoth_engine::manifest::ManifestDelta;
    let h = harness_with(sealing_config());
    fill(&h, 2);
    let shard = h.open_real();
    let last = shard.packs().last().unwrap().pack_id;
    let committed = shard.committed_seq();
    let pack_file = h.segments().join(format!("doc-{last:06}.pack"));
    let (entered, entered_rx) = mpsc::channel();
    let (go, go_rx) = mpsc::channel::<()>();
    std::thread::scope(|s| {
        let shard = &shard;
        let replay = s.spawn(move || {
            let mut seqs = Vec::new();
            shard
                .replay(1, |r| {
                    if seqs.is_empty() {
                        entered.send(()).unwrap();
                        go_rx.recv().unwrap();
                    }
                    seqs.push(r.seq);
                })
                .map(|()| seqs)
        });
        entered_rx.recv().unwrap();
        // The replay is inside the first Pack. Drop the last one from the manifest, as compaction
        // drops replaced Packs, and publish again so no committed manifest lists it.
        let published = shard
            .publish(ManifestDelta {
                remove_packs: vec![last],
                ..Default::default()
            })
            .and_then(|_| shard.publish(ManifestDelta::default()))
            .and_then(|_| shard.gc());
        let kept = pack_file.exists();
        // Release the replay before any assertion, so a failure reports instead of hanging.
        go.send(()).unwrap();
        published.unwrap();
        assert!(kept, "the replay's pin keeps the Pack it still reads");
        let seqs = replay.join().unwrap().expect("the replay reads every Pack");
        assert_eq!(seqs, (1..=committed).collect::<Vec<_>>());
    });
    shard.gc().unwrap();
    assert!(
        !pack_file.exists(),
        "a released pin lets GC delete the Pack"
    );
}

#[test]
fn a_corrupt_current_manifest_in_steady_state_falls_back_and_loses_nothing() {
    let h = harness_with(sealing_config());
    fill(&h, 3);
    let shard = h.open_real();
    let expected: Vec<_> = (0..20)
        .map(|i| shard.get(format!("pk-{i}").as_bytes()).unwrap())
        .collect();
    let committed = shard.committed_seq();
    shard.gc().unwrap();
    let current = shard.pin().manifest().manifest_id;
    drop(shard);
    let path = h.root.join(format!("MANIFEST-{current:06}"));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[20] ^= 0x40;
    std::fs::write(&path, bytes).unwrap();
    let shard = h.open_real();
    assert_eq!(shard.committed_seq(), committed);
    let got: Vec<_> = (0..20)
        .map(|i| shard.get(format!("pk-{i}").as_bytes()).unwrap())
        .collect();
    assert_eq!(got, expected, "every committed record still reads");
}

#[test]
fn gc_after_a_committed_seal_whose_publish_failed_keeps_the_pack() {
    let h = harness_with(sealing_config());
    let shard = h.open_real();
    let m = shard.pin().manifest().clone();
    // The background seal's publish meets a file under its manifest name and fails, after the
    // Pack is written. The writer stops; the Pack is unlisted, and the failed seal keeps it
    // staged.
    std::fs::write(
        h.root.join(format!("MANIFEST-{:06}", m.manifest_id + 1)),
        b"in the way",
    )
    .unwrap();
    let mut acked = Vec::new();
    for i in 0..1000 {
        let payload = format!("payload {i} ").repeat(40);
        let pk = format!("pk-{i}");
        if append(
            &shard,
            &format!("op-{i}"),
            vec![put(&pk, payload.as_bytes())],
        )
        .is_err()
        {
            break;
        }
        acked.push((pk, payload));
    }
    assert!(shard.packs().is_empty(), "the publish failed");
    let pack = h
        .segments()
        .join(format!("doc-{:06}.pack", m.active_pack_id));
    assert!(pack.exists(), "the seal wrote its Pack");
    shard.gc().unwrap();
    assert!(pack.exists(), "GC never deletes a staged Pack");
    // Sealed in place: the log is the Pack now.
    assert!(!h.docs().join("sealing.log").exists());
    drop(shard);
    let shard = h.open_real();
    assert_eq!(shard.packs().len(), 1, "open adopts the Pack");
    for (pk, payload) in &acked {
        let got = shard.get(pk.as_bytes()).unwrap().expect("acknowledged");
        assert_eq!(got.payload, cbor_payload(payload.as_bytes()));
    }
}

/// Holds the first `seal.published` crash point once armed: the background seal has published
/// its manifest and not yet moved the readers' view, so this holds a seal exactly there.
struct HoldActiveOpen {
    inner: std::sync::Arc<dyn thoth_engine::fs::Fs>,
    armed: std::sync::atomic::AtomicBool,
    entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl thoth_engine::fs::Fs for HoldActiveOpen {
    fn create(
        &self,
        p: &std::path::Path,
    ) -> Result<Box<dyn thoth_engine::fs::FsFile>, thoth_engine::fs::FsError> {
        self.inner.create(p)
    }
    fn open(
        &self,
        p: &std::path::Path,
    ) -> Result<Box<dyn thoth_engine::fs::FsFile>, thoth_engine::fs::FsError> {
        self.inner.open(p)
    }
    fn crash_point(&self, name: &str) -> Result<(), thoth_engine::fs::FsError> {
        if name == "seal.published" && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.entered
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            self.release.lock().unwrap().take().unwrap().recv().unwrap();
        }
        Ok(())
    }
    fn open_append(
        &self,
        p: &std::path::Path,
    ) -> Result<Box<dyn thoth_engine::fs::FsFile>, thoth_engine::fs::FsError> {
        self.inner.open_append(p)
    }
    fn rename(
        &self,
        a: &std::path::Path,
        b: &std::path::Path,
    ) -> Result<(), thoth_engine::fs::FsError> {
        self.inner.rename(a, b)
    }
    fn remove(&self, p: &std::path::Path) -> Result<(), thoth_engine::fs::FsError> {
        self.inner.remove(p)
    }
    fn list(&self, p: &std::path::Path) -> Result<Vec<String>, thoth_engine::fs::FsError> {
        self.inner.list(p)
    }
    fn create_dir_all(&self, p: &std::path::Path) -> Result<(), thoth_engine::fs::FsError> {
        self.inner.create_dir_all(p)
    }
    fn sync_dir(&self, p: &std::path::Path) -> Result<(), thoth_engine::fs::FsError> {
        self.inner.sync_dir(p)
    }
}

type Hold = (
    std::sync::Arc<HoldActiveOpen>,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Sender<()>,
);

fn hold_active_open() -> Hold {
    use std::sync::{mpsc, Arc, Mutex};
    let (entered_tx, entered) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let fs = Arc::new(HoldActiveOpen {
        inner: Arc::new(thoth_engine::fs::RealFs),
        armed: std::sync::atomic::AtomicBool::new(false),
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
    });
    (fs, entered, release)
}

#[test]
fn a_replay_between_a_seals_publish_and_its_view_swap_visits_each_record_once() {
    use std::sync::atomic::Ordering;
    use thoth_engine::manifest::ManifestDelta;
    let h = harness_with(sealing_config());
    let (fs, entered, release) = hold_active_open();
    let shard = h.open(fs.clone());
    let release = release;
    append(&shard, "a", vec![put("a", b"1")]).unwrap();
    let committed = shard.committed_seq();
    fs.armed.store(true, Ordering::SeqCst);
    h.clock.advance(h.config.log.seal_age);
    entered.recv().unwrap();
    // The view now pins a manifest listing the new Pack, with the old active log and its
    // committed length: both hold the sealed records.
    shard.publish(ManifestDelta::default()).unwrap();
    let mut seqs = Vec::new();
    shard.replay(1, |r| seqs.push(r.seq)).unwrap();
    assert_eq!(
        seqs,
        (1..=committed).collect::<Vec<_>>(),
        "each record once, in order"
    );
    release.send(()).unwrap();
}

#[test]
fn a_publish_between_a_seals_manifest_and_its_view_swap_keeps_the_newest_pin_and_the_new_active_log(
) {
    use std::sync::atomic::Ordering;
    use thoth_engine::manifest::ManifestDelta;
    let h = harness_with(sealing_config());
    let (fs, entered, release) = hold_active_open();
    let shard = h.open(fs.clone());
    // Declared after the Shard so it drops first: a failed assertion inside the window
    // releases the seal instead of hanging the Shard's drop.
    let release = release;
    append(&shard, "before", vec![put("sealed", b"in the Pack")]).unwrap();
    let before_seal = shard.view_manifest_id();
    fs.armed.store(true, Ordering::SeqCst);
    h.clock.advance(h.config.log.seal_age);
    entered.recv().unwrap();
    // The seal has published its manifest and not yet swapped the view.
    let seal_manifest = shard.pin().manifest().manifest_id;
    assert!(seal_manifest > before_seal);
    assert_eq!(
        shard.view_manifest_id(),
        before_seal,
        "the seal has not swapped yet"
    );
    let newer = shard.publish(ManifestDelta::default()).unwrap();
    assert_eq!(shard.view_manifest_id(), newer.manifest_id);
    release.send(()).unwrap();
    // The writer finishes the rotation before it takes the next Batch.
    append(&shard, "after", vec![put("tail", b"in the new active log")]).unwrap();
    assert!(
        shard.view_manifest_id() >= newer.manifest_id,
        "the rotation's older pin did not replace the newer one"
    );
    shard.settle_seals().unwrap();
    assert_eq!(shard.packs().len(), 1);
    assert_eq!(
        shard
            .get(b"tail")
            .unwrap()
            .expect("read from the new active log")
            .payload,
        cbor_payload(b"in the new active log")
    );
    assert_eq!(
        shard.get(b"sealed").unwrap().unwrap().payload,
        cbor_payload(b"in the Pack")
    );

    // The pins the view let go (its own old one, and the seal's never installed) are released:
    // once two later publishes make them neither current nor predecessor, GC deletes them.
    shard.publish(ManifestDelta::default()).unwrap();
    shard.publish(ManifestDelta::default()).unwrap();
    shard.gc().unwrap();
    let kept = manifests(&h);
    for gone in [before_seal, seal_manifest, newer.manifest_id] {
        assert!(
            !kept.contains(&format!("MANIFEST-{gone:06}")),
            "MANIFEST-{gone:06} is still pinned: {kept:?}"
        );
    }
}

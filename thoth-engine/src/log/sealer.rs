//! The background seal worker (L7): turns the rotated log under its sealing name into a Pack in
//! place, publishes it, and moves the readers' view off the sealing log. The writer keeps
//! committing to the new active log meanwhile.
use super::compaction::PoolHold;
use super::metrics::LogMetrics;
use super::{pack, LogError, Shared};
use crate::config::PackConfig;
use crate::fs::FsFile;
use crate::manifest::{ManifestDelta, Staged};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::time::Duration;
use thoth_format::FileHeader;

/// One rotated log to seal.
pub(crate) struct SealJob {
    /// The writer's append handle: the seal appends the footer to it.
    pub file: Box<dyn FsFile>,
    pub header: FileHeader,
    /// Its committed length: every byte below is a committed Batch. An interrupted seal may
    /// have left its footer, or part of it, past it.
    pub len: u64,
    /// The active log's Pack id after the rotation, published with the Pack.
    pub active_pack_id: u64,
    /// Keeps GC off the Pack id, below `active_pack_id` once the rotation is published, until
    /// the Pack is.
    pub staged: Staged,
}

/// Seals each job in turn and reports each outcome on `done`. A panic is reported as a failure:
/// the writer must learn of it, or it would wait forever. Every `gc_every` by the Shard's clock,
/// checked each `tick`, it runs manifest GC: GC holds the manifest publisher across its syncs and
/// waits out any publish's, so the writer, which applies entries, never runs it (thoth-ng-5eyq.74).
/// A compaction reservation's publish still waits out a GC run on the writer (thoth-ng-5eyq.84).
pub(crate) fn run(
    shared: Arc<Shared>,
    config: PackConfig,
    (tick, gc_every): (Duration, Duration),
    pool: PoolHold,
    metrics: LogMetrics,
    jobs: Receiver<SealJob>,
    done: Sender<Result<(), LogError>>,
) {
    // A failed seal's Pack may be written and unpublished, below `active_pack_id`: its staging
    // keeps GC off it until the Shard closes, and the next open adopts it or seals again.
    let mut failed: Vec<Staged> = Vec::new();
    let mut last_gc = shared.clock.now_ms();
    loop {
        match jobs.recv_timeout(tick) {
            Ok(job) => {
                let outcome = catch_unwind(AssertUnwindSafe(|| {
                    seal(&shared, &config, &pool, &metrics, job, &mut failed)
                }))
                .unwrap_or_else(|_| {
                    Err(LogError::WriterStopped(
                        "the background seal worker panicked".into(),
                    ))
                });
                if let Err(error) = &outcome {
                    tracing::error!(%error, "background seal failed; the Shard must be reopened");
                }
                if done.send(outcome).is_err() {
                    return;
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        let now = shared.clock.now_ms();
        if now.saturating_sub(last_gc) >= gc_every.as_millis() as u64 {
            // Not fatal: a failed GC leaves garbage, and the next run recomputes reachability.
            match catch_unwind(AssertUnwindSafe(|| shared.gc())) {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => tracing::warn!(%error, "manifest GC failed"),
                Err(_) => tracing::error!("manifest GC panicked"),
            }
            last_gc = now;
        }
    }
}

fn seal(
    shared: &Shared,
    config: &PackConfig,
    pool: &PoolHold,
    metrics: &LogMetrics,
    job: SealJob,
    failed: &mut Vec<Staged>,
) -> Result<(), LogError> {
    let SealJob {
        mut file,
        header,
        len,
        active_pack_id,
        staged,
    } = job;
    // In `run`'s frame before the seal renames the log into the Pack: a panic past that rename
    // unwinds out of here and must still leave the Pack staged, or periodic GC deletes the only
    // copy of its Batches once a reservation raised the active Pack id past it (M6).
    failed.push(staged);
    publish(
        shared,
        config,
        pool,
        metrics,
        (&mut *file, &header, len),
        active_pack_id,
    )?;
    drop(failed.pop());
    finish(shared, metrics)
}

/// Seals the log into its Pack in place, publishes it and moves the view off the sealing log.
fn publish(
    shared: &Shared,
    config: &PackConfig,
    pool: &PoolHold,
    metrics: &LogMetrics,
    (file, header, len): (&mut dyn FsFile, &FileHeader, u64),
    active_pack_id: u64,
) -> Result<(), LogError> {
    let fs = &*shared.fs;
    let (log, segments) = (&shared.paths.sealing, &shared.paths.segments);
    let built = pack::seal(fs, (file, log), header, len, segments, config, pool)?;
    metrics.seal_peak.set(built.peak as f64);
    let last_seq = built.info.last_seq;
    // Defensive: the PK and Operation directories share one fjall batch and journal, and catch-up
    // rebuilds both from the published Pack, so nothing depends on this sync; it only bounds
    // that work after a power cut.
    shared.ops.persist()?;
    shared.manifests.publish(ManifestDelta {
        add_packs: vec![built.info],
        sums: built.sums.into(),
        min_active_pack_id: Some(active_pack_id),
        committed_seq: Some(last_seq),
        pk_directory_seq: Some(shared.pk.durable_seq()),
        ..Default::default()
    })?;
    fs.crash_point("seal.published")?;
    let pin = shared
        .manifests
        .pin()
        .expect("a manifest was just published");
    {
        // Whichever pin the view ends with is this one or newer, so it lists the Pack.
        let mut view = shared.advance_view(pin, None);
        debug_assert!(view.pin.manifest().canonical_checkpoint() >= last_seq);
        view.sealing = None;
    }
    Ok(())
}

/// Makes the sealing log's name durably gone: the seal renamed it into `segments/`. Until then
/// the fs may keep both names, and open removes the sealing one once the Pack is published.
fn finish(shared: &Shared, metrics: &LogMetrics) -> Result<(), LogError> {
    let fs = &*shared.fs;
    fs.sync_dir(&shared.paths.docs)?;
    fs.crash_point("seal.log_removed")?;
    metrics.seals.increment(1);
    Ok(())
}

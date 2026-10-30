//! The background seal worker (L7): turns the rotated log under its sealing name into a Pack,
//! publishes it, moves the readers' view off the sealing log, and removes the log. The writer
//! keeps committing to the new active log meanwhile.
use super::compaction::PoolHold;
use super::metrics::LogMetrics;
use super::{pack, LogError, Shared};
use crate::config::PackConfig;
use crate::fs::FsFile;
use crate::manifest::{ManifestDelta, Staged};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Arc;
use thoth_format::FileHeader;

/// One rotated log to seal.
pub(crate) struct SealJob {
    pub file: Box<dyn FsFile>,
    pub header: FileHeader,
    /// Its length: every byte is a committed Batch.
    pub len: u64,
    /// The active log's Pack id after the rotation, published with the Pack.
    pub active_pack_id: u64,
    /// Keeps GC off the Pack id, below `active_pack_id` once the rotation is published, until
    /// the Pack is.
    pub staged: Staged,
}

/// Seals each job in turn and reports each outcome on `done`. A panic is reported as a failure:
/// the writer must learn of it, or it would wait forever.
pub(crate) fn run(
    shared: Arc<Shared>,
    config: PackConfig,
    pool: PoolHold,
    metrics: LogMetrics,
    jobs: Receiver<SealJob>,
    done: Sender<Result<(), LogError>>,
) {
    // A failed seal's Pack may be written and unpublished, below `active_pack_id`: its staging
    // keeps GC off it until the Shard closes, and the next open adopts it or seals again.
    let mut failed: Vec<Staged> = Vec::new();
    for job in jobs {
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
        file,
        header,
        len,
        active_pack_id,
        staged,
    } = job;
    let outcome = publish(
        shared,
        config,
        pool,
        metrics,
        (&*file, &header, len),
        active_pack_id,
    );
    match outcome {
        Ok(()) => {
            drop(staged);
            finish(shared, metrics)
        }
        Err(e) => {
            failed.push(staged);
            Err(e)
        }
    }
}

/// Writes the Pack, publishes it and moves the view off the sealing log.
fn publish(
    shared: &Shared,
    config: &PackConfig,
    pool: &PoolHold,
    metrics: &LogMetrics,
    (file, header, len): (&dyn FsFile, &FileHeader, u64),
    active_pack_id: u64,
) -> Result<(), LogError> {
    let fs = &*shared.fs;
    let built = pack::seal(fs, file, header, len, &shared.paths.segments, config, pool)?;
    metrics.seal_peak.set(built.peak as f64);
    let last_seq = built.info.last_seq;
    // Defensive: the PK and Operation directories share one fjall batch and journal, and catch-up
    // rebuilds both from the published Pack, so nothing depends on this sync; it only bounds
    // that work after a power cut.
    shared.ops.persist()?;
    shared.manifests.publish(ManifestDelta {
        add_packs: vec![built.info],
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

/// Removes the sealing log, whose records the published Pack now holds.
fn finish(shared: &Shared, metrics: &LogMetrics) -> Result<(), LogError> {
    let fs = &*shared.fs;
    // Readers that cloned the sealing log's handle keep reading it after the removal.
    fs.remove(&shared.paths.sealing)?;
    fs.sync_dir(&shared.paths.docs)?;
    fs.crash_point("seal.log_removed")?;
    metrics.seals.increment(1);
    Ok(())
}

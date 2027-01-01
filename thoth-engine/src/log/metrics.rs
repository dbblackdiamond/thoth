//! Canonical log metrics and the budgets that backpressure ingest. Gauges a Shard reports on its
//! own carry a `shard` label ([`super::ShardIdentity::label`]); Engine-wide ones and the counters
//! and histograms, which sum over Shards, carry none.
use super::ShardIdentity;
use crate::config::Pool;
use crate::telemetry::POOL_BYTES;
use metrics::{Counter, Gauge, Histogram};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub mod names {
    /// Batches per group commit (histogram).
    pub const GROUP_BATCHES: &str = "thoth_log_group_batches";
    /// Group commits (counter).
    pub const GROUPS: &str = "thoth_log_groups_total";
    /// Duration of each active-log sync, seconds (histogram).
    pub const SYNC_SECONDS: &str = "thoth_log_sync_seconds";
    /// Active-log syncs (counter).
    pub const SYNCS: &str = "thoth_log_syncs_total";
    /// Total time in active-log syncs, microseconds (counter).
    pub const SYNC_MICROS: &str = "thoth_log_sync_micros_total";
    /// Wall time in `thoth-trim`'s `malloc_trim` calls, microseconds (counter; Linux glibc,
    /// on the global recorder only: the thread outlives any scope).
    pub const MALLOC_TRIM_MICROS: &str = "thoth_malloc_trim_micros_total";
    /// `thoth-trim` ticks skipped as resident was at or below `THOTH_MALLOC_TRIM_ABOVE` (counter;
    /// Linux glibc, global recorder only).
    pub const MALLOC_TRIM_SKIPPED: &str = "thoth_malloc_trim_skipped_total";
    /// Batches admitted and not yet resolved (gauge).
    pub const BACKLOG_BATCHES: &str = "thoth_log_backlog_batches";
    /// Bytes of the active log, header included (gauge, per `shard`).
    pub const ACTIVE_BYTES: &str = "thoth_log_active_bytes";
    /// Expired Op ids deleted by the sweep (counter).
    pub const OPS_SWEPT: &str = "thoth_ops_swept_total";
    /// Expiry entries examined per sweep batch (histogram).
    pub const OPS_SWEEP_BATCH_ENTRIES: &str = "thoth_ops_sweep_batch_entries";
    /// Most bytes the last seal's working buffers held at once (gauge, per `shard`).
    pub const SEAL_PEAK_BYTES: &str = "thoth_log_seal_peak_bytes";
    /// Largest read-buffer capacity the last open's scan of the active log allocated, refused
    /// opens included (gauge, per `shard`). Not the process's peak memory.
    pub const RECOVERY_PEAK_BYTES: &str = "thoth_log_recovery_peak_bytes";
    /// Times the writer waited for a background seal before rotating again (counter).
    pub const SEAL_WAITS: &str = "thoth_log_seal_waits_total";
    /// 1 while the writer waits for a background seal, holding ingest back (gauge).
    pub const SEAL_WAITING: &str = "thoth_log_seal_waiting";
    /// Active logs sealed into Packs (counter).
    pub const SEALS: &str = "thoth_log_seals_total";
    /// Seq covered by the PK directory's durable runs (gauge, per `shard`).
    pub const PK_DIRECTORY_SEQ: &str = "thoth_pk_directory_seq";
    /// Committed Seq minus `pk_directory_seq` (gauge, per `shard`).
    pub const PK_DIRECTORY_LAG: &str = "thoth_pk_directory_lag_seqs";
    /// Committed Seq minus `visibility_seq`: what search does not exclude yet (gauge, per
    /// `shard`). Grows without bound when no visibility worker runs.
    pub const VISIBILITY_LAG: &str = "thoth_visibility_lag_seqs";
    /// Committed Seq minus the compaction horizon (gauge, per `shard`).
    pub const COMPACTION_HORIZON_LAG: &str = "thoth_compaction_horizon_lag_seqs";
    /// Delete jobs submitted and not completed (gauge, per `shard`).
    pub const DELETE_JOBS_PENDING: &str = "thoth_delete_jobs_pending";
    /// Now minus the time the oldest retention pin was taken, seconds; 0 without one (gauge,
    /// per `shard`): a Move that stopped shows here before the disk does.
    pub const RETENTION_PIN_AGE: &str = "thoth_retention_pin_age_seconds";
    /// The Packed Seqs past the lowest retention pin's Seq, which compaction may not take while
    /// it is held (CL9); 0 without one (gauge, per `shard`).
    pub const RETENTION_PIN_HELD_BACK: &str = "thoth_retention_pin_held_back_seqs";
    /// Failed steps of the Shard's background visibility worker, the last one included when an
    /// error only a reopened Shard clears stops it (counter, per `shard`).
    pub const VISIBILITY_FAILURES: &str = "thoth_visibility_failures_total";
    /// Total time the writer waited for PK directory flushes, seconds (gauge). Stays 0 unless
    /// the last-resort write stall fires.
    pub const PK_STALL_SECONDS: &str = "thoth_pk_directory_stall_seconds";
    /// Most frozen PK memtables seen queued for flush right after a fjall batch (gauge).
    pub const PK_FROZEN_MEMTABLES_PEAK: &str = "thoth_pk_directory_frozen_memtables_peak";
    /// Now minus the commit time of the oldest committed Seq the Segments do not cover or
    /// visibility has not applied, seconds; 0 when caught up or without a Deriver (gauge, per
    /// `shard`, ADR-0007).
    pub const INGEST_LAG_SECONDS: &str = "thoth_ingest_lag_seconds";
    /// [`INGEST_LAG_SECONDS`] without the pending Delete jobs: now minus the commit time of the
    /// oldest committed Seq above `min(segment_coverage, visibility_seq)`, seconds (gauge, per
    /// `shard`).
    pub const INGEST_COVERAGE_LAG_SECONDS: &str = "thoth_ingest_coverage_lag_seconds";
    /// 1 while the Shard's appends are rate limited to a cap (gauge, per `shard`).
    pub const INGEST_THROTTLED: &str = "thoth_ingest_throttled";
    /// A throttled Shard's cap over its capacity estimate, unbounded while the cap rises after
    /// the lag fell, 1 when not throttled (gauge, per `shard`).
    pub const INGEST_THROTTLE_FACTOR: &str = "thoth_ingest_throttle_factor";
    /// The capacity estimate the cap is a fraction of: the Shard's derive rate last measured
    /// with its lag at or above `search.freshness_resume`, Seqs per second; 0 until measured
    /// (gauge, per `shard`).
    pub const INGEST_CAPACITY: &str = "thoth_ingest_capacity_seqs_per_second";
    /// Time the Shard's appends were rate limited, milliseconds (counter, per `shard`).
    pub const INGEST_THROTTLED_MILLIS: &str = "thoth_ingest_throttled_millis_total";
    /// Duration of each `get`, seconds (histogram).
    pub const GET_SECONDS: &str = "thoth_get_seconds";
    /// Canonical compactions published (counter).
    pub const COMPACTION_RUNS: &str = "thoth_compaction_runs_total";
    /// Compactions abandoned because the compaction pool was full (counter).
    pub const COMPACTION_BACKOFFS: &str = "thoth_compaction_backoffs_total";
    /// Bytes of the Packs compactions replaced (counter).
    pub const COMPACTION_BYTES_IN: &str = "thoth_compaction_bytes_in_total";
    /// Bytes of the Packs compactions wrote (counter).
    pub const COMPACTION_BYTES_OUT: &str = "thoth_compaction_bytes_out_total";
    /// Dead revisions over Puts in the last compaction's inputs (gauge).
    pub const COMPACTION_DEAD_RATIO: &str = "thoth_compaction_dead_ratio";
}

#[derive(Clone)]
pub(crate) struct LogMetrics {
    pub group_batches: Histogram,
    pub groups: Counter,
    pub sync_seconds: Histogram,
    pub syncs: Counter,
    pub sync_micros: Counter,
    pub active_bytes: Gauge,
    pub seal_peak: Gauge,
    pub recovery_peak: Gauge,
    pub seals: Counter,
    pub seal_waits: Counter,
    pub seal_waiting: Gauge,
    pub ops_swept: Counter,
    pub pk_seq: Gauge,
    pub pk_lag: Gauge,
    /// [`names::VISIBILITY_LAG`], [`names::COMPACTION_HORIZON_LAG`],
    /// [`names::DELETE_JOBS_PENDING`], [`names::RETENTION_PIN_AGE`] and
    /// [`names::RETENTION_PIN_HELD_BACK`], set through `Shared`.
    pub visibility_lag: [Gauge; 5],
    pub pk_stall_seconds: Gauge,
    pub pk_frozen_peak: Gauge,
    pub memtable_pool: Gauge,
    pub op_cache_pool: Gauge,
    pub ops_sweep_batch: Histogram,
    /// [`names::INGEST_LAG_SECONDS`], [`names::INGEST_THROTTLED`],
    /// [`names::INGEST_THROTTLE_FACTOR`], [`names::INGEST_COVERAGE_LAG_SECONDS`] and
    /// [`names::INGEST_CAPACITY`], set through
    /// `Shared`'s throttle.
    pub throttle: [Gauge; 5],
    pub throttled_millis: Counter,
}

impl LogMetrics {
    /// The gauges labeled with this Shard, which its close zeroes.
    pub fn shard_gauges(&self) -> [Gauge; 15] {
        [
            self.active_bytes.clone(),
            self.seal_peak.clone(),
            self.recovery_peak.clone(),
            self.pk_seq.clone(),
            self.pk_lag.clone(),
            self.visibility_lag[0].clone(),
            self.visibility_lag[1].clone(),
            self.visibility_lag[2].clone(),
            self.visibility_lag[3].clone(),
            self.visibility_lag[4].clone(),
            self.throttle[0].clone(),
            self.throttle[1].clone(),
            self.throttle[2].clone(),
            self.throttle[3].clone(),
            self.throttle[4].clone(),
        ]
    }

    pub fn new(identity: &ShardIdentity) -> Self {
        use names::*;
        let shard = identity.label();
        Self {
            group_batches: metrics::histogram!(GROUP_BATCHES),
            groups: metrics::counter!(GROUPS),
            sync_seconds: metrics::histogram!(SYNC_SECONDS),
            syncs: metrics::counter!(SYNCS),
            sync_micros: metrics::counter!(SYNC_MICROS),
            active_bytes: metrics::gauge!(ACTIVE_BYTES, "shard" => shard.clone()),
            seal_peak: metrics::gauge!(SEAL_PEAK_BYTES, "shard" => shard.clone()),
            recovery_peak: metrics::gauge!(RECOVERY_PEAK_BYTES, "shard" => shard.clone()),
            seals: metrics::counter!(SEALS),
            seal_waits: metrics::counter!(SEAL_WAITS),
            seal_waiting: metrics::gauge!(SEAL_WAITING),
            ops_swept: metrics::counter!(OPS_SWEPT),
            pk_seq: metrics::gauge!(PK_DIRECTORY_SEQ, "shard" => shard.clone()),
            pk_lag: metrics::gauge!(PK_DIRECTORY_LAG, "shard" => shard.clone()),
            visibility_lag: [
                metrics::gauge!(VISIBILITY_LAG, "shard" => shard.clone()),
                metrics::gauge!(COMPACTION_HORIZON_LAG, "shard" => shard.clone()),
                metrics::gauge!(DELETE_JOBS_PENDING, "shard" => shard.clone()),
                metrics::gauge!(RETENTION_PIN_AGE, "shard" => shard.clone()),
                metrics::gauge!(RETENTION_PIN_HELD_BACK, "shard" => shard.clone()),
            ],
            pk_stall_seconds: metrics::gauge!(PK_STALL_SECONDS),
            pk_frozen_peak: metrics::gauge!(PK_FROZEN_MEMTABLES_PEAK),
            memtable_pool: metrics::gauge!(POOL_BYTES, "pool" => Pool::Memtable.name()),
            op_cache_pool: metrics::gauge!(POOL_BYTES, "pool" => Pool::OpCache.name()),
            ops_sweep_batch: metrics::histogram!(OPS_SWEEP_BATCH_ENTRIES),
            throttle: [
                metrics::gauge!(INGEST_LAG_SECONDS, "shard" => shard.clone()),
                metrics::gauge!(INGEST_THROTTLED, "shard" => shard.clone()),
                metrics::gauge!(INGEST_THROTTLE_FACTOR, "shard" => shard.clone()),
                metrics::gauge!(INGEST_COVERAGE_LAG_SECONDS, "shard" => shard.clone()),
                metrics::gauge!(INGEST_CAPACITY, "shard" => shard.clone()),
            ],
            throttled_millis: metrics::counter!(INGEST_THROTTLED_MILLIS, "shard" => shard),
        }
    }
}

/// A hard budget of units (bytes or Batches). Acquiring waits until enough units are free; the
/// gauge reports the units held. One per [`super::Engine`], shared by its Shards. Fair: the
/// semaphore serves waiters first come first served, whichever Shard they belong to.
///
/// The semaphore counts granules of `granule` units, the smallest that keeps the whole budget
/// within the `u32` permits one request may take, so any budget works (4 GiB and more of
/// bytes included). A request rounds up to whole granules; below 4 Gi units a granule is 1.
#[derive(Clone)]
pub(crate) struct Budget {
    sem: Arc<Semaphore>,
    total: u64,
    granule: u64,
    granules: u64,
    gauge: Gauge,
    /// Requests that ever found too few units and queued, for tests that order waiters.
    queued: Arc<std::sync::atomic::AtomicU64>,
    /// Requests queued now, so a holder can give units back to them (INVARIANTS R5).
    waiting: Arc<std::sync::atomic::AtomicU64>,
}

impl Budget {
    pub fn new(total: u64, gauge: Gauge) -> Self {
        let granule = total.div_ceil(u64::from(u32::MAX)).max(1);
        let granules = total.div_ceil(granule);
        let budget = Self {
            sem: Arc::new(Semaphore::new(granules as usize)),
            total,
            granule,
            granules,
            gauge,
            queued: Arc::default(),
            waiting: Arc::default(),
        };
        budget.report();
        budget
    }

    /// [`Self::acquire`], for a holder outside the Engine: given back, and the gauge told, once
    /// dropped.
    pub async fn share(&self, units: u64) -> Share {
        Share(Some(self.acquire(units).await), self.clone())
    }

    /// Granules for `units`, at most the whole budget.
    fn granules(&self, units: u64) -> u32 {
        units.div_ceil(self.granule).min(self.granules) as u32
    }

    /// Holds `units`, capped at the whole budget so one maximal Batch always fits.
    pub async fn acquire(&self, units: u64) -> OwnedSemaphorePermit {
        let permit = self.queue(self.granules(units)).await;
        self.report();
        permit
    }

    /// Waits for `granules` in the semaphore's FIFO order, counted in `queued` and, while it
    /// waits, in `waiting`.
    async fn queue(&self, granules: u32) -> OwnedSemaphorePermit {
        use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
        /// Counted in `waiting` while true, until the request is served or dropped.
        struct Waiting<'a>(&'a AtomicU64, bool);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.fetch_sub(1, Relaxed);
                }
            }
        }
        let mut acquire = std::pin::pin!(Arc::clone(&self.sem).acquire_many_owned(granules));
        let mut waiting = Waiting(&self.waiting, false);
        let mut first = true;
        std::future::poll_fn(|cx| {
            let poll = std::future::Future::poll(acquire.as_mut(), cx);
            // A pending first poll has joined the semaphore's queue.
            if std::mem::take(&mut first) && poll.is_pending() {
                self.queued.fetch_add(1, Relaxed);
                waiting.0.fetch_add(1, Relaxed);
                waiting.1 = true;
            }
            poll
        })
        .await
        .expect("the semaphore is never closed")
    }

    /// Holds `units` if they are free right now; more than the whole budget never fits.
    pub fn try_acquire(&self, units: u64) -> Option<OwnedSemaphorePermit> {
        if units > self.total {
            return None;
        }
        let permit = Arc::clone(&self.sem)
            .try_acquire_many_owned(self.granules(units))
            .ok()?;
        self.report();
        Some(permit)
    }

    /// Waits for `units` in the semaphore's FIFO order, for at most `timeout`, or until
    /// `cancel` is notified: a waiter is served before any later `try_acquire`, so a busy holder
    /// cannot keep retaking them.
    pub fn acquire_within(
        &self,
        units: u64,
        timeout: std::time::Duration,
        cancel: Option<&tokio::sync::Notify>,
    ) -> Option<OwnedSemaphorePermit> {
        if units > self.total {
            return None;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("a current-thread runtime builds");
        let granules = self.granules(units);
        let permit = runtime.block_on(async {
            let cancelled = async {
                match cancel {
                    Some(n) => n.notified().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                permit = self.queue(granules) => Some(permit),
                _ = tokio::time::sleep(timeout) => None,
                _ = cancelled => None,
            }
        })?;
        self.report();
        Some(permit)
    }

    /// Requests that have queued so far, for tests that order waiters.
    pub fn queued(&self) -> u64 {
        self.queued.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Requests queued now, waiting for units.
    pub fn waiting(&self) -> u64 {
        self.waiting.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn report(&self) {
        let held = (self.granules - self.sem.available_permits() as u64) * self.granule;
        self.gauge.set(held.min(self.total) as f64);
    }
}

/// A share of one of the Engine's budgets ([`super::Shard::ingest_share`]), or of what stands in
/// for one ([`super::Shard::apply_share`]).
pub struct Share(pub(super) Option<OwnedSemaphorePermit>, pub(super) Budget);

impl Drop for Share {
    fn drop(&mut self) {
        self.0 = None;
        self.1.report();
    }
}

#[cfg(test)]
mod budget_tests {
    use super::Budget;

    fn budget(total: u64) -> Budget {
        Budget::new(total, metrics::gauge!("test_budget"))
    }

    #[test]
    fn a_budget_beyond_u32_units_rounds_requests_up_to_whole_granules() {
        // 5 GiB + 1 byte: a granule is 2 bytes and the budget G = ceil(total / 2) granules, so
        // 3 bytes take 2 granules. total - 1 bytes are G - 1 granules: they would fit only if
        // the 3 bytes had rounded down to 1.
        let total = (5u64 << 30) + 1;
        let b = budget(total);
        let three = b.try_acquire(3).expect("fits");
        assert!(
            b.try_acquire(total - 1).is_none(),
            "3 bytes rounded down to one granule"
        );
        let rest = b
            .try_acquire(total - 3)
            .expect("the G - 2 granules left fit");
        drop((three, rest));
        let all = b
            .try_acquire(total)
            .expect("the whole budget fits once released");
        drop(all);
    }

    #[test]
    fn a_request_over_the_whole_budget_never_fits() {
        let b = budget(1000);
        assert!(b.try_acquire(1001).is_none());
        assert!(b.try_acquire(1000).is_some());
        let big = budget((5u64 << 30) + 1);
        assert!(big.try_acquire((5u64 << 30) + 2).is_none());
    }
}

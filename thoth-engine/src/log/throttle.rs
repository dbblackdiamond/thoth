//! Ingest flow control (ADR-0007). A Shard's indexing lag is now minus the commit time of its
//! oldest committed Seq that the Segments do not cover, visibility has not applied, or that
//! submitted a Delete job not completed yet. Above
//! `search.freshness_target` the Shard's client appends are rate limited to a fraction of its
//! recent derive rate, until the lag falls below `search.freshness_resume`; the factor then steps
//! up to [`CEILING_PERCENT`] before the throttle turns off.
use super::metrics::LogMetrics;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A throttle starts admitting this percentage of the derive rate...
const START_PERCENT: u32 = 90;
/// ...and steps down by this much each window its backlog of Seqs did not shrink...
const STEP_PERCENT: u32 = 10;
/// ...to at most this floor. Once the lag is below the resume it steps up as much each window...
const FLOOR_PERCENT: u32 = 20;
/// ...to this ceiling, held a window before the throttle turns off: released straight to full
/// speed, ingest outran the derive rate ~5x and the lag (an age) overshot to ~200 s (q6s).
const CEILING_PERCENT: u32 = 150;
/// A stage's check window, and how far back the derive rate is measured.
const WINDOW_MS: u64 = 10_000;

pub(crate) struct Throttle {
    /// Appends are rate limited: the only thing an unthrottled append reads.
    on: AtomicBool,
    /// Derivers attached to the Shard. Without one nothing is derived: no lag is tracked.
    derivers: Arc<AtomicUsize>,
    /// Woken by every update while throttled, and on release.
    wake: tokio::sync::Notify,
    state: Mutex<State>,
    target_ms: u64,
    resume_ms: u64,
    /// Commit times are sampled at most this often (`log.maintenance_interval`).
    sample_ms: u64,
    metrics: [::metrics::Gauge; 4],
    throttled_millis: ::metrics::Counter,
}

#[derive(Default)]
struct State {
    /// `(first Seq of a group, its commit time)`, at most one per `sample_ms`, from the
    /// oldest at or below the oldest unsettled Seq: a Seq committed at or after its entry's
    /// time, at most `sample_ms` later.
    commits: VecDeque<(u64, u64)>,
    /// `(time seen, frontier)` at each advance of the frontier, back to the newest at least
    /// `WINDOW_MS` before the newest.
    advances: VecDeque<(u64, u64)>,
    /// Seqs that may be admitted; negative after a Batch larger than what was left.
    tokens: f64,
    refilled_at: u64,
    /// Seqs per millisecond admitted while throttled.
    rate: f64,
    percent: u32,
    /// The lag fell below the resume: the factor steps up, not down.
    rising: bool,
    /// When the current stage started, and the backlog of Seqs then.
    stage: (u64, u64),
    /// Throttled time is counted up to here.
    counted_at: u64,
}

impl State {
    fn refill(&mut self, now: u64) {
        let elapsed = now.saturating_sub(self.refilled_at) as f64;
        // At most a window's worth: an idle throttled Shard saves up no more.
        self.tokens = (self.tokens + self.rate * elapsed).min(self.rate * WINDOW_MS as f64);
        self.refilled_at = self.refilled_at.max(now);
    }
}

/// Counts a Deriver attached to its Shard while held.
pub struct Attached(Arc<AtomicUsize>);

impl Drop for Attached {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Throttle {
    pub fn new(config: &crate::config::EngineConfig, metrics: &LogMetrics) -> Self {
        let ms = |d: std::time::Duration| d.as_millis() as u64;
        metrics.throttle[2].set(1.0);
        Self {
            on: AtomicBool::new(false),
            derivers: Arc::default(),
            wake: tokio::sync::Notify::new(),
            state: Mutex::default(),
            target_ms: ms(config.search.freshness_target),
            resume_ms: ms(config.search.freshness_resume),
            sample_ms: ms(config.log.maintenance_interval),
            metrics: metrics.throttle.clone(),
            throttled_millis: metrics.throttled_millis.clone(),
        }
    }

    pub fn attach(&self) -> Attached {
        self.derivers.fetch_add(1, Ordering::Relaxed);
        Attached(Arc::clone(&self.derivers))
    }

    /// Whether a Deriver is attached. Relaxed: a hint that orders no data, like every read of
    /// the count; a Deriver attaching meanwhile is seen on the next read.
    pub fn derived(&self) -> bool {
        self.derivers.load(Ordering::Relaxed) > 0
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Waits until a Batch of `seqs` Seqs may be appended: at once unless throttled.
    pub async fn admit(&self, seqs: u64, clock: &dyn crate::clock::Clock) {
        while self.on.load(Ordering::Acquire) {
            let notified = self.wake.notified();
            let mut notified = std::pin::pin!(notified);
            // Registered before the check, so a wake between the check and the await counts.
            notified.as_mut().enable();
            if self.take(seqs, clock.now_ms()) {
                return;
            }
            notified.await;
        }
    }

    fn take(&self, seqs: u64, now: u64) -> bool {
        let mut s = self.state();
        if !self.on.load(Ordering::Acquire) {
            return true;
        }
        s.refill(now);
        if s.tokens <= 0.0 {
            return false;
        }
        s.tokens -= seqs as f64;
        true
    }

    /// The writer's when it fails: it updates no more, and the Batches fail at the writer.
    pub fn release(&self) {
        let _s = self.state();
        self.on.store(false, Ordering::Release);
        self.metrics[1].set(0.0);
        self.metrics[2].set(1.0);
        self.wake.notify_waiters();
    }

    /// The writer's, after each group commit: `first_seq` is the group's first Seq.
    pub fn note_commit(&self, first_seq: u64, now: u64) {
        if self.derivers.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut s = self.state();
        if s.commits
            .back()
            .is_none_or(|&(_, at)| now >= at + self.sample_ms)
        {
            s.commits.push_back((first_seq, now));
        }
    }

    /// The writer's, after each group and each maintenance tick, so the switch moves even when
    /// ingest has stopped. `frontier` is the Seq both covered by Segments and applied by
    /// visibility, which sets the derive rate; `settled` is at most that and below the oldest
    /// pending Delete job's command, which sets the lag and the backlog.
    pub fn update(&self, now: u64, committed: u64, frontier: u64, settled: u64) {
        let mut s = self.state();
        let was_on = self.on.load(Ordering::Acquire);
        if self.derivers.load(Ordering::Relaxed) == 0 {
            s.commits.clear();
            s.advances.clear();
            self.metrics[3].set(0.0);
            self.switch(&mut s, now, 0, 0, 0.0);
            drop(s);
            if was_on {
                self.wake.notify_waiters();
            }
            return;
        }
        if s.advances.back().is_none_or(|&(_, f)| frontier > f) {
            s.advances.push_back((now, frontier));
        }
        // The newest advance at least a window before the newest one, or the oldest.
        let newest = s.advances.back().map_or(0, |&(at, _)| at);
        while s.advances.len() > 1 && s.advances[1].0 + WINDOW_MS <= newest {
            s.advances.pop_front();
        }
        // Seqs per millisecond from the oldest kept advance to the newest: the rate at which
        // the derived state publishes, over at least a window once there is that much history,
        // and not diluted by a build still in progress.
        let derive_rate = match (s.advances.front(), s.advances.back()) {
            (Some(&(t0, f0)), Some(&(t1, f1))) if t1 > t0 => (f1 - f0) as f64 / (t1 - t0) as f64,
            _ => 0.0,
        };
        let oldest = settled + 1;
        while s.commits.len() > 1 && s.commits[1].0 <= oldest {
            s.commits.pop_front();
        }
        let lag = if settled >= committed {
            0
        } else {
            // Committed before tracking began (open, or a Deriver attached): counts from now.
            if s.commits.front().is_none_or(|&(seq, _)| seq > oldest) {
                s.commits.push_front((oldest, now));
            }
            now.saturating_sub(s.commits[0].1)
        };
        // The same deque for the frontier alone: the entry at or below the Seq after it.
        let coverage_lag = if frontier >= committed {
            0
        } else {
            let i = s.commits.partition_point(|&(seq, _)| seq <= frontier + 1);
            now.saturating_sub(s.commits[i - 1].1)
        };
        self.metrics[3].set(coverage_lag as f64 / 1000.0);
        let backlog = committed.saturating_sub(settled);
        self.switch(&mut s, now, lag, backlog, derive_rate);
        drop(s);
        if was_on {
            self.wake.notify_waiters();
        }
    }

    /// Engages on `lag` (ms); steps down on `backlog` (Seqs), which shrinks as soon as the
    /// admitted rate is below the derive rate, while the lag keeps rising until the Seqs
    /// committed at full speed are derived. Below the resume steps up a window at a time, down
    /// again at once if the lag passes the target meanwhile, and turns off a window after the
    /// ceiling.
    fn switch(&self, s: &mut State, now: u64, lag: u64, backlog: u64, derive_rate: f64) {
        let mut on = self.on.load(Ordering::Acquire);
        let window = now >= s.stage.0 + WINDOW_MS;
        if on {
            self.throttled_millis
                .increment(now.saturating_sub(s.counted_at));
            s.counted_at = s.counted_at.max(now);
            if derive_rate == 0.0 {
                // No Deriver attached (`update` cleared the advances): nothing to limit to.
                on = false;
            } else if s.rising && lag > self.target_ms {
                s.rising = false;
                s.percent = (s.percent - STEP_PERCENT).max(FLOOR_PERCENT);
                s.stage = (now, backlog);
            } else if !s.rising && lag < self.resume_ms {
                s.rising = true;
                s.percent = (s.percent + STEP_PERCENT).min(CEILING_PERCENT);
                s.stage = (now, backlog);
            } else if s.rising && window {
                // Between resume and target the factor holds.
                if lag < self.resume_ms {
                    on = s.percent < CEILING_PERCENT;
                    s.percent = (s.percent + STEP_PERCENT).min(CEILING_PERCENT);
                }
                s.stage = (now, backlog);
            } else if window {
                // Backlog not shrinking: the derive rate dropped, or was overestimated.
                if backlog >= s.stage.1 {
                    s.percent = (s.percent - STEP_PERCENT).max(FLOOR_PERCENT);
                }
                s.stage = (now, backlog);
            }
        } else if lag > self.target_ms && derive_rate > 0.0 {
            // No derive rate measured yet (fewer than two advances): nothing to limit to.
            on = true;
            s.rising = false;
            s.percent = START_PERCENT;
            s.stage = (now, backlog);
            s.tokens = 0.0;
            s.refilled_at = now;
            s.counted_at = now;
        }
        if on {
            s.refill(now);
            s.rate = derive_rate * f64::from(s.percent) / 100.0;
        }
        self.on.store(on, Ordering::Release);
        let [lag_seconds, throttled, factor, _] = &self.metrics;
        lag_seconds.set(lag as f64 / 1000.0);
        throttled.set(f64::from(u8::from(on)));
        factor.set(if on {
            f64::from(s.percent) / 100.0
        } else {
            1.0
        });
    }
}

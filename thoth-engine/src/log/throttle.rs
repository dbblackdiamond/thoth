//! Ingest flow control (ADR-0007). A Shard's indexing lag is now minus the commit time of its
//! oldest committed Seq that the Segments do not cover, visibility has not applied, or that
//! submitted a Delete job not completed yet. Above `search.freshness_target`, or at or above
//! `search.freshness_resume` with a backlog its capacity estimate would take longer than the
//! target to clear, and with at least one full Pack (`log.seal_size_bytes`, the most one Segment
//! build covers) of log unsettled, the Shard's client appends are rate limited to a cap, a
//! fraction of its capacity estimate (the mean derive rate of the Engine's backlogged Shards;
//! before any, a fifth of the rate its backlog was committed at), until the lag falls below
//! `search.freshness_resume`; the cap then rises [`RAMP`]-fold a window, to at most
//! [`CEILING`] times the capacity, until it no longer binds, and only then does the throttle
//! turn off. A lag passing the target meanwhile steps it down again, a step below the current
//! cap but to at most [`START_PERCENT`] of the capacity.
use super::metrics::LogMetrics;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A throttle starts admitting this percentage of its capacity estimate...
const START_PERCENT: u32 = 90;
/// ...and steps down by this much each window, with the lag above the target, the backlog of
/// Seqs of the Engine's backlogged Shards did not shrink...
const STEP_PERCENT: u32 = 10;
/// ...to at most this floor.
const FLOOR_PERCENT: u32 = 20;
/// Once the lag is below the resume the cap rises this many times a window until no Batch waits
/// for it: below the resume the frontier tracks the admitted rate, so a cap tied to the derive
/// rate then never reached capacity, and switching off from it released a ~10x burst (q6s,
/// a4f2bca)...
const RAMP: f64 = 1.25;
/// ...to at most this many times the capacity estimate, which below the resume rises to the
/// derive rate it keeps up with: a ramp still finds capacity, a window at a time, but a cap
/// no longer runs to 7x an estimate from the last backlog, which a step-down then takes
/// 60 windows to undo (2nk, 4 Shards at 40aaab1).
const CEILING: f64 = 2.0;
/// A stage's check window, and how far back the derive rate is measured.
const WINDOW_MS: u64 = 10_000;

/// The derive rates of an Engine's backlogged Shards (lag at or above the resume), by Shard:
/// they build on the Engine's indexing cores and index-build workers together, so a Shard's
/// capacity is their mean, and one whose frontier has yet to advance engages on the others'
/// (2nk: 4 Shards on 3 workers first advanced 22 s apart, two running free until then). And
/// their summed backlog, which a Shard steps down on: one Shard's frontier can go a window
/// without advancing while the Engine's backlog drains (22r).
#[derive(Default)]
pub(crate) struct Backlogged(Mutex<(u64, HashMap<u64, RateAndBacklog>)>);

/// Seqs per millisecond, Seqs.
type RateAndBacklog = (f64, u64);

impl Backlogged {
    fn join(&self) -> u64 {
        let mut b = self.0.lock().unwrap_or_else(|p| p.into_inner());
        b.0 += 1;
        b.0
    }

    /// Records Shard `id`'s derive rate and backlog, or that it is not backlogged (`None`), and
    /// returns the mean rate and the summed backlog of the backlogged Shards: 0 if none.
    fn share(&self, id: u64, shard: Option<(f64, u64)>) -> (f64, u64) {
        let mut b = self.0.lock().unwrap_or_else(|p| p.into_inner());
        match shard {
            Some(shard) => b.1.insert(id, shard),
            None => b.1.remove(&id),
        };
        let rate: f64 = b.1.values().map(|&(rate, _)| rate).sum();
        let backlog = b.1.values().map(|&(_, backlog)| backlog).sum();
        (rate / b.1.len().max(1) as f64, backlog)
    }
}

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
    /// One full Pack (`log.seal_size_bytes`), the most one Segment build covers: below it no
    /// throttle can shorten the build the lag waits on, so it only delays the client (ik0u).
    build_bytes: u64,
    /// Commit times are sampled at most this often (`log.maintenance_interval`).
    sample_ms: u64,
    metrics: [::metrics::Gauge; 5],
    /// The Indexing lag at the last update, in ms.
    lag_ms: AtomicU64,
    throttled_millis: ::metrics::Counter,
    backlogged: Arc<Backlogged>,
    /// This Shard's key in `backlogged`.
    id: u64,
    /// The Indexing lag last measured, in ms.
    lag_ms: AtomicU64,
    /// The lag passed the target and has not fallen below the resume since: a Secondary
    /// Replica then serves no searches (ADR-0007, amendment 2026-12-10).
    past_target: AtomicBool,
}

impl Drop for Throttle {
    fn drop(&mut self) {
        self.backlogged.share(self.id, None);
    }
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
    /// Seqs per millisecond admitted while throttled: the cap.
    rate: f64,
    /// The Engine's backlogged Shards' mean derive rate (Seqs per millisecond), last measured
    /// with the lag at or above the resume. Below it the frontier tracks the admitted rate,
    /// which says no more of capacity than that it keeps up with that.
    capacity: f64,
    /// The cap in percent of `capacity` while stepping down.
    percent: u32,
    /// The lag fell below the resume: the cap rises, not the percent down.
    rising: bool,
    /// A client Batch found no tokens since the stage started: the cap binds.
    waited: bool,
    /// When the current stage started, and the Engine's backlog of Seqs then.
    stage: (u64, u64),
    /// Throttled time is counted up to here.
    counted_at: u64,
    /// How many client Batches found no tokens, and the clock time the last one did.
    #[cfg(any(test, feature = "test-util"))]
    refused: (u64, u64),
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
    pub fn new(
        config: &crate::config::EngineConfig,
        metrics: &LogMetrics,
        backlogged: &Arc<Backlogged>,
    ) -> Self {
        let ms = |d: std::time::Duration| d.as_millis() as u64;
        metrics.throttle[2].set(1.0);
        Self {
            on: AtomicBool::new(false),
            derivers: Arc::default(),
            wake: tokio::sync::Notify::new(),
            state: Mutex::default(),
            target_ms: ms(config.search.freshness_target),
            resume_ms: ms(config.search.freshness_resume),
            build_bytes: config.log.seal_size_bytes,
            sample_ms: ms(config.log.maintenance_interval),
            metrics: metrics.throttle.clone(),
            lag_ms: AtomicU64::new(0),
            throttled_millis: metrics.throttled_millis.clone(),
            backlogged: Arc::clone(backlogged),
            id: backlogged.join(),
            lag_ms: AtomicU64::new(0),
            past_target: AtomicBool::new(false),
        }
    }

    /// The Indexing lag last measured, in ms, and whether it passed the target and has not
    /// fallen below the resume since. Relaxed: hints that order no data.
    pub fn lag(&self) -> (u64, bool) {
        let lag = self.lag_ms.load(Ordering::Relaxed);
        (lag, self.past_target.load(Ordering::Relaxed))
    }

    pub fn attach(&self) -> Attached {
        self.derivers.fetch_add(1, Ordering::Relaxed);
        Attached(Arc::clone(&self.derivers))
    }

    /// The Shard's Indexing lag at the writer's last update: zero with no Deriver attached.
    pub fn lag(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.lag_ms.load(Ordering::Relaxed))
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
            s.waited = true;
            #[cfg(any(test, feature = "test-util"))]
            {
                s.refused = (s.refused.0 + 1, now);
            }
            return false;
        }
        s.tokens -= seqs as f64;
        true
    }

    /// How many client Batches found no tokens, and the clock time the last one did.
    #[cfg(any(test, feature = "test-util"))]
    pub fn refused(&self) -> (u64, u64) {
        self.state().refused
    }

    /// The writer's when it fails: it updates no more, and the Batches fail at the writer.
    pub fn release(&self) {
        let _s = self.state();
        self.backlogged.share(self.id, None);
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
    /// pending Delete job's command, which sets the lag and the backlog; `bytes` is the log the
    /// Seqs past `settled` lie in, which engagement compares with one build's.
    pub fn update(&self, now: u64, committed: u64, frontier: u64, settled: u64, bytes: u64) {
        let mut s = self.state();
        let was_on = self.on.load(Ordering::Acquire);
        if self.derivers.load(Ordering::Relaxed) == 0 {
            s.commits.clear();
            s.advances.clear();
            s.capacity = 0.0;
            self.metrics[3].set(0.0);
            self.switch(&mut s, now, (0, 0, 0), None);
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
        self.switch(&mut s, now, (lag, backlog, bytes), Some(derive_rate));
        drop(s);
        if was_on {
            self.wake.notify_waiters();
        }
    }

    /// Engages on `lag` (ms), or on `backlog` (Seqs) predicted to outlast the target, at a
    /// percentage of the capacity estimate; above the target steps down on `backlog`, which
    /// shrinks as soon as the admitted rate is below the derive rate, while the lag keeps
    /// rising until the Seqs committed at full speed are derived. Below the resume the
    /// cap rises a window at a time, steps down again at once from where it is, to at most the
    /// start percentage, if the lag passes the target meanwhile, and turns off after a window in
    /// which no Batch waited for it. A Shard not throttled whose `bytes` are below one build's is
    /// not backlogged: it neither engages nor takes a capacity estimate.
    /// `derive_rate` is `None` with no Deriver attached.
    fn switch(
        &self,
        s: &mut State,
        now: u64,
        (lag, backlog, bytes): (u64, u64, u64),
        derive_rate: Option<f64>,
    ) {
        let mut on = self.on.load(Ordering::Acquire);
        // Under CPU load one build of a few Seqs outlasted the resume, and the start-up rule held
        // 2-11 small writes 1-88 s each (ik0u). Once throttled, the staged release still decides.
        let backlogged = lag >= self.resume_ms && (on || bytes >= self.build_bytes);
        let shard = derive_rate
            .filter(|_| backlogged)
            .map(|rate| (rate, backlog));
        let (share, engine_backlog) = self.backlogged.share(self.id, shard);
        if backlogged && share > 0.0 {
            s.capacity = share;
        } else if backlogged && s.capacity == 0.0 {
            // Nothing derived a resume after the oldest Seq: the floor of the rate the backlog
            // was committed at, rather than running free until the first advance (b08: 28 s at
            // ~50k docs/s on 4 Shards, a 167 s start-up lag).
            s.capacity = backlog as f64 / lag as f64 * f64::from(FLOOR_PERCENT) / 100.0;
        }
        let window = now >= s.stage.0 + WINDOW_MS;
        if on {
            self.throttled_millis
                .increment(now.saturating_sub(s.counted_at));
            s.counted_at = s.counted_at.max(now);
            // Tokens up to now at the cap so far, whatever it becomes.
            s.refill(now);
            if derive_rate.is_none() {
                // No Deriver attached: nothing to limit to.
                on = false;
            } else if s.rising && lag > self.target_ms {
                // In points of the capacity measured just now, the lag being above the resume;
                // at most the start: a step from up to twice the estimate took ~10 windows to
                // bring the cap under the derive rate, the lag climbing to 130-190 s (pwyw).
                s.rising = false;
                let percent = (s.rate / s.capacity * 100.0).round() as u32;
                s.percent = percent
                    .saturating_sub(STEP_PERCENT)
                    .clamp(FLOOR_PERCENT, START_PERCENT);
                s.stage = (now, engine_backlog);
            } else if !s.rising && lag < self.resume_ms {
                s.rising = true;
                s.rate = (s.rate * RAMP).min(CEILING * s.capacity);
                s.stage = (now, engine_backlog);
                s.waited = false;
            } else if s.rising && window {
                if !s.waited {
                    // Demand stayed below the cap: turning off releases no burst.
                    on = false;
                } else if lag < self.resume_ms {
                    // It kept up with this much: a lower bound, which the ceiling rises with.
                    s.capacity = s.capacity.max(derive_rate.unwrap_or(0.0));
                    s.rate = (s.rate * RAMP).min(CEILING * s.capacity);
                }
                // Between resume and target the cap holds.
                s.stage = (now, engine_backlog);
                s.waited = false;
            } else if !s.rising && window {
                // Backlog not shrinking: the derive rate dropped, or was overestimated. Only
                // above the target: under it the bursty derive output alone leaves windows
                // without progress, and stepping on them cost a quarter of ingest (q6s, 21c1d40).
                if lag > self.target_ms && engine_backlog >= s.stage.1 {
                    s.percent = (s.percent - STEP_PERCENT).max(FLOOR_PERCENT);
                }
                s.stage = (now, engine_backlog);
            }
        } else if backlogged
            && s.capacity > 0.0
            && (lag > self.target_ms || backlog as f64 > s.capacity * self.target_ms as f64)
        {
            // No capacity measured yet: nothing to limit to. Engages on the age, or as soon as
            // the backlog would take the derive rate just measured longer than the target to
            // clear: at start-up the age reaches the target only after ingest has run at full
            // speed for that long, a backlog of ~(ingest / derive) times the target (q6s, 5daff39).
            on = true;
            s.rising = false;
            s.percent = START_PERCENT;
            s.stage = (now, engine_backlog);
            s.tokens = 0.0;
            s.refilled_at = now;
            s.counted_at = now;
        }
        if on && !s.rising {
            s.rate = s.capacity * f64::from(s.percent) / 100.0;
        } else if on {
            // The capacity is measured again whenever the lag is at or above the resume.
            s.rate = s.rate.min(CEILING * s.capacity);
        }
        self.on.store(on, Ordering::Release);
        self.lag_ms.store(lag, Ordering::Relaxed);
        if lag > self.target_ms {
            self.past_target.store(true, Ordering::Relaxed);
        } else if lag < self.resume_ms {
            self.past_target.store(false, Ordering::Relaxed);
        }
        let [lag_seconds, throttled, factor, _, capacity] = &self.metrics;
        lag_seconds.set(lag as f64 / 1000.0);
        self.lag_ms.store(lag, Ordering::Relaxed);
        throttled.set(f64::from(u8::from(on)));
        factor.set(match (on, s.rising) {
            (false, _) => 1.0,
            (true, true) => s.rate / s.capacity,
            (true, false) => f64::from(s.percent) / 100.0,
        });
        capacity.set(s.capacity * 1000.0);
    }
}

/// For an append that may give up before the writer (`Shard::append_batch_within`).
impl Throttle {
    /// [`Self::admit`] for a Batch that may not be appended after all. Dropping the future
    /// while it waits takes nothing. Returns whether the Batch took tokens, which
    /// [`Self::give_back`] then returns if it is not appended.
    pub async fn admit_taking(&self, seqs: u64, clock: &dyn crate::clock::Clock) -> bool {
        while self.on.load(Ordering::Acquire) {
            let notified = self.wake.notified();
            let mut notified = std::pin::pin!(notified);
            // Registered before the check, so a wake between the check and the await counts.
            notified.as_mut().enable();
            if self.take(seqs, clock.now_ms()) {
                // Also when the throttle turned off just now and nothing was taken: giving
                // back then credits a Batch only if it engaged again meanwhile.
                return true;
            }
            notified.await;
        }
        false
    }

    /// Returns the tokens of a Batch that [`Self::admit_taking`] admitted and that was not
    /// appended.
    pub fn give_back(&self, seqs: u64) {
        let mut s = self.state();
        if self.on.load(Ordering::Acquire) {
            s.tokens += seqs as f64;
            drop(s);
            self.wake.notify_waiters();
        }
    }

    /// While throttled: how long until the tokens admit a Batch at the current cap, 0 if they
    /// do now. A lower bound: Batches already waiting are admitted too, a waiter is woken at
    /// the writer's next update, and the cap moves each window. `None` when not throttled.
    pub fn retry_after(&self, now: u64) -> Option<std::time::Duration> {
        let s = self.state();
        if !self.on.load(Ordering::Acquire) {
            return None;
        }
        let tokens = s.tokens + s.rate * now.saturating_sub(s.refilled_at) as f64;
        // No estimate at a cap of 0.
        std::time::Duration::try_from_secs_f64((-tokens).max(0.0) / s.rate / 1000.0).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{Clock, ManualClock};
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    /// A throttle engaged at 90% of a derive rate of 100 Seqs per second, with no tokens, at
    /// the clock's time.
    fn engaged() -> (Throttle, Attached, ManualClock) {
        let mut config = crate::config::EngineConfig::default();
        config.search.freshness_target = Duration::from_secs(30);
        config.search.freshness_resume = Duration::from_secs(10);
        let identity = crate::log::ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 1,
        };
        let throttle = Throttle::new(&config, &LogMetrics::new(&identity), &Arc::default());
        let attached = throttle.attach();
        // 1,000 Seqs derived over 10 s, then 1,000 more committed and left for 31 s.
        throttle.note_commit(1, 0);
        let pack = config.log.seal_size_bytes;
        throttle.update(0, 1000, 0, 0, pack);
        throttle.note_commit(1001, 10_000);
        throttle.update(10_000, 2000, 1000, 1000, pack);
        throttle.update(41_000, 2000, 1000, 1000, pack);
        assert!(throttle.on.load(Ordering::Acquire));
        assert_eq!(throttle.lag(), Duration::from_secs(31), "the Indexing lag");
        assert_eq!(throttle.state().rate, 0.09);
        (throttle, attached, ManualClock::new(41_000))
    }

    fn poll_once<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn the_estimate_is_the_time_the_tokens_take_to_admit_a_batch_at_the_cap() {
        let (throttle, _attached, clock) = engaged();
        assert_eq!(throttle.retry_after(clock.now_ms()), Some(Duration::ZERO));
        // 90 tokens after a second: a Batch of 540 Seqs is admitted and leaves 450 owed,
        // which the cap of 90 Seqs per second pays back in 5 s.
        clock.advance(Duration::from_secs(1));
        assert_eq!(
            poll_once(std::pin::pin!(throttle.admit_taking(540, &clock))),
            Poll::Ready(true)
        );
        assert_eq!(
            throttle.retry_after(clock.now_ms()),
            Some(Duration::from_secs(5))
        );
        clock.advance(Duration::from_secs(2));
        assert_eq!(
            throttle.retry_after(clock.now_ms()),
            Some(Duration::from_secs(3))
        );
        clock.advance(Duration::from_secs(4));
        assert_eq!(throttle.retry_after(clock.now_ms()), Some(Duration::ZERO));
        // Not throttled: no estimate, and nothing is taken.
        throttle.release();
        assert_eq!(throttle.retry_after(clock.now_ms()), None);
        assert_eq!(
            poll_once(std::pin::pin!(throttle.admit_taking(540, &clock))),
            Poll::Ready(false)
        );
    }

    /// What a Secondary Replica's searches read (ADR-0007, amendment 2026-12-10): past the
    /// target from above it until below the resume, with no throttle engaged.
    #[test]
    fn a_lag_past_the_freshness_target_stays_past_it_until_below_the_resume() {
        let mut config = crate::config::EngineConfig::default();
        config.search.freshness_target = Duration::from_secs(30);
        config.search.freshness_resume = Duration::from_secs(10);
        let identity = crate::log::ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 1,
        };
        let throttle = Throttle::new(&config, &LogMetrics::new(&identity), &Arc::default());
        let _attached = throttle.attach();
        for (seq, at) in [(1, 0), (6, 15_000), (9, 25_000)] {
            throttle.note_commit(seq, at);
        }
        // Ten Seqs committed, the oldest unsettled one committed at `at`.
        let lag = |now, settled| {
            throttle.update(now, 10, settled, settled, 0);
            throttle.lag()
        };
        assert_eq!(lag(20_000, 0), (20_000, false));
        assert_eq!(lag(31_000, 0), (31_000, true));
        assert_eq!(lag(31_000, 5), (16_000, true));
        assert_eq!(lag(31_000, 8), (6_000, false));
        assert_eq!(lag(45_000, 8), (20_000, false));
        assert_eq!(lag(45_000, 10), (0, false));
        assert!(!throttle.on.load(Ordering::Acquire));
    }

    #[test]
    fn a_batch_that_gives_up_leaves_the_tokens_as_they_were() {
        let (throttle, _attached, clock) = engaged();
        // Waiting, then dropped: it took nothing.
        {
            let mut waiting = std::pin::pin!(throttle.admit_taking(10, &clock));
            assert_eq!(poll_once(waiting.as_mut()), Poll::Pending);
        }
        assert_eq!(throttle.state().tokens, 0.0);
        // Admitted, then not appended: it gives back what it took.
        clock.advance(Duration::from_secs(1));
        assert_eq!(
            poll_once(std::pin::pin!(throttle.admit_taking(540, &clock))),
            Poll::Ready(true)
        );
        assert_eq!(throttle.state().tokens, -450.0);
        throttle.give_back(540);
        assert_eq!(throttle.state().tokens, 90.0);
        assert_eq!(throttle.retry_after(clock.now_ms()), Some(Duration::ZERO));
    }
}

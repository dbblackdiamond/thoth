//! Ingest flow control (ADR-0007): a Shard whose indexing lag passes `search.freshness_target`
//! has its appends rate limited to a cap, a fraction of its capacity estimate (the mean derive
//! rate of the Engine's backlogged Shards), stepping down while the lag does not fall, until the
//! lag falls below `search.freshness_resume`; the cap then rises a quarter a window, to at most
//! twice the capacity, and the throttle turns off after a window in which no Batch waited for it.
//! A Shard whose unsettled log is less than one full Pack, the most one build covers, never
//! engages: the Batches that make each test's backlog fill a Pack ([`heavy`]).
mod common;
use common::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::clock::{Clock, ManualClock};
use thoth_engine::derived::{Deriver, Step};
use thoth_engine::fs::RealFs;
use thoth_engine::log::{metric_names, AppendError, Engine, Shard, ShardIdentity};
use thoth_engine::search::{Filter, FilterValue};
use thoth_engine::telemetry::Telemetry;
use thoth_engine::visibility::{submit_delete_job, VisibilityStep, VisibilityWorker};

const SECOND: Duration = Duration::from_secs(1);

struct Rig {
    shard: Arc<Shard>,
    deriver: Deriver,
    visibility: VisibilityWorker,
    label: String,
}

struct Multi {
    _dir: tempfile::TempDir,
    clock: Arc<ManualClock>,
    telemetry: Telemetry,
    // Dropped after the rigs: their Shards belong to it.
    rigs: Vec<Rig>,
    _engine: Engine,
}

/// An Engine of `shards` Shards on a manual clock, each with a Deriver and a visibility worker
/// the test steps by hand.
fn multi(shards: u32) -> Multi {
    let mut config = small_config();
    assert_eq!(config.log.seal_age, 5 * SECOND);
    // The timelines below are written for a 30 s target and a 10 s resume.
    config.search.freshness_target = 30 * SECOND;
    config.search.freshness_resume = 10 * SECOND;
    // A visibility step applies a part of a Batch: the frontier can move inside one.
    config.visibility.step_records = 20;
    // The least Pack the config allows, so a test's backlog can fill one (ik0u).
    config.log.seal_size_bytes = config.pack.block_target_max_bytes;
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let telemetry = Telemetry::new();
    let (engine, rigs) = telemetry.in_scope(|| {
        let engine = Engine::open(&dir.path().join("directories"), config.clone()).unwrap();
        let rigs = (1..=shards)
            .map(|shard_id| {
                let identity = ShardIdentity {
                    shard_id,
                    ..IDENTITY
                };
                let root = dir.path().join(format!("shard-{shard_id}"));
                let shard = engine
                    .open_shard(Arc::new(RealFs), &root, identity, clock.clone())
                    .unwrap();
                let pool = shard.index_build_pool();
                let deriver = Deriver::new(&shard, pool, vec![], config.clone()).unwrap();
                let visibility = VisibilityWorker::new(&shard, None, config.clone()).unwrap();
                Rig {
                    shard: Arc::new(shard),
                    deriver,
                    visibility,
                    label: identity.label(),
                }
            })
            .collect();
        (engine, rigs)
    });
    Multi {
        _dir: dir,
        clock,
        telemetry,
        rigs,
        _engine: engine,
    }
}

fn puts(prefix: &str, n: usize) -> Vec<thoth_format::RecordBody> {
    (0..n)
        .map(|i| put(&format!("{prefix}-{i}"), b"x"))
        .collect()
}

/// [`puts`] whose Batch alone fills a Pack of [`multi`]'s: the least backlog that engages.
fn heavy(prefix: &str, n: usize) -> Vec<thoth_format::RecordBody> {
    let bytes = vec![b'x'; small_config().pack.block_target_max_bytes as usize / n];
    (0..n)
        .map(|i| put(&format!("{prefix}-{i}"), &bytes))
        .collect()
}

impl Multi {
    fn gauge(&self, name: &str, rig: usize) -> f64 {
        let label = self.rigs[rig].label.as_str();
        let snap = self.telemetry.snapshot();
        snap.gauge(name, &[("shard", label)]).unwrap_or(0.0)
    }

    fn throttled(&self, rig: usize) -> bool {
        self.gauge(metric_names::INGEST_THROTTLED, rig) == 1.0
    }

    fn factor(&self, rig: usize) -> f64 {
        self.gauge(metric_names::INGEST_THROTTLE_FACTOR, rig)
    }

    fn lag(&self, rig: usize) -> f64 {
        self.gauge(metric_names::INGEST_LAG_SECONDS, rig)
    }

    /// The capacity estimate, Seqs per second.
    fn capacity(&self, rig: usize) -> f64 {
        self.gauge(metric_names::INGEST_CAPACITY, rig)
    }

    /// The cap, Seqs per second: what the factor is of.
    fn cap(&self, rig: usize) -> f64 {
        self.factor(rig) * self.capacity(rig)
    }

    /// Whether `rig` is throttled at `cap` Seqs per second.
    fn capped(&self, rig: usize, cap: f64) -> bool {
        self.throttled(rig) && (self.cap(rig) - cap).abs() <= 1e-9 * cap
    }

    /// Whether `rig` is throttled at `factor`.
    fn at(&self, rig: usize, factor: f64) -> bool {
        self.throttled(rig) && (self.factor(rig) - factor).abs() < 1e-9
    }

    /// With the lag under the resume, steps the clock a window at a time: the cap rises a
    /// quarter after each window in which a Batch waited for it, and the throttle turns off
    /// after the first in which none did. Returns the windows taken.
    fn ramp_off(&self, rig: usize) -> u32 {
        let mut windows = 0;
        loop {
            // A tick (every 2 ms) has seen the clock: no step is pending.
            std::thread::sleep(Duration::from_millis(20));
            if !self.throttled(rig) {
                break;
            }
            let before = self.cap(rig);
            self.clock.advance(10 * SECOND);
            windows += 1;
            eventually("off, or the cap a quarter up", || {
                !self.throttled(rig) || self.capped(rig, before * 1.25)
            });
        }
        assert_eq!(self.factor(rig), 1.0);
        windows
    }

    /// Waits until `rig`'s throttled writer has spent its tokens: a Batch of it found none at
    /// the current time, after this call began. A real-time quiet (no commit for 30 ms) let a
    /// writer slowed by load carry its Seqs into the next clock step (23c5).
    fn quiet(&self, rig: usize) {
        let shard = &self.rigs[rig].shard;
        let (before, _) = shard.throttle_refused();
        eventually("the writer waits for tokens", || {
            let (refusals, at) = shard.throttle_refused();
            refusals > before && at == self.clock.now_ms()
        });
    }

    /// Advances the clock by `by` and waits for each of `rigs` to seal what it committed.
    fn seal(&self, by: Duration, rigs: &[usize]) {
        let committed: Vec<u64> = rigs
            .iter()
            .map(|&r| self.rigs[r].shard.committed_seq())
            .collect();
        self.clock.advance(by);
        for (&r, c) in rigs.iter().zip(committed) {
            eventually("the active log seals", || {
                let packs = self.rigs[r].shard.packs();
                packs.last().is_some_and(|p| p.last_seq >= c)
            });
        }
    }

    /// Builds Segments over every sealed Pack and applies visibility through them, then waits
    /// for the writer to see a lag of 0 (everything committed then was sealed).
    fn catch_up(&mut self, rig: usize) {
        let r = &mut self.rigs[rig];
        while !matches!(r.deriver.step().unwrap(), Step::Idle) {}
        while r.visibility.step(&r.shard).unwrap() != VisibilityStep::Idle {}
        eventually("the writer sees the lag gone", || self.lag(rig) == 0.0);
    }

    /// Two rounds the Shards keep up with, 5 s apart, from the open: the derive rate is the
    /// Seqs both took over the 10 s. Returns them.
    fn warm_up(&mut self, rigs: &[usize]) -> u64 {
        let mut seqs = 0;
        for (round, n) in [(0, 100), (1, 1000)] {
            for &r in rigs {
                let ack = append(&self.rigs[r].shard, &format!("w{round}"), puts("w", n)).unwrap();
                seqs = ack.last_seq;
            }
            self.seal(self.clock_step(), rigs);
            for &r in rigs {
                self.catch_up(r);
            }
        }
        seqs
    }

    fn clock_step(&self) -> Duration {
        small_config().log.seal_age
    }

    fn visibility_seq(&self, rig: usize) -> u64 {
        let pin = self.rigs[rig].shard.pin();
        pin.manifest().derived_checkpoints.visibility_seq
    }
}

#[test]
fn a_lagging_shard_is_rate_limited_to_its_derive_rate_while_another_runs_free() {
    let mut m = multi(2);
    let (a, b) = (0, 1);
    // Derived at 1104 Seqs per 10 s.
    let derived = m.warm_up(&[a, b]);
    assert_eq!(derived, 1104);
    let rate_per_s = 0.9 * derived as f64 / 10.0;

    // A commits at t and is left unbuilt for 31 s; B keeps up.
    append(&m.rigs[a].shard, "lag", heavy("lag", 10)).unwrap();
    append(&m.rigs[b].shard, "lag", puts("lag", 10)).unwrap();
    m.seal(m.clock_step(), &[a, b]);
    m.catch_up(b);
    m.clock.advance(26 * SECOND);
    eventually("A is throttled", || m.throttled(a));
    assert_eq!(m.lag(a), 31.0);
    assert_eq!(m.factor(a), 0.9);
    assert!(!m.throttled(b), "B keeps up");

    // A's appends wait while the clock stands still, holding none of the Engine's budgets.
    let shard = Arc::clone(&m.rigs[a].shard);
    let base = shard.committed_seq();
    let writer = std::thread::spawn(move || {
        for i in 0..200 {
            append(&shard, &format!("t{i}"), puts(&format!("t{i}"), 10)).unwrap();
        }
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(m.rigs[a].shard.committed_seq(), base, "no tokens yet");
    for i in 0..20 {
        append(&m.rigs[b].shard, &format!("free{i}"), puts("free", 100)).unwrap();
    }
    assert!(!m.throttled(b), "B is never throttled");

    // Each second of the clock admits 90% of the derive rate, give or take one Batch (12 Seqs).
    for t in 1..=8u32 {
        m.clock.advance(SECOND);
        let allowed = rate_per_s * f64::from(t);
        eventually("A admits its share", || {
            (m.rigs[a].shard.committed_seq() - base) as f64 >= allowed
        });
        std::thread::sleep(Duration::from_millis(20));
        let admitted = (m.rigs[a].shard.committed_seq() - base) as f64;
        assert!(
            admitted <= allowed + 12.0,
            "{admitted} Seqs admitted in {t} s, at most {allowed} + one Batch"
        );
    }
    assert!(m.throttled(a));

    // A keeps up while its writer runs out, then the factor steps up to 1.5 and the throttle
    // turns off.
    for _ in 0..30 {
        if writer.is_finished() {
            break;
        }
        m.seal(m.clock_step(), &[a]);
        m.catch_up(a);
    }
    writer.join().unwrap();
    m.seal(m.clock_step(), &[a]);
    m.catch_up(a);
    m.ramp_off(a);
}

#[test]
fn a_stalled_derive_steps_the_factor_down_and_the_throttle_releases_with_ingest_stopped() {
    let mut m = multi(1);
    m.warm_up(&[0]);
    append(&m.rigs[0].shard, "lag", heavy("lag", 10)).unwrap();
    m.seal(31 * SECOND, &[0]);
    eventually("throttled", || m.throttled(0));
    assert_eq!(m.factor(0), 0.9);

    // Nothing derives: each 10 s window without the backlog shrinking steps down, to the floor.
    for (lag, factor) in [
        (41.0, 0.8),
        (51.0, 0.7),
        (61.0, 0.6),
        (71.0, 0.5),
        (81.0, 0.4),
        (91.0, 0.3),
        (101.0, 0.2),
        (111.0, 0.2),
    ] {
        m.clock.advance(10 * SECOND);
        eventually("the factor steps down", || {
            m.lag(0) == lag && (m.factor(0) - factor).abs() < 1e-9
        });
        // No Delete job: the coverage lag is the lag.
        assert_eq!(m.gauge(metric_names::INGEST_COVERAGE_LAG_SECONDS, 0), lag);
    }

    // The derived state catches up with no append in flight: the lag falls and the cap rises
    // a quarter from the floor, then, no Batch having waited for it over a window, the throttle
    // releases, on the writer's tick alone.
    m.catch_up(0);
    eventually("the cap a quarter up from the floor", || m.at(0, 0.25));
    assert_eq!(m.ramp_off(0), 1, "a window in which nothing waited");
    let snap = m.telemetry.snapshot();
    let label = m.rigs[0].label.as_str();
    let millis = snap.counter(metric_names::INGEST_THROTTLED_MILLIS, &[("shard", label)]);
    assert_eq!(
        millis,
        Some(90_000),
        "throttled for the 80 s its lag went from 31 s to 111 s, then the 10 s window unbound"
    );
    append(&m.rigs[0].shard, "after", puts("after", 10)).unwrap();

    // The next time it lags, it starts again at 90%.
    m.seal(m.clock_step(), &[0]);
    m.catch_up(0);
    append(&m.rigs[0].shard, "again", heavy("again", 10)).unwrap();
    m.seal(31 * SECOND, &[0]);
    eventually("throttled again", || m.throttled(0));
    assert_eq!(m.factor(0), 0.9);
}

#[test]
fn a_shard_without_a_deriver_is_never_throttled() {
    let h = harness();
    let telemetry = Telemetry::new();
    let shard = telemetry.in_scope(|| h.open_real());
    append(&shard, "a", puts("a", 10)).unwrap();
    h.clock.advance(Duration::from_secs(3600));
    append(&shard, "b", puts("b", 10)).unwrap();
    let label = IDENTITY.label();
    let snap = telemetry.snapshot();
    assert_eq!(
        snap.gauge(metric_names::INGEST_THROTTLED, &[("shard", &label)]),
        Some(0.0)
    );
    assert_eq!(
        snap.gauge(metric_names::INGEST_LAG_SECONDS, &[("shard", &label)]),
        Some(0.0)
    );
}

#[test]
fn a_backlog_under_one_full_pack_is_not_throttled_however_long_its_build_takes() {
    let m = multi(1);
    let shard = Arc::clone(&m.rigs[0].shard);
    // A fresh Shard's first build is held while small writes, each sealed into a Pack of its
    // own, wait on it: under CPU load one build of a few Seqs outlasted the resume, and the
    // start-up rule held such writes for 1-88 s (ik0u). No throttle shortens that build.
    for i in 0..3 {
        append(&shard, &format!("w{i}"), puts(&format!("w{i}"), 1)).unwrap();
        m.seal(m.clock_step(), &[0]);
    }
    eventually("the lag past the resume", || m.lag(0) == 15.0);
    assert!(!m.throttled(0));
    assert_eq!(m.capacity(0), 0.0, "no start-up estimate from it either");
    append_within(&shard, "resume", puts("resume", 1), Duration::ZERO).unwrap();

    // Nor past the target.
    m.clock.advance(20 * SECOND);
    eventually("the lag past the target", || m.lag(0) == 35.0);
    assert!(!m.throttled(0));
    append_within(&shard, "target", puts("target", 1), Duration::ZERO).unwrap();

    // A Pack's worth more engages it as before, nothing derived yet: at 90% of a fifth of the
    // rate the backlog was committed at.
    append(&shard, "full", heavy("full", 10)).unwrap();
    eventually("throttled", || m.at(0, 0.9));
    let estimate = shard.committed_seq() as f64 / 35.0 / 5.0;
    assert!((m.capacity(0) - estimate).abs() < 1e-9, "{}", m.capacity(0));
}

#[test]
fn a_backlog_that_shrinks_holds_the_factor_while_the_lag_still_rises() {
    let mut m = multi(1);
    m.warm_up(&[0]);
    append(&m.rigs[0].shard, "lag", heavy("lag", 100)).unwrap();
    m.seal(31 * SECOND, &[0]);
    eventually("throttled", || m.throttled(0));
    assert_eq!(m.factor(0), 0.9);

    // Segments cover it all, visibility applies one step of it: the backlog shrinks, while
    // the oldest Seq not applied is still in the Batch committed 31 s ago.
    let before = m.visibility_seq(0);
    let r = &mut m.rigs[0];
    while !matches!(r.deriver.step().unwrap(), Step::Idle) {}
    assert!(matches!(
        r.visibility.step(&r.shard).unwrap(),
        VisibilityStep::Applied { .. }
    ));
    assert!(m.visibility_seq(0) > before);
    m.clock.advance(10 * SECOND);
    eventually("the window ends", || m.lag(0) == 41.0);
    assert_eq!(m.factor(0), 0.9, "the backlog shrank: no step down");

    // Then a window without progress steps down.
    m.clock.advance(10 * SECOND);
    eventually("a step down", || m.lag(0) == 51.0 && m.factor(0) == 0.8);
}

#[test]
fn a_shard_whose_frontier_stands_still_holds_while_the_engines_backlog_shrinks() {
    let mut m = multi(2);
    let (a, b) = (0, 1);
    m.warm_up(&[a, b]);
    append(&m.rigs[a].shard, "lag", heavy("lag", 10)).unwrap();
    append(&m.rigs[b].shard, "lag", heavy("lag", 100)).unwrap();
    m.seal(31 * SECOND, &[a, b]);
    for r in [a, b] {
        eventually("throttled", || m.at(r, 0.9));
    }
    // A window in which nothing derives steps both down.
    m.clock.advance(10 * SECOND);
    for r in [a, b] {
        eventually("a step down", || m.lag(r) == 41.0 && m.at(r, 0.8));
    }

    // B's Segments cover it all and visibility applies one step of it: the Engine's backlog
    // shrinks, A's does not. A holds as B does: the Shards build on the Engine's workers
    // together, and one's frontier can go a window without advancing while the Engine's
    // drains (22r: 4 Shards on 3 workers all stepped to the floor).
    let r = &mut m.rigs[b];
    while !matches!(r.deriver.step().unwrap(), Step::Idle) {}
    assert!(matches!(
        r.visibility.step(&r.shard).unwrap(),
        VisibilityStep::Applied { .. }
    ));
    // B's writer has seen it.
    std::thread::sleep(Duration::from_millis(20));
    m.clock.advance(10 * SECOND);
    eventually("the window ends", || m.lag(a) == 51.0 && m.lag(b) == 51.0);
    std::thread::sleep(Duration::from_millis(20));
    assert!(m.at(a, 0.8), "{}: the Engine's backlog shrank", m.factor(a));
    assert!(m.at(b, 0.8));

    // Then a window without progress anywhere steps both down.
    m.clock.advance(10 * SECOND);
    for r in [a, b] {
        eventually("a step down", || m.lag(r) == 61.0 && m.at(r, 0.7));
    }
}

#[test]
fn a_pending_delete_job_counts_in_the_lag_and_its_records_are_never_throttled() {
    let mut m = multi(1);
    m.warm_up(&[0]);
    let config = small_config();
    let nothing = Filter::Eq {
        field_id: 0,
        value: FilterValue::Text("nothing".into()),
    };
    let job = block_on(submit_delete_job(&m.rigs[0].shard, &config, 1, &nothing)).unwrap();
    // A Pack's worth after it, sealed with it: the job's backlog fills a Pack (ik0u).
    let after = append(&m.rigs[0].shard, "after", heavy("after", 10)).unwrap();

    // Segments cover the command and visibility applies it and the Batch after, stopping there:
    // the job is pending, the rest caught up.
    m.seal(m.clock_step(), &[0]);
    assert_eq!(
        m.rigs[0].shard.packs().last().unwrap().first_seq,
        job.first_seq
    );
    let r = &mut m.rigs[0];
    while !matches!(r.deriver.step().unwrap(), Step::Idle) {}
    while m.visibility_seq(0) < after.last_seq {
        let r = &mut m.rigs[0];
        r.visibility.step(&r.shard).unwrap();
    }
    let pending = m.rigs[0]
        .shard
        .pin()
        .manifest()
        .visibility
        .pending_jobs
        .len();
    assert_eq!(pending, 1);
    m.clock.advance(26 * SECOND);
    eventually("the job's age is the lag", || m.lag(0) == 31.0);
    eventually("throttled", || m.throttled(0));
    let coverage_lag = m.gauge(metric_names::INGEST_COVERAGE_LAG_SECONDS, 0);
    assert_eq!(coverage_lag, 0.0, "the Segments and visibility caught up");
    assert_eq!(m.gauge(metric_names::DELETE_JOBS_PENDING, 0), 1.0);

    // The worker appends the job's records while the Shard is throttled, and completing it
    // releases the throttle.
    let r = &mut m.rigs[0];
    while r.visibility.step(&r.shard).unwrap() != VisibilityStep::Idle {}
    assert!(m.rigs[0]
        .shard
        .pin()
        .manifest()
        .visibility
        .pending_jobs
        .is_empty());
    eventually("the cap a quarter up", || m.at(0, 1.125));
    assert_eq!(m.lag(0), 0.0);
    assert_eq!(m.gauge(metric_names::DELETE_JOBS_PENDING, 0), 0.0);
    // The job's records are derived too; no client Batch waited (the worker's take no
    // tokens): off after the window.
    m.seal(m.clock_step(), &[0]);
    m.catch_up(0);
    assert_eq!(m.ramp_off(0), 1);
}

#[test]
fn while_the_cap_binds_it_rises_a_quarter_a_window_to_twice_what_it_keeps_up_with_and_steps_down_from_there(
) {
    let mut m = multi(1);
    m.warm_up(&[0]);
    assert_eq!(
        m.capacity(0),
        0.0,
        "not measured: the lag stayed under the resume"
    );
    append(&m.rigs[0].shard, "lag", heavy("lag", 10)).unwrap();
    m.seal(31 * SECOND, &[0]);
    eventually("throttled", || m.at(0, 0.9));
    // The warm-up's 1104 Seqs per 10 s, measured once the lag passed the resume.
    let capacity = m.capacity(0);
    assert!((capacity - 110.4).abs() < 1e-6, "{capacity}");

    // A client that always wants more than the cap.
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (shard, stop) = (Arc::clone(&m.rigs[0].shard), Arc::clone(&stop));
        std::thread::spawn(move || {
            for i in 0.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                append(&shard, &format!("t{i}"), puts(&format!("t{i}"), 300)).unwrap();
            }
        })
    };

    // Caught up: the cap rises a quarter at once, from where it was, then a quarter after each
    // window the writer waited in, past the old 150% ceiling. The derive rate below the resume
    // follows the admitted rate, and the capacity estimate rises with it: the cap keeps rising
    // while the derived state keeps up, but never past twice the estimate (it ran to 7x, 2nk).
    m.catch_up(0);
    let mut cap = 0.9 * 1.25 * capacity;
    eventually("the cap a quarter up", || m.capped(0, cap));
    for _ in 0..6 {
        // Each half window the writer's Seqs are sealed (the lag at 5 s) and derived.
        m.quiet(0);
        m.seal(m.clock_step(), &[0]);
        m.catch_up(0);
        std::thread::sleep(Duration::from_millis(20));
        assert!(m.capped(0, cap), "no rise inside a window");
        assert!(m.factor(0) <= 2.0, "{}: at most twice", m.factor(0));
        m.quiet(0);
        m.seal(m.clock_step(), &[0]);
        cap *= 1.25;
        eventually("the cap a quarter up a window", || m.capped(0, cap));
        assert_eq!(m.lag(0), 5.0);
        assert!(m.factor(0) <= 2.0, "{}: at most twice", m.factor(0));
        m.catch_up(0);
    }
    assert!(cap > 4.0 * capacity, "{cap}: still finds capacity");

    // The lag passes the target while the cap rises: the capacity is measured again, and the
    // cap steps down one step at once from where it is, in points of that capacity, but to at
    // most a fresh 90%, then one per window whose backlog did not shrink. Stepping from ~190%
    // left the cap above the derive rate for ~10 windows (pwyw).
    let expected = |cap: f64, measured: f64| {
        ((cap / measured * 100.0).round() - 10.0).clamp(20.0, 90.0) / 100.0
    };
    m.quiet(0);
    m.seal(31 * SECOND, &[0]);
    eventually("a step down", || {
        m.lag(0) == 31.0 && (m.factor(0) - expected(cap, m.capacity(0))).abs() < 1e-9
    });
    assert!(m.throttled(0));
    assert!(cap / m.capacity(0) > 1.0, "{cap}: above the start");
    assert_eq!(
        m.factor(0),
        0.9,
        "a fresh 90%, not a step from the current cap"
    );
    for lag in [41.0, 51.0] {
        let stepped = m.factor(0) - 0.1;
        m.quiet(0);
        m.seal(10 * SECOND, &[0]);
        eventually("a step down a window", || {
            m.lag(0) == lag && m.at(0, stepped)
        });
    }

    // Caught up, the cap a quarter up from 70%; the lag passes the target again with the cap
    // below the start: one step down from where it is.
    m.catch_up(0);
    eventually("the cap a quarter up", || m.at(0, 0.7 * 1.25));
    let cap = m.cap(0);
    m.quiet(0);
    m.seal(31 * SECOND, &[0]);
    eventually("a step down from the current cap", || {
        m.lag(0) == 31.0 && (m.factor(0) - expected(cap, m.capacity(0))).abs() < 1e-9
    });
    assert!(cap / m.capacity(0) < 0.9, "{cap}: below the start");
    let stepped = m.factor(0);

    // Caught up again: a quarter up at once from the current cap; the writer stops, but waited
    // in this window: a quarter up again; then a window in which nothing waited: off.
    m.catch_up(0);
    let factor = stepped * 1.25;
    eventually("the cap a quarter up again", || m.at(0, factor));
    m.quiet(0);
    stop.store(true, Ordering::Relaxed);
    m.seal(m.clock_step(), &[0]);
    // One step's tokens admit the Batch the writer waits with; a timeout, not a hang, if not.
    eventually("the writer stops", || writer.is_finished());
    writer.join().unwrap();
    m.catch_up(0);
    let cap = m.cap(0);
    m.clock.advance(5 * SECOND);
    eventually("on while the cap binds", || m.capped(0, cap * 1.25));
    // The writer's last Batch, 5 s old, seals now.
    m.seal(Duration::ZERO, &[0]);
    m.catch_up(0);
    assert_eq!(m.ramp_off(0), 1);
}

#[test]
fn a_rising_cap_stays_within_twice_a_capacity_estimate_that_drops() {
    let mut m = multi(1);
    m.warm_up(&[0]);
    // The lag reaches the target with a Batch committed 4 s before, not sealed yet.
    append(&m.rigs[0].shard, "lag", heavy("lag", 10)).unwrap();
    m.seal(27 * SECOND, &[0]);
    append(&m.rigs[0].shard, "more", puts("more", 10)).unwrap();
    m.clock.advance(4 * SECOND);
    eventually("throttled", || m.at(0, 0.9));
    let capacity = m.capacity(0);
    assert!((capacity - 110.4).abs() < 1e-6, "{capacity}");

    // The sealed Pack is derived: the lag is the unsealed Batch's 4 s, under the resume, and
    // the cap rises a quarter. The derive rate is now that Pack's 10 Seqs over 31 s.
    let r = &mut m.rigs[0];
    while !matches!(r.deriver.step().unwrap(), Step::Idle) {}
    while r.visibility.step(&r.shard).unwrap() != VisibilityStep::Idle {}
    eventually("the cap a quarter up", || m.at(0, 1.125));

    // 6 s on, inside the window, the lag is at the resume: the capacity is measured again, far
    // lower, and the cap comes down to twice it (it read 2.95, 22r).
    m.clock.advance(6 * SECOND);
    eventually("the capacity measured again", || {
        m.lag(0) == 10.0 && m.capacity(0) < capacity / 10.0
    });
    assert!(m.throttled(0));
    assert!((m.factor(0) - 2.0).abs() < 1e-9, "{}", m.factor(0));
}

#[test]
fn at_start_up_a_backlog_the_first_derive_rate_cannot_clear_within_the_target_engages_at_once_and_steps_down_only_above_it(
) {
    let mut m = multi(1);
    // A fresh Shard commits far more than it derives: nothing is derived for 10 s, then the
    // first advance of its frontier, visibility applying part of the Batch.
    append(&m.rigs[0].shard, "burst", heavy("burst", 1000)).unwrap();
    m.seal(10 * SECOND, &[0]);
    // Nothing derived a resume after the first Seq: throttled already, on a fifth of the rate
    // the backlog was committed at. Without a measurement it ran free until the first advance
    // (b08: 28 s on 4 Shards).
    eventually("throttled before any advance", || m.at(0, 0.9));
    let committed = m.rigs[0].shard.committed_seq() as f64;
    let guess = m.capacity(0);
    assert!((guess - committed / 10.0 / 5.0).abs() < 1e-6, "{guess}");
    let r = &mut m.rigs[0];
    while !matches!(r.deriver.step().unwrap(), Step::Idle) {}
    while m.visibility_seq(0) < 100 {
        let r = &mut m.rigs[0];
        assert!(matches!(
            r.visibility.step(&r.shard).unwrap(),
            VisibilityStep::Applied { .. }
        ));
    }

    // Still throttled at the first advance, the lag still well under the 30 s target, now on
    // the derive rate just measured: the backlog would take it longer than the target to clear.
    // On the age alone it would run free until 30 s, piling up ingest / derive times that.
    eventually("throttled at the first advance", || m.at(0, 0.9));
    assert_eq!(m.lag(0), 10.0);
    // The Seqs applied over the 10 s since the open.
    let capacity = m.visibility_seq(0) as f64 / 10.0;
    eventually("the capacity measured", || {
        (m.capacity(0) - capacity).abs() < 1e-9
    });
    let shard = Arc::clone(&m.rigs[0].shard);
    let backlog = (shard.committed_seq() - m.visibility_seq(0)) as f64;
    assert!(backlog > capacity * 30.0, "{backlog} vs {capacity}/s");

    // From there a writer that wants far more gets 90% of it, give or take one Batch.
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (shard, stop) = (Arc::clone(&shard), Arc::clone(&stop));
        std::thread::spawn(move || {
            for i in 0.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                append(&shard, &format!("t{i}"), puts(&format!("t{i}"), 10)).unwrap();
            }
        })
    };
    std::thread::sleep(Duration::from_millis(50));
    let base = shard.committed_seq();
    let rate_per_s = 0.9 * capacity;
    for t in 1..=5u32 {
        m.clock.advance(SECOND);
        let allowed = rate_per_s * f64::from(t);
        eventually("the writer admits its share", || {
            (shard.committed_seq() - base) as f64 >= allowed
        });
        std::thread::sleep(Duration::from_millis(20));
        let admitted = (shard.committed_seq() - base) as f64;
        assert!(
            admitted <= allowed + 12.0,
            "{admitted} Seqs admitted in {t} s, at most {allowed} + one Batch"
        );
    }
    assert_eq!(m.lag(0), 15.0);

    // Nothing derives while the writer adds to the backlog: the windows that end with the lag
    // at or under the target hold the factor; the next, above it, steps down.
    m.clock.advance(5 * SECOND);
    eventually("the first window ends", || m.lag(0) == 20.0);
    std::thread::sleep(Duration::from_millis(20));
    assert!(m.at(0, 0.9), "under the target: no step down");
    let before = shard.committed_seq();
    m.clock.advance(10 * SECOND);
    eventually("the second window ends", || m.lag(0) == 30.0);
    std::thread::sleep(Duration::from_millis(20));
    assert!(shard.committed_seq() > before, "the backlog grew");
    assert!(m.at(0, 0.9), "at the target: no step down");
    // Stopped: the writer's last Batch takes the next window's tokens, the backlog no smaller.
    stop.store(true, Ordering::Relaxed);
    m.clock.advance(10 * SECOND);
    eventually("a step down above the target", || {
        m.lag(0) == 40.0 && m.at(0, 0.8)
    });
    writer.join().unwrap();

    // The derived state catches up: the cap ramps off as usual.
    m.seal(m.clock_step(), &[0]);
    m.catch_up(0);
    assert_eq!(m.ramp_off(0), 1);
}

#[test]
fn at_start_up_shards_sharing_the_engine_engage_at_its_first_advance_on_the_mean_derive_rate() {
    let mut m = multi(4);
    // Four fresh Shards commit far more than they derive. As in the one-Shard start-up, nothing
    // is derived for 10 s, then one Shard's frontier advances; the others' builds are still
    // queued for the Engine's indexing cores and workers, so their frontiers have not moved.
    for r in &m.rigs[..4] {
        append(&r.shard, "burst", heavy("burst", 1000)).unwrap();
    }
    m.seal(10 * SECOND, &[0, 1, 2, 3]);
    let r = &mut m.rigs[0];
    while !matches!(r.deriver.step().unwrap(), Step::Idle) {}
    while m.visibility_seq(0) < 100 {
        let r = &mut m.rigs[0];
        assert!(matches!(
            r.visibility.step(&r.shard).unwrap(),
            VisibilityStep::Applied { .. }
        ));
    }

    // Every Shard is throttled at that first advance, in the window one Shard alone would be,
    // on a quarter of the Engine's derive rate each: what the four share. Each alone would wait
    // for its own first advance, running free until then.
    let derived = m.visibility_seq(0) as f64 / 10.0;
    for r in 0..4 {
        eventually("throttled at the Engine's first advance", || m.at(r, 0.9));
        assert_eq!(m.lag(r), 10.0);
    }
    for r in 0..4 {
        eventually("a quarter of the Engine's rate", || {
            (m.capacity(r) - derived / 4.0).abs() < 1e-9
        });
    }
}

/// `append` with a bound on the wait for admission (engine change 7 of the API layer).
fn append_within(
    shard: &Shard,
    op_id: &str,
    mutations: Vec<thoth_format::RecordBody>,
    wait: Duration,
) -> Result<thoth_engine::log::Ack, thoth_engine::log::AppendError> {
    let appended = block_on(shard.append_batch_within(op_id.as_bytes().to_vec(), mutations, wait));
    appended.map(|a| a.ack)
}

/// One Shard throttled at 90% of its derive rate, with no tokens until the clock moves.
fn throttled_shard() -> (Multi, Arc<Shard>) {
    let mut m = multi(1);
    m.warm_up(&[0]);
    append(&m.rigs[0].shard, "lag", heavy("lag", 10)).unwrap();
    m.seal(31 * SECOND, &[0]);
    eventually("throttled", || m.at(0, 0.9));
    let shard = Arc::clone(&m.rigs[0].shard);
    (m, shard)
}

#[test]
fn a_bounded_append_the_throttle_holds_past_its_bound_is_refused_with_an_estimate_and_appends_nothing(
) {
    use thoth_engine::log::AppendError::Backpressure;
    let (m, shard) = throttled_shard();
    let committed = shard.committed_seq();
    // No tokens while the clock stands still: refused at once with a bound of zero, after the
    // bound otherwise. The tokens admit a Batch as soon as the clock moves: an estimate of 0.
    for wait in [Duration::ZERO, Duration::from_millis(30)] {
        let started = std::time::Instant::now();
        let refused = append_within(&shard, "held", puts("held", 10), wait);
        assert!(
            matches!(
                refused,
                Err(Backpressure {
                    retry_after: Some(Duration::ZERO)
                })
            ),
            "{refused:?}"
        );
        assert!(started.elapsed() >= wait);
    }
    assert_eq!(shard.committed_seq(), committed, "nothing appended");

    // A second of the clock admits a Batch larger than the tokens it brought. The next one is
    // refused with the time the cap takes to pay the rest back.
    m.clock.advance(SECOND);
    let cap = m.cap(0);
    let large = append_within(&shard, "large", puts("large", 500), Duration::ZERO).unwrap();
    assert_eq!(large.last_seq - large.first_seq + 1, 502);
    let refused = append_within(&shard, "held", puts("held", 10), Duration::from_millis(30));
    let Err(Backpressure {
        retry_after: Some(estimate),
    }) = refused
    else {
        panic!("{refused:?}")
    };
    let owed = 502.0 - cap;
    assert!(
        (estimate.as_secs_f64() - owed / cap).abs() < 1e-6,
        "{estimate:?} for {owed} Seqs at {cap} a second"
    );
    assert_eq!(shard.committed_seq(), large.last_seq, "nothing appended");

    // The refused Batches took no tokens and their Op id is not remembered: just before the
    // estimate nothing is admitted, just after it the same Op id is, with other content.
    m.clock.advance(estimate - Duration::from_millis(2));
    let early = append_within(&shard, "held", puts("held", 10), Duration::ZERO);
    assert!(matches!(early, Err(Backpressure { .. })), "{early:?}");
    m.clock.advance(Duration::from_millis(3));
    let ack = append_within(&shard, "held", puts("other", 5), Duration::ZERO).unwrap();
    assert_eq!(
        (ack.first_seq, ack.last_seq),
        (large.last_seq + 1, large.last_seq + 7)
    );
}

#[test]
fn a_bounded_append_the_throttle_admits_within_its_bound_succeeds() {
    let (m, shard) = throttled_shard();
    let committed = shard.committed_seq();
    let waiter = {
        let shard = Arc::clone(&shard);
        std::thread::spawn(move || append_within(&shard, "waits", puts("waits", 10), 60 * SECOND))
    };
    m.quiet(0);
    std::thread::sleep(Duration::from_millis(30));
    assert!(!waiter.is_finished(), "held while the clock stands still");
    assert_eq!(shard.committed_seq(), committed);
    m.clock.advance(SECOND);
    let ack = waiter.join().unwrap().unwrap();
    assert_eq!(
        (ack.first_seq, ack.last_seq),
        (committed + 1, committed + 12)
    );
}

/// A write of a Shard with a Replication group passes the throttle before it is proposed
/// (`Shard::pass_throttle`, L12): its tokens are given back where it is not, and taken where it
/// is; past its deadline it is refused with the throttle's estimate of when to come back. Fails
/// with the tokens of a write not proposed kept: the next waits for them.
#[test]
fn a_pass_through_the_throttle_gives_its_tokens_back_unless_it_is_spent() {
    let mut m = multi(1);
    m.warm_up(&[0]);
    append(&m.rigs[0].shard, "lag", heavy("lag", 10)).unwrap();
    m.seal(31 * SECOND, &[0]);
    eventually("throttled", || m.throttled(0));
    let shard = Arc::clone(&m.rigs[0].shard);
    let pass = || block_on(shard.pass_throttle(10_000, tokio::time::Instant::now()));
    let refused = |why: &str| match pass() {
        Err(AppendError::Backpressure { retry_after }) => retry_after.expect("an estimate"),
        Err(e) => panic!("{why}: {e}"),
        Ok(_) => panic!("{why}: admitted"),
    };
    assert_eq!(refused("no tokens yet"), Duration::ZERO);
    m.clock.advance(SECOND);
    let passed = pass().expect("a second's tokens");
    assert!(refused("taken") > SECOND);
    drop(passed);
    pass().expect("given back").spend();
    assert!(refused("spent") > SECOND);
}

//! The soak gate's pass criteria on hand-made tick samples: correctness counters, the stall,
//! pools and engine memory under their caps, near-zero memory slope against N, and a flat
//! `get` p99.
use thoth_bench::soak::{Report, Sample};

const POOLS: usize = 2;

/// Ticks every 10 docs up to 100; the first two pools (ingest, memtable) hold 400 and 600
/// bytes, the engine 1100 resident.
fn flat() -> Report {
    Report {
        engine_budget: 2000,
        budgets: vec![1000; POOLS],
        samples: (1..=10)
            .map(|i| Sample {
                docs: i * 10,
                engine_resident: 1100,
                pools: vec![400, 600],
                get_p99: Some(0.001),
            })
            .collect(),
        ..Report::default()
    }
}

fn fails_with(r: &Report, expected: &str) {
    let f = r.gate_failures();
    assert!(f.iter().any(|f| f.contains(expected)), "{expected}: {f:?}");
}

#[test]
fn a_flat_run_under_its_caps_passes() {
    assert_eq!(flat().gate_failures(), Vec::<String>::new());
    assert!(
        Report::default().gate_failures().is_empty(),
        "no samples: nothing to judge"
    );
}

#[test]
fn wrong_reads_wrong_hits_and_a_stall_fail() {
    for (r, expected) in [
        (
            Report {
                misses: 1,
                ..flat()
            },
            "1 get misses",
        ),
        (
            Report {
                resurrected: 2,
                ..flat()
            },
            "2 resurrected gets",
        ),
        (
            Report {
                search_misses: 3,
                ..flat()
            },
            "3 search misses",
        ),
        (
            Report {
                search_stale: 1,
                ..flat()
            },
            "1 stale search hits",
        ),
        (
            Report {
                phantom_hits: 1,
                ..flat()
            },
            "1 phantom search hits",
        ),
        (
            Report {
                max_stall_seconds: 0.25,
                ..flat()
            },
            "write stall of 0.250 s",
        ),
    ] {
        fails_with(&r, expected);
    }
}

#[test]
fn a_pool_or_the_engine_over_its_cap_fails() {
    let mut r = flat();
    r.samples[3].pools[1] = 1500;
    fails_with(
        &r,
        "pool memtable peaked at 1500 bytes, over its 1000 budget",
    );
    let mut r = flat();
    r.samples[2].engine_resident = 2100; // in the first half: no slope
    fails_with(
        &r,
        "engine resident memory peaked at 2100 bytes, over its 2000 cap",
    );
    r.criteria.rss_slack_bytes = 100;
    assert!(r.gate_failures().is_empty(), "within the slack");
}

#[test]
fn memory_growing_with_n_in_the_second_half_fails() {
    // Pool 0 grows 10 bytes per doc from 50 docs on: 500 bytes over the last 50 docs, half
    // its budget, far above the 5% allowed.
    let mut r = flat();
    for s in &mut r.samples {
        s.pools[0] = 400 + 10 * s.docs.saturating_sub(50);
        s.engine_resident = 1100 + 10 * s.docs.saturating_sub(50) as i64;
    }
    r.budgets[0] = 1000;
    let f = r.gate_failures();
    assert!(
        f.iter()
            .any(|f| f.contains("pool ingest grew 500 bytes over the last 50 docs")),
        "{f:?}"
    );
    assert!(
        !f.iter().any(|f| f.contains("unaccounted")),
        "the pool explains the growth: {f:?}"
    );
    // Growth no pool accounts for: the engine grows while the pools stay flat.
    let mut r = flat();
    for s in &mut r.samples {
        s.engine_resident = 1100 + 4 * s.docs as i64;
    }
    fails_with(
        &r,
        "unaccounted memory grew 200 bytes over the last 50 docs",
    );
    // Growth during warm-up, flat from mid-run on, passes.
    let mut r = flat();
    for s in &mut r.samples {
        s.pools[0] = 40 * s.docs.min(20);
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
}

#[test]
fn a_get_p99_that_grows_with_n_fails_and_a_noisy_flat_one_passes() {
    let mut r = flat();
    for (i, s) in r.samples.iter_mut().enumerate() {
        s.get_p99 = Some(if i < 7 { 0.001 } else { 0.003 });
    }
    fails_with(&r, "get p99 grew from 0.001000 s to 0.003000 s");
    let mut r = flat();
    for (i, s) in r.samples.iter_mut().enumerate() {
        s.get_p99 = Some(if i % 2 == 0 { 0.001 } else { 0.0015 });
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // Ticks without gets carry no p99 and are left out.
    let mut r = flat();
    r.samples.iter_mut().for_each(|s| s.get_p99 = None);
    assert!(r.gate_failures().is_empty());
}

//! The soak gate's pass criteria on hand-made tick samples: correctness counters, the stall,
//! pools and engine memory under their caps, near-zero slope of the reservation pools
//! and of memory no pool accounts for, a flat `get` p99, search p99s under their limits, and the
//! ANN recall@10.
use thoth_bench::soak::{exact_nearest, recall, Report, Sample};
use thoth_engine::config::Pool;

const INGEST: usize = 0;
const MEMTABLE: usize = 1;
const BLOCK_CACHE: usize = 3;
const LEXICON_CACHE: usize = 7;
const INDEX_BUILD: usize = 11; // after AnnResident (26c.2) and FilterCache (yzi)

/// Ticks every 5 docs up to 100; ingest and memtable (the first two pools) hold 400 and 600
/// bytes, the others nothing, the engine 1100 resident; 10 searches of each kind a tick, 0.1 s each.
fn flat() -> Report {
    assert_eq!(Pool::ALL[BLOCK_CACHE], Pool::BlockCache);
    assert_eq!(Pool::ALL[LEXICON_CACHE], Pool::LexiconCache);
    assert_eq!(Pool::ALL[INDEX_BUILD], Pool::IndexBuild);
    let mut pools = vec![0; Pool::ALL.len()];
    pools[INGEST] = 400;
    pools[MEMTABLE] = 600;
    Report {
        engine_budget: 2000,
        budgets: vec![1000; Pool::ALL.len()],
        samples: (1..=20)
            .map(|i| Sample {
                docs: i * 5,
                engine_resident: 1100,
                engine_heap: None,
                pools: pools.clone(),
                get_p99: Some(0.001),
                search_seconds: std::array::from_fn(|_| vec![0.1; 10]),
                data_bytes: 0,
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
fn a_pass_states_each_criterion_with_its_value_and_limit() {
    let r = Report {
        recall_at_10: Some(0.97),
        ..flat()
    };
    let (lines, failures) = r.gate();
    assert!(failures.is_empty(), "{failures:?}");
    for expected in [
        "get misses 0 (limit 0): ok",
        "recall@10 0.970 (floor 0.95): ok",
        "PK directory write stall 0.000 s (limit 0 s): ok",
        "pool memtable peak 600 B (budget 1,000 B): ok",
        "engine resident peak 1,100 B (cap 2,000 B, margin 900 B): ok",
        "pool memtable grew 0 B over the last 11 ticks (limit 50 B): ok",
        "unaccounted memory grew 0 B over the last 11 ticks (limit 100 B): ok",
        "get p99 0.001000 s over docs 75-100, from 0.001000 s over docs 25-50 (limit 0.002000 s): ok",
        "search hybrid p99 0.100000 s over docs 75-100 (limit 0.3 s): ok",
    ] {
        assert!(lines.iter().any(|l| l == expected), "{expected}: {lines:#?}");
    }
    assert!(lines.iter().all(|l| l.ends_with(": ok")), "{lines:#?}");
    let r = Report {
        engine_budget: 1000,
        ..flat()
    };
    let (lines, failures) = r.gate();
    assert!(
        lines.contains(&"engine resident peak 1,100 B (cap 1,000 B, margin -100 B): FAIL".into()),
        "{lines:#?}"
    );
    assert_eq!(
        failures,
        ["engine resident memory peaked at 1100 bytes, over its 1000 cap"],
        "the failure line keeps its wording"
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
    r.samples[3].pools[MEMTABLE] = 1500;
    fails_with(
        &r,
        "pool memtable peaked at 1500 bytes, over its 1000 budget",
    );
    let mut r = flat();
    r.samples[5].engine_resident = 2100; // in the first half: no slope
    fails_with(
        &r,
        "engine resident memory peaked at 2100 bytes, over its 2000 cap",
    );
    r.criteria.rss_slack_bytes = 100;
    assert!(r.gate_failures().is_empty(), "within the slack");
}

#[test]
fn memory_growing_with_n_in_the_second_half_fails() {
    // Pool 0 grows 10 bytes per doc from 50 docs on: 500 bytes over the last 11 ticks, half
    // its budget, far above the 5% allowed. Judged at its troughs (7hk), each placed at its
    // window's last tick, the half-width last window reads it as 534.
    let mut r = flat();
    for s in &mut r.samples {
        s.pools[INGEST] = 400 + 10 * s.docs.saturating_sub(50);
        s.engine_resident = 1100 + 10 * s.docs.saturating_sub(50) as i64;
    }
    let f = r.gate_failures();
    assert!(
        f.iter()
            .any(|f| f.contains("pool ingest grew 534 bytes over the last 11 ticks")),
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
        "unaccounted memory grew 200 bytes over the last 11 ticks",
    );
    // Growth during warm-up, flat from mid-run on, passes.
    let mut r = flat();
    for s in &mut r.samples {
        s.pools[INGEST] = 40 * s.docs.min(20);
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
}

#[test]
fn a_cache_filling_within_its_budget_and_a_sawtooth_reservation_pass() {
    // The lexicon cache fills to 90% of its budget in the second half: it is capped, not judged
    // by slope. The engine grows with it, so nothing is unaccounted.
    let mut r = flat();
    for s in &mut r.samples {
        s.pools[LEXICON_CACHE] = 18 * s.docs.saturating_sub(50);
        s.engine_resident = 1100 + s.pools[LEXICON_CACHE] as i64;
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // Memtables rotate: a sawtooth between 100 and 900 bytes, whose peaks stay level.
    let mut r = flat();
    for (i, s) in r.samples.iter_mut().enumerate() {
        s.pools[MEMTABLE] = [100, 500, 900][i % 3];
        s.engine_resident = 500 + (s.pools[INGEST] + s.pools[MEMTABLE]) as i64;
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
}

/// [`flat`] over 80 ticks, one doc each, with index_build (two 500-byte workers) at
/// `reserved(t)` over the second half, `t` its ticks from 0 to 40.
fn index_builds(reserved: impl Fn(u64) -> u64) -> Report {
    let mut r = flat();
    let s = r.samples[0].clone();
    r.samples = (1..=80)
        .map(|docs| {
            let mut s = Sample { docs, ..s.clone() };
            s.pools[INDEX_BUILD] = reserved(docs.saturating_sub(40));
            s
        })
        .collect();
    r
}

#[test]
fn reservations_more_often_concurrent_pass_and_one_never_released_fails() {
    // 7hk (b0ed2af): one build held through a stall, then two at once more of the time. The
    // peaks rise 500 -> 1000, at the budget, but every reservation is released.
    let r = index_builds(|t| match t < 20 {
        true => 500,
        false => [0, 500, 1000, 1000, 500][t as usize % 5],
    });
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // One reservation leaks halfway: the peaks stay at the budget, the floor rises to 500.
    let r = index_builds(|t| match t < 20 {
        true => [0, 500, 1000, 500, 0][t as usize % 5],
        false => [500, 1000, 1000, 500, 500][t as usize % 5],
    });
    fails_with(&r, "pool index_build grew");
}

#[test]
fn builds_holding_every_share_mid_run_pass_and_a_rising_floor_fails() {
    // t2rk (4 Shards, 7c4a8dd): idle at times early, both shares held through the middle,
    // released by the end. The windows' floors rise 0 -> 1000 (517 bytes by their slope alone).
    let r = index_builds(|t| match t {
        0..=11 => [0, 500][t as usize % 2],
        12..=37 => 1000,
        _ => 0,
    });
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // A leak under the sawtooth: the floor rises 100 bytes every 10 ticks and ends at 400.
    let r = index_builds(|t| 100 * (t / 10) + [0, 500][t as usize % 2]);
    fails_with(&r, "pool index_build grew 388 bytes");
}

#[test]
fn a_get_p99_that_grows_with_n_fails_and_a_noisy_flat_one_passes() {
    let mut r = flat();
    for (i, s) in r.samples.iter_mut().enumerate() {
        s.get_p99 = Some(if i < 15 { 0.001 } else { 0.003 });
    }
    fails_with(&r, "get p99 grew from 0.001000 s to 0.003000 s");
    // Below the 1 ms floor, a base counts as the floor: 0.15 to 1.2 ms passes, 2.5 ms fails.
    for (end, fails) in [(0.0012, false), (0.0025, true)] {
        let mut r = flat();
        for (i, s) in r.samples.iter_mut().enumerate() {
            s.get_p99 = Some(if i < 15 { 0.00015 } else { end });
        }
        assert_eq!(
            !r.gate_failures().is_empty(),
            fails,
            "{end}: {:?}",
            r.gate_failures()
        );
    }
    let mut r = flat();
    for (i, s) in r.samples.iter_mut().enumerate() {
        s.get_p99 = Some(if i % 2 == 0 { 0.001 } else { 0.0015 });
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // Quarters are of the docs, not the ticks: a slow first half whose p99 rises at 20 docs
    // (the page cache filling) and stays flat after passes.
    let mut r = flat();
    for (i, s) in r.samples.iter_mut().enumerate() {
        s.docs = if i < 15 {
            2 * (i as u64 + 1)
        } else {
            30 + 14 * (i as u64 - 14)
        };
        s.get_p99 = Some(if s.docs <= 20 { 0.001 } else { 0.003 });
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // A step where the data outgrows RAM (past 40 docs), never 1.5x RAM, is judged from
    // there: flat after it passes, growth after it still fails.
    for (after, fails) in [(0.003, false), (0.007, true)] {
        let mut r = Report {
            ram_bytes: 400,
            ..flat()
        };
        for s in &mut r.samples {
            s.data_bytes = 3 * s.docs + 280;
            s.get_p99 = Some(if s.docs <= 40 {
                0.0005
            } else if s.docs <= 70 {
                0.003
            } else {
                after
            });
        }
        assert_eq!(
            !r.gate_failures().is_empty(),
            fails,
            "{:?}",
            r.gate_failures()
        );
    }
    // Ticks without gets carry no p99 and are left out.
    let mut r = flat();
    r.samples.iter_mut().for_each(|s| s.get_p99 = None);
    assert!(r.gate_failures().is_empty());
}

/// A tick a doc up to 100 docs, the data 7 B a doc against 400 B of RAM (1x past 57 docs,
/// 1.5x past 85, 1.75x at the end), the get p99 cached at 0.07 ms up to the RAM crossing, then
/// rising on a ramp to 2.4 ms at the end (4 Shards on plexsrv, thoth-ng-8dy) times `extra`.
fn leaving_the_page_cache(extra: impl Fn(u64) -> f64) -> Report {
    let mut r = Report {
        ram_bytes: 400,
        ..flat()
    };
    r.samples = (1..=100)
        .map(|docs| Sample {
            docs,
            data_bytes: 7 * docs,
            get_p99: Some(
                extra(docs) * (0.00007 + docs.saturating_sub(57) as f64 * (0.00233 / 43.0)),
            ),
            ..r.samples[0].clone()
        })
        .collect();
    r
}

#[test]
fn a_ramp_out_of_the_page_cache_passes_and_growth_once_out_of_it_fails() {
    // Counted from the RAM crossing, the base quarter (~1 ms, floored) sat on the ramp and
    // 2.1 ms at the end failed; from 1.5x RAM the base is ~2 ms.
    let r = leaving_the_page_cache(|_| 1.0);
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // Past 1.5x RAM, a p99 that keeps doubling every 5 docs, or that steps up 3x, still fails.
    let r = leaving_the_page_cache(|d| 2f64.powf(d.saturating_sub(85) as f64 / 5.0));
    fails_with(&r, "get p99 grew");
    let r = leaving_the_page_cache(|d| if d > 95 { 3.0 } else { 1.0 });
    fails_with(&r, "get p99 grew");
}

#[test]
fn a_search_p99_over_its_limit_in_the_last_quarter_fails() {
    const VECTOR: usize = 1;
    let with = |slow: f64| {
        let mut r = flat();
        for s in r.samples.iter_mut().filter(|s| s.docs > 75) {
            s.search_seconds[VECTOR] = vec![slow; 10];
        }
        r
    };
    fails_with(
        &with(0.35),
        "search vector p99 0.350000 s over docs 75-100, over its 0.3 s limit",
    );
    assert!(with(0.25).gate_failures().is_empty(), "under the limit");
    let mut r = with(0.35);
    r.criteria.max_search_vector_p99_s = 0.4;
    assert!(r.gate_failures().is_empty(), "its own limit");
    // Slow searches before the last quarter, or none at all, are not judged.
    let mut r = flat();
    for s in r.samples.iter_mut().filter(|s| s.docs <= 75) {
        s.search_seconds = std::array::from_fn(|_| vec![2.0; 10]);
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    let mut r = flat();
    r.samples
        .iter_mut()
        .for_each(|s| s.search_seconds = Default::default());
    assert!(r.gate_failures().is_empty());
}

#[test]
fn search_p99_is_of_every_search_in_the_quarter_not_of_per_tick_p99s() {
    // Four last-quarter ticks of 100 fast text searches and one of 10 slow ones: the median
    // per-tick p99 is 0.01 s, but 10 of the 410 searches (2.4%) took 0.5 s.
    let mut r = flat();
    for (i, s) in r.samples.iter_mut().filter(|s| s.docs > 75).enumerate() {
        s.search_seconds[0] = if i == 2 {
            vec![0.5; 10]
        } else {
            vec![0.01; 100]
        };
    }
    fails_with(
        &r,
        "search text p99 0.500000 s over docs 75-100, over its 0.3 s limit",
    );
}

#[test]
fn a_reservation_released_untouched_is_not_unaccounted_growth() {
    // An index-build share of 800 bytes, reserved but never touched (resident stays flat), is
    // released at 80 docs: the pools fall by 800, which is no growth of anything (ds2.57).
    let mut r = flat();
    for s in &mut r.samples {
        s.pools[INDEX_BUILD] = if s.docs < 80 { 800 } else { 0 };
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // Real growth beyond the pools, the released share included, still shows.
    for s in &mut r.samples {
        s.engine_resident = 1900 + 4 * s.docs as i64;
    }
    fails_with(&r, "unaccounted memory grew");
}

#[test]
fn memory_growing_within_what_the_pools_reserve_passes() {
    // An 800-byte index-build share, reserved from the start, is written into in the second
    // half: resident climbs but stays under what the pools report, so nothing is beyond them
    // (ds2.58). Past them, growth fails as before.
    let mut r = flat();
    for s in &mut r.samples {
        s.pools[INDEX_BUILD] = 800;
        s.engine_resident = 1100 + 8 * s.docs.saturating_sub(50) as i64;
    }
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    for s in &mut r.samples {
        s.engine_resident = 1900 + 8 * s.docs.saturating_sub(50) as i64;
    }
    fails_with(&r, "unaccounted memory grew");
}

#[test]
fn memory_growing_while_the_run_settles_fails() {
    // Ingest ends at 100 docs, then 100 settle ticks at 100 docs: settle is most of the second
    // half, and every window of it ends at the same docs (u2a). Growth there is judged by tick.
    let mut r = flat();
    let last = r.samples.last().unwrap().clone();
    r.samples.extend((1..=100).map(|i| Sample {
        engine_resident: 1100 + 4 * i,
        ..last.clone()
    }));
    fails_with(&r, "unaccounted memory grew");
    let mut r = flat();
    r.samples.extend((1..=100).map(|i| Sample {
        pools: {
            let mut p = last.pools.clone();
            p[INGEST] = 400 + 4 * i as u64;
            p
        },
        engine_resident: 1100 + 4 * i,
        ..last.clone()
    }));
    fails_with(&r, "pool ingest grew");
    // A flat settle passes.
    let mut r = flat();
    r.samples.extend(std::iter::repeat_n(last, 100));
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
}

#[test]
fn memory_freed_but_kept_resident_at_the_end_of_the_run_passes() {
    // The shape of the 10M runs (2bb): through ingest and 30 settle ticks the block cache holds
    // 500 bytes and the heap is flat. In the last settle ticks the cache drains and the heap
    // falls with it, but resident stays; the sample after the final pass and recall adds 300
    // resident the heap does not hold. The allocator kept freed memory: no leak.
    let mut r = flat();
    let last = r.samples.last().unwrap().clone();
    r.samples.extend(std::iter::repeat_n(last, 30));
    let n = r.samples.len();
    for (i, s) in r.samples.iter_mut().enumerate() {
        let drained = i >= n - 3;
        s.pools[BLOCK_CACHE] = if drained { 0 } else { 500 };
        s.engine_heap = Some(1000 + s.pools[BLOCK_CACHE] as i64);
        s.engine_resident = 1600;
    }
    let mut after = r.samples.last().unwrap().clone();
    after.engine_resident = 1900;
    r.samples.push(after);
    assert!(r.gate_failures().is_empty(), "{:?}", r.gate_failures());
    // Judged on resident alone, as where the allocator reports no heap, the same run fails.
    r.samples.iter_mut().for_each(|s| s.engine_heap = None);
    fails_with(&r, "unaccounted memory grew");
}

#[test]
fn a_leak_the_heap_holds_fails() {
    // 4 bytes a tick through 100 settle ticks beyond flat pools, in resident and in the heap.
    let mut r = flat();
    r.samples
        .iter_mut()
        .for_each(|s| s.engine_heap = Some(1000));
    let last = r.samples.last().unwrap().clone();
    r.samples.extend((1..=100).map(|i| Sample {
        engine_resident: 1100 + 4 * i,
        engine_heap: Some(1000 + 4 * i),
        ..last.clone()
    }));
    fails_with(&r, "unaccounted memory grew");
}

#[test]
fn a_recall_under_the_minimum_fails() {
    let at = |r| Report {
        recall_at_10: Some(r),
        ..flat()
    };
    fails_with(&at(0.94), "recall@10 0.940, under 0.95");
    assert!(at(0.95).gate_failures().is_empty());
    let mut r = at(0.9);
    r.criteria.min_recall_at_10 = 0.9;
    assert!(r.gate_failures().is_empty(), "its own minimum");
}

#[test]
fn exact_nearest_skips_dead_documents_across_chunks_and_recall_counts_found_truth() {
    // One-dimensional vectors equal to the document number; 4999, the nearest, is dead.
    let truth = exact_nearest(&[vec![4999.2], vec![2.2]], 10_000, 3, |d| {
        (d != 4999).then(|| vec![d as f32])
    });
    assert_eq!(truth, [vec![5000, 4998, 5001], vec![2, 3, 1]]);
    assert_eq!(recall(&[vec![5001, 7, 5000], vec![]], &truth), 2.0 / 6.0);
}

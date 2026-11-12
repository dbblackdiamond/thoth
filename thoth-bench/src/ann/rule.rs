//! ADR-0011's decision rule (thoth-ng-3no, signed off 2026-11-05) as a pass/fail table. Work
//! counters, not times, are fitted over the sizes run (`y = a·N^b` in log-log, residuals
//! reported) and projected to 100M; a p99 is then the counters' p99s times unit costs.
use super::workload::Run;
use super::Counters;

pub const TARGET_DOCS: f64 = 1e8;
/// Parameters are tuned at each size to this recall@10 (ADR-0011).
pub const TUNED_RECALL: f64 = 0.97;

/// Costs of one unit of each counter.
#[derive(Debug, Clone, Copy)]
pub struct Units {
    pub ns_per_code: f64,
    pub ns_per_distance: f64,
    /// p99 wall time of one round of reads issued together, measured on a cold file
    /// ([`super::load::Generator::round_trips_ms`]) under whatever load is on, or given
    /// (v9h's iostat p99 per read under ingest was 0.97 ms, ADR-0011).
    pub ms_per_round_trip: f64,
}

impl Units {
    /// Times PQ64 ADC (the scan's byte table, [`thoth_format::QTable`]) and a full `dims`
    /// distance on one thread, under whatever load is on: the median of 15 repetitions, so one
    /// scheduling hiccup does not set the unit.
    pub fn measure(dims: usize, ms_per_round_trip: f64) -> Self {
        use std::hint::black_box;
        use std::time::Instant;
        let n = 200_000;
        let table = thoth_format::QTable::new(&vec![[0.5f32; 256]; 64]);
        let codes: Vec<u8> = (0..n * 64).map(|i| (i * 31 % 251) as u8).collect();
        let (a, b) = (vec![0.25f32; dims], vec![0.5f32; dims]);
        let median = |f: &dyn Fn() -> f64| {
            let mut v: Vec<f64> = (0..15).map(|_| f()).collect();
            v.sort_by(f64::total_cmp);
            v[v.len() / 2]
        };
        let ns_per_code = median(&|| {
            let t = Instant::now();
            black_box::<f32>(
                (codes.as_chunks::<64>().0.iter())
                    .map(|c| table.distance(black_box(c)))
                    .sum(),
            );
            t.elapsed().as_nanos() as f64 / n as f64
        });
        let ns_per_distance = median(&|| {
            let t = Instant::now();
            black_box::<f32>(
                (0..n / 10)
                    .map(|_| thoth_format::l2_squared(black_box(&a), &b))
                    .sum(),
            );
            t.elapsed().as_nanos() as f64 / (n / 10) as f64
        });
        Self {
            ns_per_code,
            ns_per_distance,
            ms_per_round_trip,
        }
    }

    pub fn ms(&self, c: &Counters) -> f64 {
        (c.codes_scored as f64 * self.ns_per_code + c.distances as f64 * self.ns_per_distance) / 1e6
            + c.round_trips as f64 * self.ms_per_round_trip
    }
}

/// `y = a·x^b` by least squares in log-log: `(a, b, worst |log10 residual|)`. Needs two
/// distinct positive `x`; a zero `y` projects to zero.
pub fn fit(points: &[(f64, f64)]) -> Option<(f64, f64, f64)> {
    if points.iter().all(|p| p.0 == points[0].0) {
        return None;
    }
    if points.iter().any(|p| p.1 <= 0.0) {
        return Some((0.0, 0.0, 0.0));
    }
    let l: Vec<(f64, f64)> = points.iter().map(|p| (p.0.log10(), p.1.log10())).collect();
    let n = l.len() as f64;
    let (mx, my) = (
        l.iter().map(|p| p.0).sum::<f64>() / n,
        l.iter().map(|p| p.1).sum::<f64>() / n,
    );
    let sxx: f64 = l.iter().map(|p| (p.0 - mx).powi(2)).sum();
    let b = l.iter().map(|p| (p.0 - mx) * (p.1 - my)).sum::<f64>() / sxx;
    let a = my - b * mx;
    let worst = (l.iter())
        .map(|p| (p.1 - a - b * p.0).abs())
        .fold(0.0, f64::max);
    Some((10f64.powf(a), b, worst))
}

/// A quantity projected to [`TARGET_DOCS`], with its fit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Projected {
    pub value: f64,
    pub exponent: f64,
    pub worst_log10_residual: f64,
}

pub fn project(points: &[(f64, f64)]) -> Option<Projected> {
    let (a, b, r) = fit(points)?;
    Some(Projected {
        value: a * TARGET_DOCS.powf(b),
        exponent: b,
        worst_log10_residual: r,
    })
}

/// What the rule judges, projected to 100M where it is per size.
#[derive(Debug, Clone, Default)]
pub struct Measured {
    /// Lowest recall@10 over sizes and filters.
    pub min_recall: Option<f64>,
    pub p99_ms: Option<Projected>,
    pub resident_gib: Option<Projected>,
    pub cpu_us_per_doc: Option<Projected>,
    pub thread_us_per_doc: Option<Projected>,
    pub io_bytes_per_doc: Option<Projected>,
    pub disk_bytes_per_doc: Option<Projected>,
    /// At the largest size, unfiltered: queries/s on this host's cores and CPU per query.
    pub qps: Option<f64>,
    pub cpu_ms_per_query: Option<f64>,
    pub sizes: usize,
}

impl Measured {
    pub fn of(runs: &[Run], units: &Units) -> Self {
        let pts = |f: &dyn Fn(&Run) -> f64| -> Option<Projected> {
            project(
                &runs
                    .iter()
                    .map(|r| (r.docs as f64, f(r)))
                    .collect::<Vec<_>>(),
            )
        };
        // Each filter's searches at its own tuned breadth (thoth-ng-4x8): the narrowest swept
        // whose recall reaches the target, else the widest. A filtered probe finds the nearest
        // matches only by probing wider (they are spread over all the lists), so one breadth
        // for every filter would judge the filters at the unfiltered tuning.
        fn tuned(r: &Run) -> impl Iterator<Item = &super::workload::FilterRun> {
            let mut percents: Vec<u32> = r.filters.iter().map(|f| f.percent).collect();
            percents.dedup();
            percents.into_iter().filter_map(move |p| {
                let of = move || r.filters.iter().filter(move |f| f.percent == p);
                of().find(|f| f.recall >= TUNED_RECALL).or(of().next_back())
            })
        }
        fn unfiltered(r: &Run) -> Option<&super::workload::FilterRun> {
            tuned(r).find(|f| f.percent == 0)
        }
        // Each counter's p99 projected on its own, then costed: their sum bounds the p99.
        let p99 =
            |g: fn(&Counters) -> u64| pts(&|r| unfiltered(r).map_or(0.0, |f| g(&f.p99) as f64));
        let p99_ms = (|| {
            let codes = p99(|c| c.codes_scored)?;
            let dist = p99(|c| c.distances)?;
            let trips = p99(|c| c.round_trips)?;
            let c = Counters {
                codes_scored: codes.value as u64,
                distances: dist.value as u64,
                round_trips: trips.value.round() as u64,
                ..Counters::default()
            };
            Some(Projected {
                value: units.ms(&c),
                exponent: codes.exponent,
                worst_log10_residual: (codes.worst_log10_residual)
                    .max(dist.worst_log10_residual)
                    .max(trips.worst_log10_residual),
            })
        })();
        let last = runs.iter().max_by_key(|r| r.docs).and_then(unfiltered);
        Self {
            min_recall: (runs.iter().flat_map(tuned))
                .map(|f| f.recall)
                .reduce(f64::min),
            p99_ms,
            resident_gib: pts(&|r| r.resident_bytes as f64 / (1u64 << 30) as f64),
            cpu_us_per_doc: pts(&|r| r.build.cpu_ns as f64 / 1e3 / r.entries as f64),
            thread_us_per_doc: pts(&|r| r.thread_max_ns as f64 / 1e3 / r.entries as f64),
            io_bytes_per_doc: pts(&|r| {
                (r.build.bytes_written + r.build.bytes_read) as f64 / r.entries as f64
            }),
            disk_bytes_per_doc: pts(&|r| r.disk_bytes as f64 / r.docs as f64),
            qps: last.map(|f| f.qps),
            cpu_ms_per_query: last.map(|f| f.mean.cpu_ns as f64 / 1e6),
            sizes: runs.len(),
        }
    }
}

pub struct Row {
    pub criterion: &'static str,
    pub limit: &'static str,
    pub value: String,
    pub verdict: &'static str,
}

/// The rule's rows. A projection from fewer than 4 sizes is marked provisional; one that
/// could not be made (one size) is `n/a`.
pub fn table(m: &Measured) -> Vec<Row> {
    let provisional = m.sizes < 4;
    let judge = |p: Option<Projected>, limit: f64, unit: &str| match p {
        None => ("n/a (one size)".to_string(), "n/a"),
        Some(p) => (
            format!(
                "{:.3} {unit} (N^{:.2}, residual {:.3}){}",
                p.value,
                p.exponent,
                p.worst_log10_residual,
                if provisional {
                    ", provisional: < 4 sizes"
                } else {
                    ""
                }
            ),
            if p.value <= limit { "PASS" } else { "FAIL" },
        ),
    };
    let row = |criterion, limit, (value, verdict): (String, &'static str)| Row {
        criterion,
        limit,
        value,
        verdict,
    };
    vec![
        row(
            "recall@10, every size and filter",
            ">= 0.95",
            match m.min_recall {
                None => ("n/a".into(), "n/a"),
                Some(r) => (format!("{r:.3}"), if r >= 0.95 { "PASS" } else { "FAIL" }),
            },
        ),
        row(
            "vector p99 at 100M",
            "<= 300 ms",
            judge(m.p99_ms, 300.0, "ms"),
        ),
        row(
            "resident RAM per 100M",
            "<= 16 GiB",
            judge(m.resident_gib, 16.0, "GiB"),
        ),
        row(
            "build + upkeep CPU per doc",
            "<= 600 us",
            judge(m.cpu_us_per_doc, 600.0, "us"),
        ),
        row(
            "one thread per doc",
            "<= 200 us",
            judge(m.thread_us_per_doc, 200.0, "us"),
        ),
        row(
            "index writes + extra reads per doc",
            "<= 2400 B",
            judge(m.io_bytes_per_doc, 2400.0, "B"),
        ),
        row(
            "disk footprint per doc",
            "<= 1000 B",
            judge(m.disk_bytes_per_doc, 1000.0, "B"),
        ),
        row(
            "work left after ingest",
            "<= 6 core-h",
            (
                "not measured: needs the ingest timeline (4x8)".into(),
                "n/a",
            ),
        ),
        row(
            "throughput (reported, not judged)",
            "-",
            (
                match (m.qps, m.cpu_ms_per_query) {
                    (Some(q), Some(c)) => {
                        format!("{q:.0} queries/s on this host, {c:.2} ms CPU/query")
                    }
                    _ => "n/a".into(),
                },
                "report",
            ),
        ),
        row(
            "no core principle amended",
            "owner",
            ("judged by the owner".into(), "owner"),
        ),
    ]
}

pub fn print(rows: &[Row]) {
    println!("| criterion | limit | measured, projected to 100M | verdict |\n|---|---|---|---|");
    for r in rows {
        println!(
            "| {} | {} | {} | {} |",
            r.criterion, r.limit, r.value, r.verdict
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fit_recovers_a_power_law() {
        let pts: Vec<(f64, f64)> = [1e6f64, 2e6, 4e6, 1e7]
            .iter()
            .map(|&x| (x, 3.0 * x * x.sqrt()))
            .collect();
        let (a, b, r) = fit(&pts).unwrap();
        assert!((a - 3.0).abs() < 1e-6 && (b - 1.5).abs() < 1e-9 && r < 1e-9);
        assert!(fit(&pts[..1]).is_none());
    }

    #[test]
    fn each_filter_is_judged_at_its_own_tuned_breadth() {
        use super::super::workload::FilterRun;
        let f = |percent, breadth, recall| FilterRun {
            percent,
            breadth,
            recall,
            p50_ms: 0.0,
            p99_ms: 0.0,
            mean: Counters::default(),
            p99: Counters::default(),
            qps: 0.0,
            read_p99_ms: 0.0,
        };
        let run = Run {
            docs: 1,
            entries: 1,
            live: 1,
            build: Counters::default(),
            thread_max_ns: 0,
            resident_bytes: 0,
            disk_bytes: 0,
            // Unfiltered reaches 0.97 at 64; the 1% filter only at 256; the 10% never (widest).
            filters: vec![
                f(0, 64, 0.97),
                f(0, 256, 0.99),
                f(1, 64, 0.80),
                f(1, 256, 0.971),
                f(10, 64, 0.90),
                f(10, 256, 0.96),
            ],
        };
        let m = Measured::of(&[run], &Units::measure(8, 0.0));
        assert_eq!(m.min_recall, Some(0.96));
    }

    #[test]
    fn table_passes_and_fails_on_the_limits() {
        let at = |value| {
            Some(Projected {
                value,
                exponent: 1.0,
                worst_log10_residual: 0.0,
            })
        };
        let mut m = Measured {
            min_recall: Some(0.96),
            p99_ms: at(299.0),
            resident_gib: at(16.0),
            cpu_us_per_doc: at(500.0),
            thread_us_per_doc: at(150.0),
            io_bytes_per_doc: at(2000.0),
            disk_bytes_per_doc: at(900.0),
            qps: Some(100.0),
            cpu_ms_per_query: Some(10.0),
            sizes: 4,
        };
        let verdicts = |m: &Measured| table(m).iter().map(|r| r.verdict).collect::<Vec<_>>();
        assert!(verdicts(&m)[..7].iter().all(|&v| v == "PASS"));
        m.min_recall = Some(0.94);
        m.p99_ms = at(301.0);
        m.resident_gib = None;
        let v = verdicts(&m);
        assert_eq!(&v[..3], ["FAIL", "FAIL", "n/a"]);
    }
}

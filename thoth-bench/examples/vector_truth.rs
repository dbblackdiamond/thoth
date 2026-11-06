//! thoth-ng-mk3: exact ground truth for a vector set from `scripts/fetch-cohere-wiki.py`. For
//! each size of `<sizes>` (default 1M, 2M, 4M, 10M) up to the rows of `<dir>/base.fbin`, the 10
//! nearest of its first `size` rows to each row of `<dir>/queries.fbin` by negated inner
//! product (the Cohere set is unit-norm and is searched by dot product), written as
//! `<dir>/gt-ip-k10-<size>.ibin`. A size is a prefix of the file, so its truth holds for any
//! insert order of those rows.
//!
//! With `DRIFT=<k>` it instead times `cluster_order` over the first `<sizes>[0]` rows into `k`
//! clusters and prints the cluster sizes (approximate: ascending runs of ids).
//!
//! `cargo run --release -p thoth-bench --example vector_truth -- <dir> [size,..]`
use std::path::Path;
use std::time::Instant;
use thoth_bench::soak::exact_nearest_by;
use thoth_bench::vectors::{cluster_order, write_ibin, Fbin};
use thoth_format::Metric;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let sizes: Vec<usize> = a
        .get(2)
        .map_or("1000000,2000000,4000000,10000000", |s| s)
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    let base = Fbin::open(&dir.join("base.fbin")).unwrap();
    let q = Fbin::open(&dir.join("queries.fbin")).unwrap();
    assert_eq!(base.dims(), q.dims());
    let queries: Vec<Vec<f32>> = (0..q.rows()).map(|i| q.row(i).to_vec()).collect();
    if let Ok(k) = std::env::var("DRIFT") {
        let (n, k) = (sizes[0].min(base.rows()), k.parse().unwrap());
        let t = Instant::now();
        let order = cluster_order(n, base.dims(), k, 1, |i| base.row(i));
        let mut runs = vec![1usize];
        for w in order.windows(2) {
            // A new cluster starts where the ids stop ascending.
            if w[1] < w[0] {
                runs.push(0);
            }
            *runs.last_mut().unwrap() += 1;
        }
        runs.sort_unstable();
        eprintln!(
            "drift order of {n} into {k} clusters in {:?}: {} runs, sizes {}..{} (median {})",
            t.elapsed(),
            runs.len(),
            runs[0],
            runs[runs.len() - 1],
            runs[runs.len() / 2]
        );
        return;
    }
    for &n in sizes.iter().filter(|&&n| n <= base.rows()) {
        let t = Instant::now();
        let truth = exact_nearest_by(Metric::InnerProduct, &queries, n as u64, 10, |i| {
            Some(base.row(i as usize).to_vec())
        });
        let ids: Vec<Vec<u32>> = (truth.iter())
            .map(|t| t.iter().map(|&i| i as u32).collect())
            .collect();
        let name = format!("gt-ip-k10-{}.ibin", label(n));
        write_ibin(&dir.join(&name), &ids).unwrap();
        eprintln!(
            "{name}: {} queries over {n} in {:?}",
            ids.len(),
            t.elapsed()
        );
    }
}

/// 1000000 as "1M", 150000 as "150000".
fn label(n: usize) -> String {
    if n.is_multiple_of(1_000_000) {
        format!("{}M", n / 1_000_000)
    } else {
        n.to_string()
    }
}

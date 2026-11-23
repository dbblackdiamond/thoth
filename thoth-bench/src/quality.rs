//! Ranking quality against MS MARCO / TREC DL qrels, shared by the `text_queries` and
//! `relevance` examples (`scripts/nre10-eval.py` mirrors it).
use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::Path;

/// `qid -> pid -> grade`.
pub type Qrels = HashMap<String, HashMap<String, u32>>;

/// `(first, rest)` of each line split at its first tab, both trimmed (CRLF included).
pub fn read_tsv(path: &Path) -> Vec<(String, String)> {
    let f = std::fs::File::open(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    BufReader::new(f)
        .lines()
        .map(|l| {
            let l = l.unwrap();
            let (a, b) = l.split_once('\t').unwrap_or((&l, ""));
            (a.trim().to_owned(), b.trim().to_owned())
        })
        .collect()
}

/// A qrels file of `qid 0 pid grade` lines, tab- or space-separated.
pub fn qrels(path: &Path) -> Qrels {
    let mut q = Qrels::new();
    let f = std::fs::File::open(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    for l in BufReader::new(f).lines() {
        let l = l.unwrap();
        let p: Vec<&str> = l.split_whitespace().collect();
        if p.len() >= 4 {
            q.entry(p[0].into())
                .or_default()
                .insert(p[2].into(), p[3].parse().unwrap());
        }
    }
    q
}

/// MRR@10 and recall at 100 and 1000 count grades >= `min_rel`; nDCG@10 is trec_eval's (linear
/// gains, the ideal from every judged grade).
pub fn quality(ranked: &[&str], judged: &HashMap<String, u32>, min_rel: u32) -> [f64; 4] {
    let grade = |pid: &str| judged.get(pid).copied().unwrap_or(0);
    let rr = ranked
        .iter()
        .take(10)
        .position(|p| grade(p) >= min_rel)
        .map_or(0.0, |r| 1.0 / (r + 1) as f64);
    let dcg = |gains: &mut dyn Iterator<Item = u32>| -> f64 {
        gains
            .take(10)
            .enumerate()
            .map(|(r, g)| f64::from(g) / (r as f64 + 2.0).log2())
            .sum()
    };
    let mut ideal: Vec<u32> = judged.values().copied().collect();
    ideal.sort_unstable_by(|a, b| b.cmp(a));
    let idcg = dcg(&mut ideal.into_iter());
    let ndcg = dcg(&mut ranked.iter().map(|p| grade(p))) / idcg;
    let relevant = judged.values().filter(|&&g| g >= min_rel).count().max(1) as f64;
    let recall = |k: usize| {
        ranked
            .iter()
            .take(k)
            .filter(|p| grade(p) >= min_rel)
            .count() as f64
            / relevant
    };
    [rr, ndcg, recall(100), recall(1000)]
}

/// The mean of each of [`quality`]'s four metrics over `per` (one row per query).
pub fn mean_quality(per: &[[f64; 4]]) -> [f64; 4] {
    std::array::from_fn(|i| per.iter().map(|p| p[i]).sum::<f64>() / per.len().max(1) as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `scripts/nre10-eval.py --self-check` checks the same numbers.
    #[test]
    fn quality_metrics_on_a_small_ranking() {
        let judged: HashMap<String, u32> = [("a", 3), ("b", 1), ("c", 2)]
            .into_iter()
            .map(|(p, g)| (p.into(), g))
            .collect();
        let [rr, ndcg, r100, r1000] = quality(&["x", "c", "b"], &judged, 2);
        assert_eq!(rr, 0.5);
        assert_eq!((r100, r1000), (0.5, 0.5));
        let want = (2.0 / 3f64.log2() + 1.0 / 2.0) / (3.0 + 2.0 / 3f64.log2() + 1.0 / 2.0);
        assert!((ndcg - want).abs() < 1e-12);
    }
}

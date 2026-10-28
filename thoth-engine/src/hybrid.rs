//! Hybrid fusion: reciprocal rank fusion (RRF) of ranked DocKey lists. Every list must come
//! from retrievals through one `SearchView` (one pin and one PK snapshot), so their DocKeys
//! name the same Revisions and agree on which are live.
use std::collections::{BTreeMap, HashSet};
use thoth_format::DocKey;

/// Fuses ranked lists, best first: a DocKey scores the sum, over the lists holding it, of
/// `1 / (k + rank)` with 1-based ranks, counting only its first occurrence in each list. The
/// terms are summed smallest rank first, so the score does not depend on the lists' order.
/// Highest score first, ties by DocKey, at most `limit` results. `k` is `search.rrf_k`.
pub fn rrf(lists: &[&[DocKey]], k: u32, limit: usize) -> Vec<(DocKey, f64)> {
    let mut ranks: BTreeMap<DocKey, Vec<usize>> = BTreeMap::new();
    for list in lists {
        let mut seen = HashSet::with_capacity(list.len());
        for (i, key) in list.iter().enumerate() {
            if seen.insert(*key) {
                ranks.entry(*key).or_default().push(i + 1);
            }
        }
    }
    let mut out: Vec<(DocKey, f64)> = ranks
        .into_iter()
        .map(|(key, mut r)| {
            r.sort_unstable();
            let score = r.iter().map(|&r| 1.0 / (f64::from(k) + r as f64)).sum();
            (key, score)
        })
        .collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    out.truncate(limit);
    out
}

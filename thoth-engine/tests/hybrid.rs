//! Reciprocal rank fusion: a hand-computed example, and a property check against a direct
//! transcription of the formula for ties, duplicates and ordering.
use proptest::prelude::*;
use std::collections::BTreeMap;
use thoth_engine::hybrid::rrf;
use thoth_format::DocKey;

fn key(put_seq: u64) -> DocKey {
    DocKey {
        origin_shard_id: 1,
        put_seq,
    }
}

#[test]
fn rrf_equals_the_hand_computed_fusion() {
    let (a, b, c, d) = (key(1), key(2), key(3), key(4));
    // BM25 ranks a, b, c; ANN ranks c, a, d.
    let fused = rrf(&[&[a, b, c], &[c, a, d]], 60, 10);
    let expected = vec![
        (a, 1.0 / 61.0 + 1.0 / 62.0),
        (c, 1.0 / 61.0 + 1.0 / 63.0),
        (b, 1.0 / 62.0),
        (d, 1.0 / 63.0),
    ];
    assert_eq!(fused, expected);
    // Equal ranks tie, and ties go to the smaller DocKey.
    assert_eq!(
        rrf(&[&[d, c], &[c, d]], 60, 10),
        vec![(c, 1.0 / 61.0 + 1.0 / 62.0), (d, 1.0 / 61.0 + 1.0 / 62.0)]
    );
    // A repeat in one list counts once, at its first rank; the limit keeps the best.
    assert_eq!(rrf(&[&[b, b, a]], 60, 1), vec![(b, 1.0 / 61.0)]);
    assert!(rrf(&[], 60, 10).is_empty());
}

/// The formula as written: each list's first occurrence contributes `1 / (k + rank)`, summed
/// from the smallest rank up.
fn reference(lists: &[Vec<DocKey>], k: u32) -> BTreeMap<DocKey, f64> {
    let mut ranks: BTreeMap<DocKey, Vec<f64>> = BTreeMap::new();
    for list in lists {
        for (i, key) in list.iter().enumerate() {
            if !list[..i].contains(key) {
                ranks.entry(*key).or_default().push((i + 1) as f64);
            }
        }
    }
    ranks
        .into_iter()
        .map(|(key, mut r)| {
            r.sort_by(f64::total_cmp);
            (key, r.iter().map(|r| 1.0 / (f64::from(k) + r)).sum())
        })
        .collect()
}

proptest! {
    #[test]
    fn rrf_matches_the_formula_orders_by_score_then_doc_key_and_ignores_list_order(
        lists in proptest::collection::vec(
            proptest::collection::vec((0u64..12).prop_map(key), 0..10), 0..4),
        k in 1u32..100,
        limit in 0usize..16,
    ) {
        let refs: Vec<&[DocKey]> = lists.iter().map(|l| &l[..]).collect();
        let fused = rrf(&refs, k, limit);
        let expected = reference(&lists, k);
        prop_assert_eq!(fused.len(), expected.len().min(limit));
        for (key, score) in &fused {
            prop_assert_eq!(Some(score), expected.get(key));
        }
        for w in fused.windows(2) {
            prop_assert!(w[0].1 > w[1].1 || (w[0].1 == w[1].1 && w[0].0 < w[1].0), "{:?}", w);
        }
        // Whatever is cut by the limit scores no better than what is kept.
        if let Some(last) = fused.last() {
            for (key, score) in &expected {
                if !fused.iter().any(|(k, _)| k == key) {
                    prop_assert!(*score < last.1 || (*score == last.1 && *key > last.0));
                }
            }
        }
        let reversed: Vec<&[DocKey]> = refs.iter().rev().copied().collect();
        prop_assert_eq!(rrf(&reversed, k, limit), fused);
    }
}

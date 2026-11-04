//! Helpers for search tests: the definitions under test, and brute-force references for BM25
//! scores and filters over the documents the pinned Segments index.
use super::derived::*;
use super::*;
use ciborium::Value;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use thoth_engine::derived::{Deriver, IndexBuildPool, Step};
use thoth_engine::search::{
    Analyzer, AnalyzerConfig, Filter, FilterValue, IndexDefinition, Number, Searcher, TextQuery,
};
use thoth_engine::visibility::{VisibilityStep, VisibilityWorker};
use thoth_format::{decode_payload, DocKey, Put};

pub const TITLE: u16 = 0;
pub const BODY: u16 = 1;
pub const TAG: u16 = 2;
pub const NUM: u16 = 3;

pub fn definitions() -> Vec<IndexDefinition> {
    vec![
        IndexDefinition::text(TITLE, AnalyzerConfig::default()),
        IndexDefinition::text(BODY, AnalyzerConfig::default()),
        IndexDefinition::filter(TAG),
        IndexDefinition::filter(NUM),
    ]
}

/// Small postings blocks and lexicon pages, so a few hundred documents span many of each.
pub fn search_config(fan_in: u32) -> EngineConfig {
    let mut c = derived_config(fan_in);
    c.text_index.postings_block_docs = 3;
    c.text_index.lexicon_page_bytes = 48;
    c.text_index.numeric_block_entries = 4;
    c.validate().unwrap();
    c
}

pub fn searcher(h: &Harness, shard: &Shard) -> Searcher {
    Searcher::new(shard, definitions(), &h.config).unwrap()
}

pub fn deriver_for(h: &Harness, shard: &Shard, s: &Searcher) -> Deriver {
    Deriver::new(
        shard,
        IndexBuildPool::new(&h.config),
        s.builders(),
        h.config.clone(),
    )
    .unwrap()
}

/// Brings the visibility generation up to the log, so merges drop what it excludes, builds
/// and merges until idle, then brings the generation up to the Segments' coverage.
pub fn derive_all(d: &mut Deriver, shard: &Shard) -> Vec<Step> {
    settle(shard);
    let mut steps = Vec::new();
    loop {
        match d.step().unwrap() {
            Step::Idle => break,
            Step::BackedOff => panic!("unexpected backoff"),
            s => steps.push(s),
        }
    }
    settle(shard);
    steps
}

/// Runs a visibility worker until it has nothing left to do (Delete jobs resolve on
/// payloads without a Searcher).
pub fn settle(shard: &Shard) {
    let mut w = VisibilityWorker::new(shard, None, EngineConfig::default()).unwrap();
    while w.step(shard).unwrap() != VisibilityStep::Idle {}
}

/// What a field holds, as the indexes read it: one value or a top-level array's elements;
/// nothing for a field twice in the payload or a payload that is not a map.
pub fn values(put: &Put, field: u16) -> Vec<Value> {
    let Ok(entries) = decode_payload(&put.payload) else {
        return vec![];
    };
    let found: Vec<Value> = entries
        .into_iter()
        .filter(|(f, _)| *f == field)
        .map(|(_, v)| v)
        .collect();
    match &found[..] {
        [Value::Array(items)] => items.clone(),
        [v] => vec![v.clone()],
        _ => vec![],
    }
}

/// Every Rowset entry of the pinned Segments with its Put, in DocKey order.
pub fn indexed(shard: &Shard) -> Vec<(DocKey, Put)> {
    let pin = shard.pin();
    let m = pin.manifest();
    let puts: HashMap<u64, Put> = puts_through(shard, u64::MAX).into_iter().collect();
    let files = shard.derived_files();
    let mut out = Vec::new();
    for s in &m.segments {
        let info = m
            .rowsets
            .iter()
            .find(|r| r.rowset_id == s.rowset_id)
            .unwrap();
        for k in files.rowset(info).unwrap().doc_keys().unwrap() {
            out.push((k, puts[&k.put_seq].clone()));
        }
    }
    out
}

pub fn is_live(shard: &Shard, key: DocKey, put: &Put) -> bool {
    shard.get(&put.pk).unwrap().map(|r| r.doc_key) == Some(key)
}

fn terms(a: &Analyzer, put: &Put, field: u16) -> Vec<String> {
    let mut out = Vec::new();
    for v in values(put, field) {
        if let Value::Text(t) = v {
            a.analyze(&t, &mut out);
        }
    }
    out
}

/// Every live document with a positive BM25 score for `q`, best first, computed directly from
/// the definition of BM25 over the indexed documents.
pub fn bm25_reference(shard: &Shard, config: &EngineConfig, q: &TextQuery) -> Vec<(DocKey, f64)> {
    let docs = indexed(shard);
    let (k1, b) = (config.text_index.bm25_k1, config.text_index.bm25_b);
    let analyzer = Analyzer::new(&AnalyzerConfig::default());
    let mut scores: BTreeMap<DocKey, f64> = BTreeMap::new();
    for fb in &q.fields {
        let field_terms: Vec<(DocKey, Vec<String>)> = docs
            .iter()
            .map(|(k, p)| (*k, terms(&analyzer, p, fb.field_id)))
            .filter(|(_, t)| !t.is_empty())
            .collect();
        let n = field_terms.len() as f64;
        let avgdl = field_terms.iter().map(|(_, t)| t.len()).sum::<usize>() as f64 / n;
        let mut query = Vec::new();
        analyzer.analyze(&q.text, &mut query);
        let mut qtf: BTreeMap<String, u32> = BTreeMap::new();
        for t in query {
            *qtf.entry(t).or_default() += 1;
        }
        for (term, count) in qtf {
            let df = field_terms
                .iter()
                .filter(|(_, t)| t.contains(&term))
                .count() as f64;
            let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
            for (key, t) in &field_terms {
                let tf = t.iter().filter(|x| **x == term).count() as f64;
                if tf == 0.0 {
                    continue;
                }
                let len = t.len() as f64;
                let s = fb.boost
                    * f64::from(count)
                    * idf
                    * (tf * (k1 + 1.0) / (tf + k1 * (1.0 - b + b * len / avgdl)));
                *scores.entry(*key).or_default() += s;
            }
        }
    }
    let by_key: HashMap<DocKey, &Put> = docs.iter().map(|(k, p)| (*k, p)).collect();
    let mut out: Vec<(DocKey, f64)> = scores
        .into_iter()
        .filter(|(k, _)| is_live(shard, *k, by_key[k]))
        .collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    out
}

fn filter_values(put: &Put, field: u16) -> Vec<FilterValue> {
    values(put, field)
        .into_iter()
        .filter_map(|v| match v {
            Value::Bool(b) => Some(FilterValue::Bool(b)),
            Value::Text(t) => Some(FilterValue::Text(t)),
            Value::Integer(i) => i64::try_from(i128::from(i)).ok().map(FilterValue::Int),
            Value::Float(f) if !f.is_nan() => Some(FilterValue::Float(f)),
            _ => None,
        })
        .collect()
}

fn number(v: &FilterValue) -> Option<Number> {
    match *v {
        FilterValue::Int(i) => Some(Number::Int(i)),
        FilterValue::Float(f) => Some(Number::Float(f)),
        _ => None,
    }
}

fn in_bounds(n: Number, lower: Bound<Number>, upper: Bound<Number>) -> bool {
    use std::cmp::Ordering::*;
    let lo = match lower {
        Bound::Unbounded => true,
        Bound::Included(x) => matches!(n.cmp_exact(x), Some(Greater | Equal)),
        Bound::Excluded(x) => n.cmp_exact(x) == Some(Greater),
    };
    let hi = match upper {
        Bound::Unbounded => true,
        Bound::Included(x) => matches!(n.cmp_exact(x), Some(Less | Equal)),
        Bound::Excluded(x) => n.cmp_exact(x) == Some(Less),
    };
    lo && hi
}

fn equals(a: &FilterValue, b: &FilterValue) -> bool {
    match (number(a), number(b)) {
        (Some(x), Some(y)) => x.cmp_exact(y) == Some(std::cmp::Ordering::Equal),
        (None, None) => a == b,
        _ => false,
    }
}

/// Whether `put` matches `f`, evaluated directly on its payload.
pub fn matches(f: &Filter, put: &Put) -> bool {
    match f {
        Filter::And(fs) => fs.iter().all(|f| matches(f, put)),
        Filter::Or(fs) => fs.iter().any(|f| matches(f, put)),
        Filter::Not(f) => !matches(f, put),
        Filter::Eq { field_id, value } => filter_values(put, *field_id)
            .iter()
            .any(|v| equals(v, value)),
        Filter::In { field_id, values } => {
            let held = filter_values(put, *field_id);
            values.iter().any(|w| held.iter().any(|v| equals(v, w)))
        }
        Filter::Range {
            field_id,
            lower,
            upper,
        } => filter_values(put, *field_id)
            .iter()
            .filter_map(number)
            .any(|n| in_bounds(n, *lower, *upper)),
    }
}

/// Every live indexed document matching `f`, in DocKey order.
pub fn filter_reference(shard: &Shard, f: Option<&Filter>) -> Vec<DocKey> {
    indexed(shard)
        .into_iter()
        .filter(|(k, p)| f.is_none_or(|f| matches(f, p)) && is_live(shard, *k, p))
        .map(|(k, _)| k)
        .collect()
}

/// Same documents in the same order, scores equal to the reference within float rounding.
pub fn assert_matches_reference(
    got: &[thoth_engine::search::Hit],
    want: &[(DocKey, f64)],
    what: &str,
) {
    assert_eq!(got.len(), want.len(), "{what}: {got:?} vs {want:?}");
    for (g, (k, s)) in got.iter().zip(want) {
        assert!(
            (g.score - s).abs() <= 1e-9 * s.abs().max(1.0),
            "{what}: {} scored {} not {s}",
            g.doc_key.put_seq,
            g.score
        );
        if g.doc_key != *k {
            // Only a rounding-level tie may swap two documents.
            let theirs = want
                .iter()
                .find(|(w, _)| *w == g.doc_key)
                .expect("same set")
                .1;
            assert!(
                (theirs - s).abs() <= 1e-9 * s.abs().max(1.0),
                "{what}: order"
            );
        }
    }
}

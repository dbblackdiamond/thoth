//! BM25 and filter indexes (ADR-0003), and `search(Query)` over a pinned manifest.
//!
//! Two Index definition kinds build on every Segment through the [`SegmentIndexBuilder`] hook:
//! a text definition (BM25 postings in blocks with block-max scores, and a paged fst lexicon)
//! and a filter definition (Roaring equality bitmaps of text and bool values, and sorted
//! numeric docvalues). A [`Searcher`] runs a [`Query`] over the Segments of the manifest it
//! pins: each clause yields a ranked list of DocKeys with scores (today the BM25 clause, or the
//! filter alone), which is the seam a vector clause and rank fusion plug into.
//!
//! Scoring is Tantivy's multi-field model: per field BM25, summed with per-field boosts. IDF
//! and the average field length come from the pinned Segments' footers, so a score depends on
//! the manifest, never on which Segment holds the document. Results carry the freshness of the
//! manifest they read.
//!
//! Visibility: a document counts only while the PK directory names its DocKey, checked for
//! each document that would enter the top k in the [`SearchView`]'s PK snapshot, taken with
//! its manifest pin. Visibility generations (ds2.8) replace the check.
mod analyzer;
mod build;
mod codec;
mod exec;
mod read;

pub use analyzer::{Analyzer, AnalyzerConfig, Language, ENGLISH_STOP_WORDS};
pub use codec::{decode_filter, encode_filter};

pub mod metric_names {
    /// Runs index builds spilled to disk because their entries reached half the build's memory
    /// (counter).
    pub const INDEX_SPILL_RUNS: &str = "thoth_index_spill_runs_total";
    /// The largest heap one index build held, buffers included (gauge, bytes).
    pub const INDEX_BUILD_PEAK_BYTES: &str = "thoth_index_build_peak_bytes";
}
pub use thoth_format::Number;

use crate::config::{EngineConfig, Pool, TextIndexConfig};
use crate::derived::{DerivedError, DerivedFiles, RowsetReader, SegmentIndexBuilder};
use crate::fs::FsError;
use crate::log::cache::Lru;
use crate::log::{LogError, SearchView, Shard, Shared};
use crate::telemetry::POOL_BYTES;
use crate::vector::{VectorError, VectorIndex};
use ciborium::Value;
use read::Cached;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use thoth_format::limits::MAX_TERM_BYTES;
use thoth_format::{decode_payload, DocKey, FileHeader, FormatError, Put};

/// One indexable interpretation of one payload field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDefinition {
    pub field_id: u16,
    pub kind: IndexKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IndexKind {
    /// BM25 over the field's text (a string, or an array of strings).
    Text(AnalyzerConfig),
    /// Equality on text and bool values, ranges and equality on numbers.
    Filter,
}

impl IndexDefinition {
    pub fn text(field_id: u16, analyzer: AnalyzerConfig) -> Self {
        Self {
            field_id,
            kind: IndexKind::Text(analyzer),
        }
    }

    pub fn filter(field_id: u16) -> Self {
        Self {
            field_id,
            kind: IndexKind::Filter,
        }
    }

    /// Hash of everything that changes what the definition indexes: field, kind, Analyzer.
    pub fn definition_hash(&self) -> [u8; 32] {
        let mut b = b"thoth.index-definition.v1".to_vec();
        b.extend_from_slice(&self.field_id.to_le_bytes());
        match &self.kind {
            IndexKind::Text(a) => {
                b.push(1);
                a.encode(&mut b);
            }
            IndexKind::Filter => b.push(2),
        }
        *blake3::hash(&b).as_bytes()
    }

    /// The id Segments and the manifest know the definition by.
    pub fn definition_id(&self) -> u64 {
        u64::from_le_bytes(self.definition_hash()[..8].try_into().unwrap())
    }
}

/// A search request over one Shard.
#[derive(Debug, Clone, Default)]
pub struct Query {
    /// The BM25 clause; without it or a vector clause, the filter's matches come back in
    /// DocKey order, score 0.
    pub text: Option<TextQuery>,
    /// The nearest-neighbour clause. With it, every ranked clause's top `top_k` is fused by
    /// reciprocal rank (`search.rrf_k`), and hits carry RRF scores.
    pub vector: Option<VectorQuery>,
    /// Restricts every clause; `None` matches everything.
    pub filter: Option<Filter>,
    pub top_k: usize,
}

/// Nearest neighbours of `vector` in one vector Index definition.
#[derive(Clone)]
pub struct VectorQuery {
    pub index: VectorIndex,
    pub vector: Vec<f32>,
}

impl std::fmt::Debug for VectorQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorQuery")
            .field("dims", &self.vector.len())
            .finish()
    }
}

/// Query text scored over several fields: the sum of each field's BM25 times its boost.
#[derive(Debug, Clone, PartialEq)]
pub struct TextQuery {
    pub text: String,
    pub fields: Vec<FieldBoost>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FieldBoost {
    pub field_id: u16,
    /// Finite and positive.
    pub boost: f64,
}

/// The filter AST. A field matches a value when it holds it, or holds an array with it.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
    /// Text and bools compare exactly; numbers compare numerically, integers with floats.
    Eq {
        field_id: u16,
        value: FilterValue,
    },
    In {
        field_id: u16,
        values: Vec<FilterValue>,
    },
    /// Numbers only. A NaN bound matches nothing.
    Range {
        field_id: u16,
        lower: Bound<Number>,
        upper: Bound<Number>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum FilterValue {
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Results {
    /// Best first: score descending, then DocKey ascending.
    pub hits: Vec<Hit>,
    pub freshness: Freshness,
    /// Fewer than `top_k` hits although more may exist: the vector clause's candidates ran
    /// out within `text_index.vector_candidate_expansion` with lists unprobed or candidates
    /// excluded. Never set for BM25 and filters, which visit every candidate.
    pub incomplete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Hit {
    pub doc_key: DocKey,
    pub score: f64,
}

/// What a result covers: the Segments of `manifest_id` index Seqs through `indexed_seq`, while
/// the Shard had committed through `committed_seq`. Later Seqs are not searched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Freshness {
    pub manifest_id: u64,
    pub indexed_seq: u64,
    pub committed_seq: u64,
    /// The visibility generation excludes what mutations through this Seq killed; later
    /// kills show until the visibility worker consumes them (or with a latest-exclusions view).
    pub visibility_seq: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Vector(#[from] VectorError),
    #[error(transparent)]
    Derived(#[from] DerivedError),
    #[error("{path}: {error}")]
    Corrupt { path: PathBuf, error: FormatError },
    #[error("field {field_id} has no {kind} index definition")]
    NotIndexed { field_id: u16, kind: &'static str },
    /// The Segment was built before the definition was registered (backfill is ds2.9).
    #[error("index definition {definition_id} does not cover Segment {segment_id}")]
    NotCovered { definition_id: u64, segment_id: u64 },
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    #[error("invalid index definitions: {0}")]
    InvalidDefinitions(String),
    #[error("the Shard is closed")]
    Closed,
}

struct Definition {
    id: u64,
    def: IndexDefinition,
    analyzer: Option<Arc<Analyzer>>,
}

/// Runs queries over one Shard's Segments with a fixed set of Index definitions, and provides
/// the builders that index new Segments with them. Holds the Shard weakly.
pub struct Searcher {
    shared: Weak<Shared>,
    files: DerivedFiles,
    /// The identity every index file's header carries; `first_seq` is set per Segment.
    header: FileHeader,
    config: TextIndexConfig,
    rrf_k: u32,
    definitions: Vec<Definition>,
    /// Lexicon directories and pages: `memory.lexicon_cache_bytes`.
    cache: Lru<(String, u32), Cached>,
    /// Open, verified Rowsets of the latest manifest a search pinned.
    rowsets: Mutex<HashMap<u64, Arc<RowsetReader>>>,
    build_metrics: Arc<build::BuildMetrics>,
}

impl Searcher {
    /// At most one text and one filter definition per field. Metric handles bind to the
    /// recorder in scope here.
    pub fn new(
        shard: &Shard,
        definitions: Vec<IndexDefinition>,
        config: &EngineConfig,
    ) -> Result<Self, SearchError> {
        let mut defs: Vec<Definition> = Vec::new();
        for def in definitions {
            let clash = defs.iter().any(|d| {
                d.def.field_id == def.field_id
                    && std::mem::discriminant(&d.def.kind) == std::mem::discriminant(&def.kind)
            });
            if clash {
                return Err(SearchError::InvalidDefinitions(format!(
                    "two definitions of one kind on field {}",
                    def.field_id
                )));
            }
            let analyzer = match &def.kind {
                IndexKind::Text(a) => Some(Arc::new(Analyzer::new(a))),
                IndexKind::Filter => None,
            };
            defs.push(Definition {
                id: def.definition_id(),
                def,
                analyzer,
            });
        }
        let pin = shard.pin();
        let m = pin.manifest();
        Ok(Self {
            shared: Arc::downgrade(shard.shared()),
            files: shard.derived_files(),
            header: FileHeader {
                tenant_id: m.tenant_id,
                collection_id: m.collection_id,
                origin_shard_id: m.shard_id,
                pack_id: 0,
                first_seq: 0,
                block_codec: 0,
            },
            config: config.text_index.clone(),
            rrf_k: config.search.rrf_k,
            definitions: defs,
            cache: Lru::new(
                config.memory.lexicon_cache_bytes,
                ::metrics::gauge!(POOL_BYTES, "pool" => Pool::LexiconCache.name()),
            ),
            rowsets: Mutex::default(),
            build_metrics: Arc::new(build::BuildMetrics::new()),
        })
    }

    /// The builders to hand the Shard's `Deriver`, one per definition.
    pub fn builders(&self) -> Vec<Arc<dyn SegmentIndexBuilder>> {
        self.definitions
            .iter()
            .map(|d| {
                build::builder(
                    d.id,
                    &d.def,
                    d.analyzer.clone(),
                    self.header,
                    &self.config,
                    &self.files,
                    &self.build_metrics,
                )
            })
            .collect()
    }

    /// The filter definitions `f` reads, by id.
    pub(crate) fn filter_definitions(&self, f: &Filter) -> Result<Vec<u64>, SearchError> {
        let mut ids = Vec::new();
        let mut stack = vec![f];
        while let Some(f) = stack.pop() {
            match f {
                Filter::And(fs) | Filter::Or(fs) => stack.extend(fs),
                Filter::Not(f) => stack.push(f),
                Filter::Eq { field_id, .. }
                | Filter::In { field_id, .. }
                | Filter::Range { field_id, .. } => ids.push(self.definition(*field_id, false)?.id),
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    fn definition(&self, field_id: u16, text: bool) -> Result<&Definition, SearchError> {
        self.definitions
            .iter()
            .find(|d| {
                d.def.field_id == field_id && matches!(d.def.kind, IndexKind::Text(_)) == text
            })
            .ok_or(SearchError::NotIndexed {
                field_id,
                kind: if text { "text" } else { "filter" },
            })
    }

    /// Runs `query` over the Segments `view` pins, checking liveness in its PK snapshot. Every
    /// clause of one query shares one view (`Shard::search_view`).
    pub fn search(&self, view: &SearchView, query: &Query) -> Result<Results, SearchError> {
        self.run(view, query, true)
    }

    /// The same search without WAND's pruning: every matching document is scored. For tests
    /// comparing against block-max WAND.
    #[doc(hidden)]
    pub fn search_exhaustive(
        &self,
        view: &SearchView,
        query: &Query,
    ) -> Result<Results, SearchError> {
        self.run(view, query, false)
    }
}

/// The values a Put holds in `field`: its value, or each element of a top-level array. A field
/// twice in one payload, or a payload that is not a CBOR map, holds nothing (as Projections do).
pub(crate) fn field_values(put: &Put, field: u16) -> Vec<Value> {
    let Ok(entries) = decode_payload(&put.payload) else {
        return Vec::new();
    };
    let mut found = entries.into_iter().filter(|(f, _)| *f == field);
    match (found.next(), found.next()) {
        (Some((_, Value::Array(items))), None) => items,
        (Some((_, v)), None) => vec![v],
        _ => Vec::new(),
    }
}

/// The equality-lexicon key of a text or bool value. Text that would not fit a lexicon key is
/// keyed by its BLAKE3 hash.
pub(crate) fn equality_key(v: &FilterValue) -> Option<Vec<u8>> {
    match v {
        FilterValue::Bool(b) => Some(vec![1, *b as u8]),
        FilterValue::Text(t) if t.len() < MAX_TERM_BYTES => {
            Some([&[2u8][..], t.as_bytes()].concat())
        }
        FilterValue::Text(t) => Some([&[3u8][..], blake3::hash(t.as_bytes()).as_bytes()].concat()),
        FilterValue::Int(_) | FilterValue::Float(_) => None,
    }
}

/// A payload value as a filter sees it: integers within i64, floats but NaN (`-0.0` as `0.0`),
/// bools and text. Anything else is not indexed and never matches.
pub(crate) fn filter_value(v: &Value) -> Option<FilterValue> {
    match v {
        Value::Bool(b) => Some(FilterValue::Bool(*b)),
        Value::Text(t) => Some(FilterValue::Text(t.clone())),
        Value::Integer(i) => i64::try_from(i128::from(*i)).ok().map(FilterValue::Int),
        Value::Float(f) if f.is_nan() => None,
        Value::Float(f) => Some(FilterValue::Float(if *f == 0.0 { 0.0 } else { *f })),
        _ => None,
    }
}

/// Whether `put` matches `f`, evaluated on its payload with the filter indexes' semantics: what
/// a Delete job resolves where no filter index covers.
pub(crate) fn put_matches(f: &Filter, put: &Put) -> bool {
    fn equal(a: &FilterValue, b: &FilterValue) -> bool {
        let num = |v: &FilterValue| match *v {
            FilterValue::Int(i) => Some(Number::Int(i)),
            FilterValue::Float(f) => Some(Number::Float(f)),
            _ => None,
        };
        match (num(a), num(b)) {
            (Some(x), Some(y)) => x.cmp_exact(y) == Some(std::cmp::Ordering::Equal),
            (None, None) => a == b,
            _ => false,
        }
    }
    fn inside(n: Number, lower: Bound<Number>, upper: Bound<Number>) -> bool {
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
    let held = |field: u16| -> Vec<FilterValue> {
        field_values(put, field)
            .iter()
            .filter_map(filter_value)
            .collect()
    };
    match f {
        Filter::And(fs) => fs.iter().all(|f| put_matches(f, put)),
        Filter::Or(fs) => fs.iter().any(|f| put_matches(f, put)),
        Filter::Not(f) => !put_matches(f, put),
        Filter::Eq { field_id, value } => held(*field_id).iter().any(|v| equal(v, value)),
        Filter::In { field_id, values } => {
            let h = held(*field_id);
            values.iter().any(|w| h.iter().any(|v| equal(v, w)))
        }
        Filter::Range {
            field_id,
            lower,
            upper,
        } => held(*field_id).iter().any(|v| match *v {
            FilterValue::Int(i) => inside(Number::Int(i), *lower, *upper),
            FilterValue::Float(x) => inside(Number::Float(x), *lower, *upper),
            _ => false,
        }),
    }
}

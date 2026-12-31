//! BM25 and filter indexes (ADR-0003), and `search(Query)` over a pinned manifest.
//!
//! Two Index definition kinds build on every Segment through the [`SegmentIndexBuilder`] hook:
//! a text definition (BM25 postings in blocks with block-max scores, and a paged lexicon)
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
//! Visibility: a candidate counts unless the pinned Visibility generation (ds2.8) excludes it,
//! the [`SearchView`]'s exclusions. A Revision killed by a mutation the visibility worker has
//! not consumed yet still shows, and the Put that replaced it does not yet. Only a view from `Shard::search_view_latest` also checks each
//! candidate against the PK snapshot taken with the pin; the Server does not use one.
//!
//! Definitions come from the schema of the manifest a search pins ([`crate::schema`]): per
//! field and kind its Active definition, so a replacement serves only once complete. A field
//! whose only definitions are still backfilling is `IndexNotReady`, unless the search allows
//! partial results ([`Searcher::search_partial`]): then it reads the newest of them on the
//! Segments it covers and skips the others. A query that names the definitions activated
//! across Shards ([`Query::active`], ds2.42) reads only those: the outside signal decides,
//! and a field without one is `IndexNotReady` whatever this Shard has built.
mod analyzer;
pub(crate) mod build;
mod codec;
mod exec;
mod read;

#[cfg(test)]
pub(crate) use read::Cached;
pub(crate) use read::LexiconCache;

pub use analyzer::{Analyzer, AnalyzerConfig, Language, ENGLISH_STOP_WORDS};
pub use codec::{decode_filter, encode_filter};

pub mod metric_names {
    /// Runs index builds spilled to disk because their entries reached half the build's memory
    /// (counter).
    pub const INDEX_SPILL_RUNS: &str = "thoth_index_spill_runs_total";
    /// Passes index build finishes made merging groups of their spill runs into fewer, larger
    /// ones, because one pass's read pieces would outgrow the build's memory (counter).
    pub const INDEX_MERGE_PASSES: &str = "thoth_index_merge_passes_total";
    /// The largest heap one index build held, buffers included (gauge, bytes).
    pub const INDEX_BUILD_PEAK_BYTES: &str = "thoth_index_build_peak_bytes";
    /// Postings blocks in the BM25 clauses' terms on the Segments searched (counter). With
    /// [`TEXT_BLOCKS_DECODED`], what block-max WAND skipped; counted once per clause run, on
    /// the searching thread's recorder.
    pub const TEXT_BLOCKS: &str = "thoth_text_postings_blocks_total";
    /// Postings blocks the BM25 clauses decoded (counter).
    pub const TEXT_BLOCKS_DECODED: &str = "thoth_text_postings_blocks_decoded_total";
    /// Documents the BM25 clauses scored in full (counter).
    pub const TEXT_DOCS_SCORED: &str = "thoth_text_docs_scored_total";
    /// Search clauses run, labelled `clause` (`text` or `vector`; a hybrid search runs one of
    /// each) (counter). The clause counters count once per clause run, on the searching
    /// thread's recorder, wherever the clause ran.
    pub const CLAUSES: &str = "thoth_search_clauses_total";
    /// Their wall time, µs by `clause` (counter).
    pub const CLAUSE_WALL_MICROS: &str = "thoth_search_clause_wall_micros_total";
    /// Their CPU time, µs by `clause` (counter): of the thread that ran the clause and the
    /// rerank readers that helped it, from each thread's CPU clock (0 where the platform has
    /// none).
    pub const CLAUSE_CPU_MICROS: &str = "thoth_search_clause_cpu_micros_total";
    /// `(Segment, list)` pairs the vector clauses probed (counter).
    pub const VECTOR_LISTS_PROBED: &str = "thoth_vector_lists_probed_total";
    /// PQ codes the vector clauses scored (counter).
    pub const VECTOR_CODES_SCORED: &str = "thoth_vector_codes_scored_total";
    /// Approximate candidates the vector clauses reranked (counter).
    pub const VECTOR_RERANK_CANDIDATES: &str = "thoth_vector_rerank_candidates_total";
    /// Pack bytes the reranks read from files: frames, or blocks where a frame cannot be read
    /// alone; block cache hits read none (counter).
    pub const VECTOR_RERANK_BYTES: &str = "thoth_vector_rerank_pack_bytes_total";
    /// Probe shares scored, labelled `by` `caller` (the searching thread) or `reader` (counter).
    pub const VECTOR_SHARES: &str = "thoth_vector_probe_shares_total";
    /// Wall µs the searches spent taking exclusion runs, loads and waits for another thread's
    /// load included, summed over the threads that worked for them (counter;
    /// [`super::SearchTimings::exclusion_runs`]).
    pub const EXCLUSION_RUN_MICROS: &str = "thoth_search_exclusion_run_micros_total";
    /// Candidates a MaxSim rescore dropped as malformed: rows or dims its definition would
    /// refuse, a value that is not finite, or only zero rows under cosine (counter).
    pub const RESCORE_SKIPPED: &str = "thoth_search_rescore_skipped_total";
}
pub use thoth_format::Number;

use crate::config::{EngineConfig, TextIndexConfig};
use crate::derived::{DerivedError, DerivedFiles, RowsetReader, SegmentIndexBuilder};
use crate::fs::FsError;
use crate::log::read::Caches;
use crate::log::{LogError, SearchView, Shard, Shared};
use crate::manifest::Manifest;
use crate::schema::{SchemaChange, SchemaIndex};
use crate::vector::{VectorError, VectorIndex};
use ciborium::Value;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use thoth_format::limits::MAX_TERM_BYTES;
use thoth_format::{field_items, DocKey, FileHeader, FormatError, Put};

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
    /// Nearest neighbours of the field's inline vectors of `dims` values by `metric`. Its
    /// builder is a [`VectorIndex`]; a registered one also bounds what ingest accepts.
    Vector {
        dims: u32,
        #[serde(with = "metric_id")]
        metric: thoth_format::Metric,
    },
    /// Token vectors: each Put holds 1..=`max_vectors` rows of `dims` values in the field
    /// (ADR-0013), stored as `encoding` (the inline vector's element byte, f16 only). No
    /// first-stage index: no builder, no Segment files, Active once registered.
    MultiVector {
        dims: u32,
        #[serde(with = "metric_id")]
        metric: thoth_format::Metric,
        max_vectors: u32,
        encoding: u8,
    },
}

impl IndexKind {
    /// What ingest accepts for a vector kind: dims and the rows range.
    pub(crate) fn vector_shape(&self) -> Option<(u32, std::ops::RangeInclusive<u32>)> {
        match *self {
            IndexKind::Vector { dims, .. } => Some((dims, 1..=1)),
            IndexKind::MultiVector {
                dims, max_vectors, ..
            } => Some((dims, 1..=max_vectors)),
            IndexKind::Text(_) | IndexKind::Filter => None,
        }
    }
}

/// A Metric by its format id, so the manifest names it as Codebooks do.
mod metric_id {
    use serde::{Deserialize, Deserializer, Serializer};
    use thoth_format::Metric;

    pub fn serialize<S: Serializer>(m: &Metric, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u8(m.id())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Metric, D::Error> {
        let id = u8::deserialize(d)?;
        Metric::from_id(id).ok_or_else(|| serde::de::Error::custom(format!("metric id {id}")))
    }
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

    pub fn vector(field_id: u16, dims: u32, metric: thoth_format::Metric) -> Self {
        Self {
            field_id,
            kind: IndexKind::Vector { dims, metric },
        }
    }

    /// Token vectors of `dims` values, at most `max_vectors` rows a Put, stored as f16.
    pub fn multi_vector(
        field_id: u16,
        dims: u32,
        metric: thoth_format::Metric,
        max_vectors: u32,
    ) -> Self {
        Self {
            field_id,
            kind: IndexKind::MultiVector {
                dims,
                metric,
                max_vectors,
                encoding: thoth_format::ELEMENT_F16,
            },
        }
    }

    /// Hash of everything that changes what the definition indexes: field, kind, Analyzer,
    /// dimensions, metric, and a multi-vector one's row limit and encoding.
    pub fn definition_hash(&self) -> [u8; 32] {
        let mut b = b"thoth.index-definition.v1".to_vec();
        b.extend_from_slice(&self.field_id.to_le_bytes());
        match &self.kind {
            IndexKind::Text(a) => {
                b.push(1);
                a.encode(&mut b);
            }
            IndexKind::Filter => b.push(2),
            IndexKind::Vector { dims, metric } => {
                b.push(3);
                b.extend_from_slice(&dims.to_le_bytes());
                b.push(metric.id());
            }
            IndexKind::MultiVector {
                dims,
                metric,
                max_vectors,
                encoding,
            } => {
                b.push(4);
                b.extend_from_slice(&dims.to_le_bytes());
                b.push(metric.id());
                b.extend_from_slice(&max_vectors.to_le_bytes());
                b.push(*encoding);
            }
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
    /// The nearest-neighbour clause. With it, every ranked clause's top window is fused by
    /// reciprocal rank (`search.rrf_k`) into the window, and hits carry RRF scores.
    pub vector: Option<VectorQuery>,
    /// Restricts every clause; `None` matches everything.
    pub filter: Option<Filter>,
    /// Rescores the fused candidates (ADR-0013). The clauses yield a window of candidates:
    /// `top_k` without a rescore, its `window` with one. The best `top_k` are returned.
    pub rescore: Option<Rescore>,
    pub top_k: usize,
    /// The definitions a caller activated across Shards (ds2.42): a text or filter clause
    /// reads its field's definition among these, `IndexNotReady` if it has none or this Shard
    /// does not cover it yet. `None`: the Shard's own Active one.
    pub active: Option<Vec<u64>>,
}

/// A rescore stage over the fused candidates (ADR-0013 item 4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Rescore {
    /// Exact late interaction (ColBERT's MaxSim) of the query's token rows against each
    /// candidate's rows of a multi-vector field, read through rerank's frame reads
    /// ([`SearchView::read_rows`]) on the rerank readers (thoth-ng-nre.7).
    ///
    /// A candidate scores the sum over the query rows of each one's best similarity among
    /// its rows, by the definition's metric, higher better: the largest inner product for
    /// `InnerProduct`; the largest cosine for `Cosine` (ColBERT's normalized vectors: their
    /// dot product); the nearest row for `L2`, scoring minus its squared distance. A
    /// candidate without the field's rows is dropped, as it has no such score (one
    /// [`ScoreKind`] per search): a Put without the field, one of rows or dims the definition
    /// would refuse, or with a value that is not finite (counted,
    /// [`metric_names::RESCORE_SKIPPED`]). A zero row matches nothing under `Cosine` (it has no
    /// direction); a document of zero rows only is skipped. So fewer than `top_k` may return.
    MaxSim {
        /// A live `IndexKind::MultiVector` definition of the pinned schema.
        definition: IndexDefinition,
        /// Rows of the definition's dims, row-major: 1..=`MAX_VECTOR_ROWS` rows, finite, none
        /// zero under `Cosine`.
        query_vectors: Vec<f32>,
        /// Fused candidates it scores: at least `top_k`, at most `text_index.max_top_k`.
        window: usize,
    },
}

/// Nearest neighbours of `vector` in one vector Index definition.
#[derive(Clone)]
pub struct VectorQuery {
    pub index: VectorIndex,
    pub vector: Vec<f32>,
    /// Lists probed, as given, in place of `vector.nprobe` scaled to the clause's window
    /// (thoth-ng-iji2); each Codebook caps it at its list count, and a filter widens it as it
    /// does the default. `None` for the default.
    pub nprobe: Option<u32>,
}

impl std::fmt::Debug for VectorQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorQuery")
            .field("dims", &self.vector.len())
            .field("nprobe", &self.nprobe)
            .finish()
    }
}

/// Query text scored over several fields: the sum of each field's BM25 times its boost.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TextQuery {
    pub text: String,
    pub fields: Vec<FieldBoost>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FieldBoost {
    pub field_id: u16,
    /// Finite and positive.
    pub boost: f64,
}

/// The filter AST. A field matches a value when it holds it, or holds an array with it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Hits may be missing: the vector clause came back short of its window with lists left
    /// unprobed within `text_index.vector_candidate_expansion` and, under a filter, more
    /// unseen matches with a vector than `vector.exact_filter_max_docs`
    /// ([`crate::vector::VectorHits::incomplete`]), even where BM25 filled `top_k` in a
    /// hybrid query; or a partial search skipped Segments a backfilling definition does not
    /// cover yet ([`Searcher::search_partial`]). Otherwise never set for BM25 and filters,
    /// which visit every candidate.
    pub incomplete: bool,
    pub timings: SearchTimings,
}

/// Each clause's list before fusion ([`Searcher::search_clauses`]), with its native score, so
/// lists of several Shards can be merged by score and fused once with [`crate::hybrid::rrf`].
/// A list holds at most the clause window: `top_k`, or a rescore's window (the rescore is the
/// caller's to apply, after fusion).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClauseLists {
    /// With a text clause: `(DocKey, BM25 score)`, higher is better; best first, ties by
    /// DocKey. Alone, it is what [`Searcher::search`] returns.
    pub text: Option<Vec<(DocKey, f64)>>,
    /// With a vector clause: `(DocKey, distance)` by the definition's metric, lower is better;
    /// nearest first, ties by DocKey ([`crate::vector::VectorHits::hits`]): the list fusion
    /// reads, after rerank. From [`Searcher::search_clauses_unreranked`], only the exact hits.
    pub vector: Option<Vec<(DocKey, f32)>>,
    /// From [`Searcher::search_clauses_unreranked`]: the vector clause's approximate
    /// candidates, at most the window times `vector.rerank_factor`, nearest first by code
    /// distance, ties by DocKey ([`crate::vector::VectorHits::candidates`]). Empty otherwise.
    pub vector_candidates: Vec<(DocKey, f32)>,
    /// Without a ranked clause: the filter's first live matches (every live document without
    /// a filter), in DocKey order, unscored.
    pub unscored: Option<Vec<DocKey>>,
    pub freshness: Freshness,
    /// As [`Results::incomplete`].
    pub incomplete: bool,
    #[serde(default)]
    pub timings: SearchTimings,
}

/// The text clause's pruning threshold shared by the Shards of one search
/// ([`Searcher::search_clauses`]), clones sharing it (thoth-ng-s2ev.3): each Shard's text
/// clause prunes against the higher of its own heap's threshold and this one, and raises this
/// one to its own as its heap fills. A Shard's full heap holds a window of hits at least its
/// worst score, so no hit below that worst can be in the window the caller merges from the
/// Shards' lists, by score then DocKey as one heap would: pruning against it changes no
/// merged window. Ties keep today's results: the threshold is the heap's worst less 1e-12 of
/// it (B4). BM25 statistics are per Shard; this compares the Shards' scores as that merge
/// does.
#[derive(Debug, Clone)]
pub struct TextBound(std::sync::Arc<std::sync::atomic::AtomicU64>);

impl TextBound {
    pub fn new() -> Self {
        Self(std::sync::Arc::new(ordered(f64::NEG_INFINITY).into()))
    }

    /// Relaxed, as the in-Shard threshold: a stale one is only lower, so prunes less, and
    /// nothing else is read through it.
    fn get(&self) -> f64 {
        let k = self.0.load(std::sync::atomic::Ordering::Relaxed);
        f64::from_bits(if k >> 63 == 1 { k ^ (1 << 63) } else { !k })
    }

    fn raise(&self, threshold: f64) {
        // Loaded first: once the heaps settle, most raises are no-ops and need no write.
        if threshold > self.get() {
            (self.0).fetch_max(ordered(threshold), std::sync::atomic::Ordering::Relaxed);
        }
    }
}

impl Default for TextBound {
    fn default() -> Self {
        Self::new()
    }
}

/// `x`'s bits, as unsigned integers ordered as [`f64::total_cmp`] orders the floats.
fn ordered(x: f64) -> u64 {
    let b = x.to_bits();
    if b >> 63 == 0 {
        b | (1 << 63)
    } else {
        !b
    }
}

/// Where one search's time went (thoth-ng-o1qu.6). In a hybrid search the clauses overlap.
/// Any two compare equal, so two searches' [`Results`] compare by their answers. A search's
/// round answers them to the Node that coordinates it, which reads one a release changed the
/// timings of, their members missing taken as zero (clustering design section 13.5).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SearchTimings {
    /// The search's whole run in the engine, its turn wait included.
    pub total: std::time::Duration,
    pub turn_wait: std::time::Duration,
    /// Opening the pinned Segments' Rowsets and evaluating the filter.
    pub filter: std::time::Duration,
    pub text: std::time::Duration,
    pub vector: std::time::Duration,
    /// Taking the visibility generation's exclusion runs, a load (or a wait for another
    /// thread's) on a cache miss, summed over the threads that worked for the search.
    pub exclusion_runs: std::time::Duration,
}

impl PartialEq for SearchTimings {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Hit {
    pub doc_key: DocKey,
    pub score: f64,
    /// What `score` is: one kind for every hit of one search.
    pub kind: ScoreKind,
}

/// What a [`Hit`]'s score is. Higher is better for each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScoreKind {
    /// No ranked clause: the filter's matches in DocKey order, score 0.
    Unscored,
    /// The text clause alone: BM25 summed over its fields (INVARIANTS B3).
    Bm25,
    /// A vector clause, alone or with text: reciprocal rank fusion (H1).
    Rrf,
    /// A MaxSim rescore of the fused window ([`Rescore::MaxSim`]): estimated, as its
    /// candidates came from approximate clauses (ADR-0013).
    MaxSim,
}

/// What a result covers: the Puts of `manifest_id` through `indexed_seq`, which its Segments
/// index and its visibility generation has consumed, while the Shard had committed through
/// `committed_seq`. Later Seqs are not searched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    /// The field's definition is still backfilling: no complete answer yet.
    #[error("index definition {definition_id} of field {field_id} is not ready")]
    IndexNotReady { field_id: u16, definition_id: u64 },
    /// A Segment's entry for the definition lacks a file it should have.
    #[error("index definition {definition_id} does not cover Segment {segment_id}")]
    NotCovered { definition_id: u64, segment_id: u64 },
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    /// A valid query asks for what is not implemented yet.
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("invalid index definitions: {0}")]
    InvalidDefinitions(String),
    #[error(transparent)]
    Schema(#[from] crate::schema::SchemaError),
    #[error("the Shard is closed")]
    Closed,
}

struct Definition {
    id: u64,
    def: IndexDefinition,
    analyzer: Option<Arc<Analyzer>>,
}

/// Runs queries over one Shard's Segments with the text and filter definitions of the pinned
/// manifest's schema. Holds the Shard weakly.
pub struct Searcher {
    shared: Weak<Shared>,
    files: DerivedFiles,
    /// The identity every index file's header carries; `first_seq` is set per Segment.
    header: FileHeader,
    config: TextIndexConfig,
    rrf_k: u32,
    /// The definitions it was made with, which it registered.
    own: Vec<Arc<Definition>>,
    /// Every definition met in a schema, with its Analyzer, by id.
    known: Mutex<HashMap<u64, Arc<Definition>>>,
    /// The Engine's caches, whose lexicon cache holds index directories and pages
    /// (`memory.lexicon_cache_bytes`), and the Shard's tag in them.
    caches: Arc<Caches>,
    tag: u64,
    /// Open, verified Rowsets of the latest manifest a search pinned.
    rowsets: Mutex<HashMap<u64, Arc<RowsetReader>>>,
    build_metrics: Arc<build::BuildMetrics>,
}

impl Definition {
    fn new(def: IndexDefinition) -> Self {
        let analyzer = match &def.kind {
            IndexKind::Text(a) => Some(Arc::new(Analyzer::new(a))),
            IndexKind::Filter | IndexKind::Vector { .. } | IndexKind::MultiVector { .. } => None,
        };
        Self {
            id: def.definition_id(),
            def,
            analyzer,
        }
    }
}

impl Searcher {
    /// Registers `definitions` in the Shard's schema ([`Shard::add_index`]) where it lacks them
    /// or retired them: at most one text and one filter definition per field, and no vector or
    /// multi-vector one. Metric handles bind to the recorder in scope here.
    ///
    /// So constructing a Searcher can change the Shard: it publishes a manifest, a new
    /// definition is backfilled, and a dropped one ([`Shard::drop_index`], or retired by
    /// [`Shard::orphan_field`]) comes back, for instance when a restarted caller still lists it.
    /// Drop a definition from the list passed here too: a Searcher reads every live definition
    /// of the schema its view pins, so one built from an empty list registers nothing and
    /// still searches them all.
    pub fn new(
        shard: &Shard,
        definitions: Vec<IndexDefinition>,
        config: &EngineConfig,
    ) -> Result<Self, SearchError> {
        let mut defs: Vec<Definition> = Vec::new();
        for def in definitions {
            if matches!(def.kind, IndexKind::Vector { .. }) {
                return Err(SearchError::InvalidDefinitions(format!(
                    "vector definition on field {}: a VectorIndex builds and searches it",
                    def.field_id
                )));
            }
            if matches!(def.kind, IndexKind::MultiVector { .. }) {
                return Err(SearchError::InvalidDefinitions(format!(
                    "multi-vector definition on field {}: nothing to build, a query's rescore reads it",
                    def.field_id
                )));
            }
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
            defs.push(Definition::new(def));
        }
        let schema = shard.schema();
        let missing: Vec<SchemaChange> = defs
            .iter()
            .filter(|d| schema.index(d.id).is_none_or(|i| i.retired))
            .map(|d| SchemaChange::AddIndex {
                definition_id: d.id,
                definition: d.def.clone(),
            })
            .collect();
        if !missing.is_empty() {
            shard.change_schema(missing)?;
        }
        let own = defs.into_iter().map(Arc::new).collect();
        Ok(Self::with(shard.shared(), own, config))
    }

    /// A Searcher of no definitions of its own: it reads whichever the pinned manifest's
    /// schema holds. The Shard's own visibility worker resolves Delete jobs through one.
    pub(crate) fn of_schema(shared: &Arc<Shared>, config: &EngineConfig) -> Self {
        Self::with(shared, Vec::new(), config)
    }

    fn with(shared: &Arc<Shared>, own: Vec<Arc<Definition>>, config: &EngineConfig) -> Self {
        let known = own.iter().map(|d| (d.id, Arc::clone(d))).collect();
        let pin = shared
            .manifests
            .pin()
            .expect("an open Shard has a committed manifest");
        let m = pin.manifest();
        let (caches, tag) = shared.caches();
        Self {
            shared: Arc::downgrade(shared),
            files: DerivedFiles::of(shared),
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
            own,
            known: Mutex::new(known),
            caches,
            tag,
            rowsets: Mutex::default(),
            build_metrics: Arc::new(build::BuildMetrics::new()),
        }
    }

    /// The builders of the definitions it was made with, one each. A Deriver also builds every
    /// other definition of the schema without being handed its builder.
    pub fn builders(&self) -> Vec<Arc<dyn SegmentIndexBuilder>> {
        self.own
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

    /// Whether every leaf of `f` has an Active filter definition in `m`: the indexes answer it
    /// completely.
    pub(crate) fn filter_ready(&self, m: &Manifest, f: &Filter) -> bool {
        let mut stack = vec![f];
        while let Some(f) = stack.pop() {
            match f {
                Filter::And(fs) | Filter::Or(fs) => stack.extend(fs),
                Filter::Not(f) => stack.push(f),
                Filter::Eq { field_id, .. }
                | Filter::In { field_id, .. }
                | Filter::Range { field_id, .. } => {
                    if self.definition(m, *field_id, false, false, None).is_err() {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// `m`'s definition of `field_id`'s text (or filter) index: its Active one, else with
    /// `partial` the newest one backfilling. With `active`, only one listed there.
    fn definition(
        &self,
        m: &Manifest,
        field_id: u16,
        text: bool,
        partial: bool,
        active: Option<&[u64]>,
    ) -> Result<Arc<Definition>, SearchError> {
        let candidates: Vec<&SchemaIndex> = m
            .schema
            .live()
            .filter(|i| {
                i.definition.field_id == field_id
                    && match i.definition.kind {
                        IndexKind::Text(_) => text,
                        IndexKind::Filter => !text,
                        IndexKind::Vector { .. } | IndexKind::MultiVector { .. } => false,
                    }
            })
            .collect();
        let Some(newest) = candidates.last() else {
            return Err(SearchError::NotIndexed {
                field_id,
                kind: if text { "text" } else { "filter" },
            });
        };
        let listed = |i: &&&SchemaIndex| active.is_none_or(|a| a.contains(&i.definition_id));
        let mut listed = candidates.iter().rev().filter(listed);
        let chosen = match listed.clone().find(|i| m.covers(i.definition_id)) {
            Some(active) => active,
            None if partial => listed.next().unwrap_or(newest),
            None => {
                return Err(SearchError::IndexNotReady {
                    field_id,
                    definition_id: newest.definition_id,
                })
            }
        };
        let mut known = self.known.lock().unwrap_or_else(|p| p.into_inner());
        Ok(Arc::clone(
            known
                .entry(chosen.definition_id)
                .or_insert_with(|| Arc::new(Definition::new(chosen.definition.clone()))),
        ))
    }

    /// Runs `query` over the Segments `view` pins, checking liveness in its PK snapshot. Every
    /// clause of one query shares one view (`Shard::search_view`). A field whose definition is
    /// still backfilling fails it with `IndexNotReady`.
    pub fn search(&self, view: &SearchView, query: &Query) -> Result<Results, SearchError> {
        self.run(view, query, true, false, None)
    }

    /// [`Self::search`] stopped before fusion: each clause's window with its native score.
    /// Fusing them with [`crate::hybrid::rrf`] at `search.rrf_k` is what `search` returns
    /// (a text clause alone is returned as it is). Hits are read back through the same `view`
    /// ([`SearchView::read_frames`]). With `text_bound`, the text clause prunes against the
    /// Shards' shared threshold too ([`TextBound`]): pass one per search of several Shards
    /// whose text lists are merged by score, cut at the window.
    pub fn search_clauses(
        &self,
        view: &SearchView,
        query: &Query,
        text_bound: Option<&TextBound>,
    ) -> Result<ClauseLists, SearchError> {
        self.run_clauses(view, query, true, text_bound)
    }

    /// [`Self::search_clauses`] with the vector clause's rerank left to the caller, who reranks
    /// once for several Shards: their candidates merged by code distance, comparable across a
    /// Collection's Shards as they share its Codebook (ADR-0015), the best window times
    /// `vector.rerank_factor` reranked, each through its Shard's [`Self::search_rerank`].
    /// `text_bound` as [`Self::search_clauses`] takes it.
    pub fn search_clauses_unreranked(
        &self,
        view: &SearchView,
        query: &Query,
        text_bound: Option<&TextBound>,
    ) -> Result<ClauseLists, SearchError> {
        self.run_clauses(view, query, false, text_bound)
    }

    /// The vector clause's rerank of [`Self::search_clauses_unreranked`]: `candidates`, from its
    /// `vector_candidates` through this same `view`, against their raw vectors; the nearest
    /// window of them (`top_k`, or the rescore's), nearest first, ties by DocKey. With the exact
    /// hits it returned, they are the clause's list. `query` is checked as `search` checks it.
    pub fn search_rerank(
        &self,
        view: &SearchView,
        query: &Query,
        candidates: Vec<DocKey>,
    ) -> Result<Vec<(DocKey, f32)>, SearchError> {
        self.run_rerank(view, query, candidates)
    }

    /// The rescore stage of [`Self::search`] alone, for a caller that fused several Shards'
    /// [`Self::search_clauses`] itself: `query.rescore` over `candidates`, this Shard's part
    /// of the fused window, best first, ties by DocKey, those without a score dropped
    /// ([`Rescore::MaxSim`]). `query` is checked as `search` checks it. The candidates must
    /// come from `search_clauses` through this same `view`, which checked they are current:
    /// this stage does not.
    pub fn search_rescore(
        &self,
        view: &SearchView,
        query: &Query,
        candidates: Vec<DocKey>,
    ) -> Result<Vec<Hit>, SearchError> {
        self.run_rescore(view, query, candidates)
    }

    /// The empty search: up to `top_k` random live documents of the Segments `view` pins
    /// (Seqs past `Freshness::indexed_seq` are not searched, as for any search), unscored,
    /// in an order drawn from `seed` rather than by DocKey. Every live document is equally
    /// likely, whatever its Segment; none comes twice. The same seed over the same live
    /// documents gives the same sequence, whatever Segments hold them, so one `top_k` can be
    /// paged by slicing it across seals and merges; another seed gives another. One pass over
    /// the Segments' DocKeys.
    pub fn search_random(
        &self,
        view: &SearchView,
        seed: u64,
        top_k: usize,
    ) -> Result<Results, SearchError> {
        let query = Query {
            top_k,
            ..Query::default()
        };
        self.run(view, &query, true, false, Some(seed))
    }

    /// [`Self::search`], reading a backfilling definition on the Segments it covers and
    /// skipping the Segments that lack one the query reads; the results are then marked
    /// incomplete.
    pub fn search_partial(&self, view: &SearchView, query: &Query) -> Result<Results, SearchError> {
        self.run(view, query, true, true, None)
    }

    /// The same search without WAND's pruning: every matching document is scored. For tests
    /// comparing against block-max WAND.
    #[doc(hidden)]
    pub fn search_exhaustive(
        &self,
        view: &SearchView,
        query: &Query,
    ) -> Result<Results, SearchError> {
        self.run(view, query, false, false, None)
    }
}

/// [`Searcher::search_clauses_unreranked`] of each of `parts`, a `(Searcher, view, query)` per
/// Shard of one Engine, as one search (thoth-ng-s2ev.4): under one turn on
/// `cpu.max_searching_cores` (none of its own inside one), on this thread and the free rerank
/// readers, each phase's work of every Shard dealt from one pool rather than a Shard's search at
/// a time: the text clauses' Segment ranges, largest first, and the vector clauses' `(Segment,
/// list)` pairs, nearest first, each into its own Shard's heap. Each part's lists, in their
/// order, are what its own call returns, but for the timings (`total` and `exclusion_runs` are
/// the whole search's), the clause costs, counted once for each pool, and the vector
/// candidates: the heaps of parts of one query share a bound (thoth-ng-w3bg), so a part may
/// return fewer, the best window × `vector.rerank_factor` of them all unchanged. Blocking.
pub fn search_clauses_pooled(
    parts: &[(&Searcher, &SearchView, &Query)],
    text_bound: Option<&TextBound>,
) -> Vec<Result<ClauseLists, SearchError>> {
    exec::run_pooled(parts, text_bound)
}

/// Payloads under this many bytes have their field decoded whole, in one pass: a few hundred
/// KiB of `Value`s at most. A larger one is checked, then streamed (thoth-ng-ds2.71).
const WHOLE_FIELD_BELOW: usize = 16 << 10;

/// Calls `f` with each value a Put holds in `field`, until `f` returns false: its value, or each
/// element of a top-level array. A field twice in one payload, or a payload that is not a CBOR
/// map, holds nothing (as Projections do), decided before any value. Only this field's values
/// are built (thoth-ng-ds2.69), and of a large payload one at a time (ds2.71).
pub(crate) fn field_values(put: &Put, field: u16, mut f: impl FnMut(Value) -> bool) {
    field_items(&put.payload, field, WHOLE_FIELD_BELOW, &mut f)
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
    // Whether any value the Put holds in `field` passes `pred`, read one at a time.
    let any = |field: u16, pred: &dyn Fn(&FilterValue) -> bool| {
        let mut found = false;
        field_values(put, field, |v| {
            found = filter_value(&v).is_some_and(|v| pred(&v));
            !found
        });
        found
    };
    match f {
        Filter::And(fs) => fs.iter().all(|f| put_matches(f, put)),
        Filter::Or(fs) => fs.iter().any(|f| put_matches(f, put)),
        Filter::Not(f) => !put_matches(f, put),
        Filter::Eq { field_id, value } => any(*field_id, &|v| equal(v, value)),
        Filter::In { field_id, values } => any(*field_id, &|v| values.iter().any(|w| equal(v, w))),
        Filter::Range {
            field_id,
            lower,
            upper,
        } => any(*field_id, &|v| match *v {
            FilterValue::Int(i) => inside(Number::Int(i), *lower, *upper),
            FilterValue::Float(x) => inside(Number::Float(x), *lower, *upper),
            _ => false,
        }),
    }
}

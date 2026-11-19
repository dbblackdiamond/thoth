//! The Shard host: what a serving Shard needs around it. Written from the bench's `ShardRig`
//! (`thoth-bench/src/soak.rs`), which keeps its own copy.
use crate::catalog::FieldDecl;
use crate::codec::Codec;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{DerivedWorker, Deriver, SegmentIndexBuilder};
use thoth_engine::fields::FieldDictionaryStore;
use thoth_engine::fs::Fs;
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::schema::{IndexState, SchemaChange};
use thoth_engine::search::{IndexDefinition, IndexKind, Searcher};
use thoth_engine::vector::{VectorDefinition, VectorIndex};

/// One Shard with its Searcher, vector indexes and derived worker.
pub struct ShardHost {
    /// Declared first: dropped before the Shard.
    _worker: DerivedWorker,
    pub shard: Shard,
    pub searcher: Searcher,
    pub vectors: Vec<VectorIndex>,
}

impl ShardHost {
    /// Opens the Shard at `root` (an empty root creates it), registers the `definitions` its
    /// Schema lacks and starts its derived worker. The error is the cause, for the readiness
    /// probe.
    pub fn open(
        engine: &Engine,
        config: &EngineConfig,
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
        definitions: Vec<IndexDefinition>,
    ) -> Result<Self, String> {
        let shard = engine
            .open_shard(fs, root, identity, Arc::new(SystemClock))
            .map_err(|e| e.to_string())?;
        let (vector, text): (Vec<_>, Vec<_>) = definitions
            .into_iter()
            .partition(|d| matches!(d.kind, IndexKind::Vector { .. }));
        // Registers the text and filter definitions.
        let searcher = Searcher::new(&shard, text, config).map_err(|e| e.to_string())?;
        // A registered vector definition also bounds what ingest accepts.
        let schema = shard.schema();
        let missing: Vec<SchemaChange> = vector
            .iter()
            .filter(|d| schema.index(d.definition_id()).is_none_or(|i| i.retired))
            .map(|d| SchemaChange::AddIndex {
                definition_id: d.definition_id(),
                definition: d.clone(),
            })
            .collect();
        if !missing.is_empty() {
            shard.change_schema(missing).map_err(|e| e.to_string())?;
        }
        let mut builders = searcher.builders();
        let mut vectors = Vec::new();
        for d in &vector {
            let IndexKind::Vector { dims, metric } = d.kind else {
                unreachable!("partitioned above")
            };
            let def = VectorDefinition::new(d.field_id, dims, metric);
            let index = VectorIndex::open(&shard, def, config).map_err(|e| e.to_string())?;
            builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
            vectors.push(index);
        }
        let deriver = Deriver::new(&shard, shard.index_build_pool(), builders, config.clone())
            .map_err(|e| e.to_string())?;
        Ok(Self {
            _worker: DerivedWorker::start(deriver, config),
            shard,
            searcher,
            vectors,
        })
    }
}

/// A Collection's field dictionary and the Shards of it that are open.
pub struct CollectionHost {
    pub fields: FieldDictionaryStore,
    pub codec: Codec,
    pub shards: Vec<ShardHost>,
}

impl CollectionHost {
    /// The least advanced state of the field's definitions among the Shards; `None` for a
    /// field that is stored, not indexed.
    pub fn index_state(&self, name: &str, decl: &FieldDecl) -> Option<&'static str> {
        let field_id = self.fields.id(name)?;
        let manifests: Vec<_> = self.shards.iter().map(|s| s.shard.pin()).collect();
        decl.definitions(field_id)
            .iter()
            .flat_map(|d| {
                let id = d.definition_id();
                manifests.iter().map(move |m| m.manifest().index_state(id))
            })
            .map(|state| match state {
                Some(IndexState::Active) => 2,
                Some(IndexState::Backfilling) => 1,
                Some(IndexState::Registered | IndexState::Retired) | None => 0,
            })
            .min()
            .map(|rank| ["registered", "backfilling", "active"][rank])
    }
}

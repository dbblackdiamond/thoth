//! The Shard host: what a serving Shard needs around it. Written from the bench's `ShardRig`
//! (`thoth-bench/src/soak.rs`), which keeps its own copy.
use crate::catalog::FieldDecl;
use crate::codec::Codec;
use crate::coordinator::SHARD_OPEN;
use std::path::Path;
use std::sync::{Arc, Mutex};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{DerivedWorker, Deriver, SegmentIndexBuilder};
use thoth_engine::fields::FieldDictionaryStore;
use thoth_engine::fs::Fs;
use thoth_engine::log::{Engine, LogError, Shard, ShardIdentity};
use thoth_engine::schema::{IndexState, Schema, SchemaChange};
use thoth_engine::search::{IndexDefinition, IndexKind, Searcher};
use thoth_engine::vector::{VectorDefinition, VectorIndex};

/// One Shard with its Searcher, vector indexes and derived worker.
pub struct ShardHost {
    /// Declared first: dropped before the Shard.
    _worker: DerivedWorker,
    pub identity: ShardIdentity,
    pub shard: Shard,
    pub searcher: Searcher,
    /// One per vector definition declared; the reconcile adds the ones an alter declares.
    vectors: Mutex<Vec<VectorIndex>>,
    /// Its `thoth_api_shard_open` series: 1 while hosted and serving, 0 from a failure or the
    /// close on.
    open: metrics::Gauge,
}

/// The `thoth_api_shard_open` series of the Shard `identity`.
pub(crate) fn shard_open_gauge(identity: ShardIdentity) -> metrics::Gauge {
    let collection = uuid::Uuid::from_u128(identity.collection_id).to_string();
    metrics::gauge!(SHARD_OPEN, "collection" => collection, "shard" => identity.label())
}

/// The changes that bring `schema` into line with what the Collection declares: `fields` are
/// its active fields and `definitions` its definitions. Fields no longer declared are
/// orphaned and definitions no longer declared dropped, then what is missing is added, in
/// that order so a full schema has room. A definition that a newer declared one of its field
/// and kind replaces is left: the engine retires it once the new one is Active, and it
/// serves until then.
fn changes(schema: &Schema, fields: &[u16], definitions: &[IndexDefinition]) -> Vec<SchemaChange> {
    let live = |d: &IndexDefinition| {
        let id = d.definition_id();
        (schema.indexes.iter()).position(|i| i.definition_id == id && !i.retired)
    };
    let replaces = |d: &IndexDefinition, old: &IndexDefinition, at: usize| {
        d.field_id == old.field_id
            && std::mem::discriminant(&d.kind) == std::mem::discriminant(&old.kind)
            && live(d).is_none_or(|registered| registered > at)
    };
    let orphaned = schema.fields.iter().filter(|f| !fields.contains(f));
    let dropped = (schema.indexes.iter().enumerate())
        .filter(|(_, i)| !i.retired && !definitions.contains(&i.definition))
        .filter(|(at, i)| !definitions.iter().any(|d| replaces(d, &i.definition, *at)));
    let added = fields.iter().filter(|f| !schema.fields.contains(f));
    let registered = definitions.iter().filter(|d| live(d).is_none());
    (orphaned.map(|f| SchemaChange::OrphanField(*f)))
        .chain(dropped.map(|(_, i)| SchemaChange::DropIndex(i.definition_id)))
        .chain(added.map(|f| SchemaChange::AddField(*f)))
        .chain(registered.map(|d| SchemaChange::AddIndex {
            definition_id: d.definition_id(),
            definition: d.clone(),
        }))
        .collect()
}

/// Applies [`changes`] to the Shard in one manifest publish. Idempotent. The error is the
/// cause.
pub fn align(shard: &Shard, fields: &[u16], definitions: &[IndexDefinition]) -> Result<(), String> {
    let changes = changes(&shard.schema(), fields, definitions);
    if changes.is_empty() {
        return Ok(());
    }
    shard.change_schema(changes).map_err(|e| e.to_string())
}

impl ShardHost {
    /// Opens the Shard at `root` (an empty root creates it), brings its Schema into line with
    /// the declared `fields` and `definitions` ([`align`]) and starts its derived worker. The
    /// error is the cause, for the readiness probe.
    pub fn open(
        engine: &Engine,
        config: &EngineConfig,
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
        (fields, definitions): (&[u16], Vec<IndexDefinition>),
    ) -> Result<Self, String> {
        let shard = match engine.open_shard(fs, root, identity, Arc::new(SystemClock)) {
            Ok(shard) => shard,
            // Only an active Collection's Shards are opened, so the catalog and the Engine
            // disagree. The mark is for good: the Shard is not hosted and never retried.
            Err(e @ LogError::Dropped(_)) => {
                return Err(format!(
                    "{e}, yet the catalog says its Collection is active: the catalog and the Engine disagree"
                ))
            }
            Err(e) => return Err(e.to_string()),
        };
        align(&shard, fields, &definitions)?;
        // A multi-vector definition has nothing to build: `align` registered it, and the
        // Searcher reads it from the Schema for a rescore.
        let (vector, text): (Vec<_>, Vec<_>) = (definitions.into_iter())
            .filter(|d| !matches!(d.kind, IndexKind::MultiVector { .. }))
            .partition(|d| matches!(d.kind, IndexKind::Vector { .. }));
        let searcher = Searcher::new(&shard, text, config).map_err(|e| e.to_string())?;
        let mut builders = searcher.builders();
        let mut vectors = Vec::new();
        open_vectors(&shard, &vector, config, &mut vectors)?;
        for index in &vectors {
            builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
        }
        let deriver = Deriver::new(&shard, shard.index_build_pool(), builders, config.clone())
            .map_err(|e| e.to_string())?;
        let open = shard_open_gauge(identity);
        open.set(1.0);
        Ok(Self {
            _worker: DerivedWorker::start(deriver, config),
            identity,
            shard,
            searcher,
            vectors: Mutex::new(vectors),
            open,
        })
    }

    /// The Shard failed, or its Schema is not in line with the catalog: it no longer serves.
    pub(crate) fn not_open(&self) {
        self.open.set(0.0);
    }

    /// Opens a handle for each vector definition of `definitions` the host lacks: one an alter
    /// declared. The Deriver builds it without the handle; search needs it.
    pub fn add_vectors(
        &self,
        definitions: &[IndexDefinition],
        config: &EngineConfig,
    ) -> Result<(), String> {
        let mut vectors = self.vectors.lock().unwrap_or_else(|p| p.into_inner());
        open_vectors(&self.shard, definitions, config, &mut vectors)
    }

    /// The handle of `field_id`'s vector definition.
    pub fn vector(&self, field_id: u16) -> Option<VectorIndex> {
        let vectors = self.vectors.lock().unwrap_or_else(|p| p.into_inner());
        let found = vectors.iter().find(|v| v.definition().field_id == field_id);
        found.cloned()
    }
}

/// Opens a handle for each vector definition of `definitions` that `vectors` lacks.
fn open_vectors(
    shard: &Shard,
    definitions: &[IndexDefinition],
    config: &EngineConfig,
    vectors: &mut Vec<VectorIndex>,
) -> Result<(), String> {
    for d in definitions {
        let IndexKind::Vector { dims, metric } = d.kind else {
            continue;
        };
        let def = VectorDefinition::new(d.field_id, dims, metric);
        if vectors.iter().any(|v| v.definition() == def) {
            continue;
        }
        vectors.push(VectorIndex::open(shard, def, config).map_err(|e| e.to_string())?);
    }
    Ok(())
}

/// A Collection's field dictionary and the Shards of it that are open, with the codec of the
/// fields it declares. An alter puts a new host in its place, over the same Shards.
impl Drop for ShardHost {
    /// Closed: by a drop, or as the Server stops.
    fn drop(&mut self) {
        self.open.set(0.0);
    }
}

pub struct CollectionHost {
    pub fields: Arc<FieldDictionaryStore>,
    pub codec: Arc<Codec>,
    pub shards: Vec<Arc<ShardHost>>,
}

impl CollectionHost {
    /// The least advanced state of the field's definitions among the Shards, from each
    /// Shard's `states` (`shard_ops::index_states`); `None` for a field that is stored, not
    /// indexed.
    pub fn index_state(
        &self,
        name: &str,
        decl: &FieldDecl,
        states: &[Vec<(u64, IndexState)>],
    ) -> Option<&'static str> {
        let field_id = self.fields.id(name)?;
        decl.definitions(field_id)
            .iter()
            .flat_map(|d| {
                let id = d.definition_id();
                let on =
                    move |s: &Vec<(u64, IndexState)>| s.iter().find(|(i, _)| *i == id).map(|i| i.1);
                states.iter().map(on)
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

#[cfg(test)]
mod tests {
    use super::*;
    use thoth_engine::schema::SchemaIndex;
    use thoth_engine::search::AnalyzerConfig;

    fn text(field_id: u16, lowercase: bool) -> IndexDefinition {
        let analyzer = AnalyzerConfig {
            lowercase,
            ..Default::default()
        };
        IndexDefinition::text(field_id, analyzer)
    }

    /// A schema of `fields` and `indexes` in registration order, each retired or not.
    fn schema(fields: &[u16], indexes: &[(&IndexDefinition, bool)]) -> Schema {
        let index = |(definition, retired): &(&IndexDefinition, bool)| SchemaIndex {
            definition_id: definition.definition_id(),
            definition: (*definition).clone(),
            retired: *retired,
        };
        Schema {
            fields: fields.to_vec(),
            indexes: indexes.iter().map(index).collect(),
            dropped: Vec::new(),
            outside_activation: false,
        }
    }

    fn add(d: &IndexDefinition) -> SchemaChange {
        SchemaChange::AddIndex {
            definition_id: d.definition_id(),
            definition: d.clone(),
        }
    }

    #[test]
    fn a_schema_is_brought_into_line_with_the_declared_fields_and_definitions() {
        let (old, filter) = (text(1, true), IndexDefinition::filter(2));
        let drop = |d: &IndexDefinition| SchemaChange::DropIndex(d.definition_id());
        // Everything is missing from an empty schema; then nothing is.
        let empty = Schema::default();
        let declared = [old.clone(), filter.clone()];
        assert_eq!(
            changes(&empty, &[1, 2, 3], &declared),
            [
                SchemaChange::AddField(1),
                SchemaChange::AddField(2),
                SchemaChange::AddField(3),
                add(&old),
                add(&filter)
            ]
        );
        let both = schema(&[1, 2, 3], &[(&old, false), (&filter, false)]);
        assert_eq!(changes(&both, &[1, 2, 3], &declared), []);
        // A field that lost its definition, a field no longer declared, and a retired
        // definition declared again.
        let only_filter = std::slice::from_ref(&filter);
        assert_eq!(changes(&both, &[1, 2, 3], only_filter), [drop(&old)]);
        assert_eq!(
            changes(&both, &[1, 3], std::slice::from_ref(&old)),
            [SchemaChange::OrphanField(2), drop(&filter)]
        );
        let retired = schema(&[1], &[(&old, true)]);
        assert_eq!(
            changes(&retired, &[1], std::slice::from_ref(&old)),
            [add(&old)]
        );
    }

    #[test]
    fn a_replaced_definition_is_left_to_the_engine_and_a_reverted_replacement_is_dropped() {
        let (old, new) = (text(1, true), text(1, false));
        let drop = |d: &IndexDefinition| SchemaChange::DropIndex(d.definition_id());
        // The replacement is registered and the old definition keeps serving.
        let before = schema(&[1], &[(&old, false)]);
        assert_eq!(
            changes(&before, &[1], std::slice::from_ref(&new)),
            [add(&new)]
        );
        let replacing = schema(&[1], &[(&old, false), (&new, false)]);
        assert_eq!(changes(&replacing, &[1], std::slice::from_ref(&new)), []);
        // Declared back before the replacement was Active: the newer one goes, or it would
        // retire the declared one.
        assert_eq!(
            changes(&replacing, &[1], std::slice::from_ref(&old)),
            [drop(&new)]
        );
        // A definition of the same field and another kind replaces nothing.
        let filter = IndexDefinition::filter(1);
        assert_eq!(
            changes(&before, &[1], std::slice::from_ref(&filter)),
            [drop(&old), add(&filter)]
        );
    }
}

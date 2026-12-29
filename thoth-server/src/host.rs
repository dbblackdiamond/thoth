//! The Shard host: what a serving Shard needs around it. Written from the bench's `ShardRig`
//! (`thoth-bench/src/soak.rs`), which keeps its own copy.
use crate::catalog::FieldDecl;
use crate::codec::Codec;
use crate::coordinator::SHARD_OPEN;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{DerivedWorker, Deriver, SegmentIndexBuilder};
use thoth_engine::fields::FieldDictionaryStore;
use thoth_engine::fs::Fs;
use thoth_engine::log::{Engine, LogError, Shard, ShardIdentity};
use thoth_engine::manifest::ManifestError;
use thoth_engine::schema::{IndexState, Schema, SchemaChange};
use thoth_engine::search::{IndexDefinition, IndexKind, Searcher};
use thoth_engine::vector::{VectorDefinition, VectorIndex};

/// One Shard with its Searcher, vector indexes and derived worker.
pub struct ShardHost {
    /// Declared first: dropped before the Shard.
    _worker: DerivedWorker,
    pub identity: ShardIdentity,
    /// Shared with its Replica, for a replicated Shard (`crate::groups`): closed once both let
    /// go of it.
    pub shard: Arc<Shard>,
    /// Whether it runs a Replication group, which serves its writes, gets and searches: read
    /// here, not from the Catalog, so a Shard of one copy pays nothing for it.
    pub replicated: bool,
    pub searcher: Searcher,
    /// One per vector definition declared; the reconcile adds the ones an alter declares.
    vectors: Mutex<Vec<VectorIndex>>,
    /// Its `thoth_api_shard_open` series: 1 while hosted and serving, 0 from a failure or the
    /// close on.
    open: metrics::Gauge,
    /// Whether the series is its own: from its open, or once put in place over a Replica
    /// generation installed, until a host over a later one takes its place (INVARIANTS.md RS7).
    hosting: AtomicBool,
}

/// The `thoth_api_shard_open` series of the Shard `identity`.
pub(crate) fn shard_open_gauge(identity: ShardIdentity) -> metrics::Gauge {
    let collection = uuid::Uuid::from_u128(identity.collection_id).to_string();
    metrics::gauge!(SHARD_OPEN, "collection" => collection, "shard" => identity.label())
}

/// The changes that bring `schema` into line with the Collection: `fields` are its active
/// fields, `definitions` the definitions it declares and `active` those active for it in the
/// Catalog (clustering design section 7.2). The Shard is put under outside activation first
/// (`SchemaChange::OutsideActivation`): a declared replacement leaves the definition it
/// replaces serving until the Catalog activates it, and only then is that one dropped, here,
/// so every Shard switches at the same Catalog version. Fields no longer declared are orphaned
/// and definitions neither declared nor active dropped, then what is missing is added, in that
/// order so a full schema has room. Nothing is orphaned nor dropped unless `caught_up`: on a
/// Catalog that lacks the last alters, it would be what they added, to build again
/// (thoth-ng-5eyq.104).
fn changes(
    schema: &Schema,
    fields: &[u16],
    definitions: &[IndexDefinition],
    active: &[IndexDefinition],
    caught_up: bool,
) -> Vec<SchemaChange> {
    let live = |d: &IndexDefinition| schema.live().any(|i| i.definition == *d);
    let outside = (!schema.outside_activation).then_some(SchemaChange::OutsideActivation);
    let orphaned = (schema.fields.iter()).filter(|f| caught_up && !fields.contains(f));
    let dropped = (schema.live()).filter(|i| {
        caught_up && !definitions.contains(&i.definition) && !active.contains(&i.definition)
    });
    let added = fields.iter().filter(|f| !schema.fields.contains(f));
    let registered = definitions.iter().filter(|d| !live(d));
    (outside.into_iter())
        .chain(orphaned.map(|f| SchemaChange::OrphanField(*f)))
        .chain(dropped.map(|i| SchemaChange::DropIndex(i.definition_id)))
        .chain(added.map(|f| SchemaChange::AddField(*f)))
        .chain(registered.map(|d| SchemaChange::AddIndex {
            definition_id: d.definition_id(),
            definition: d.clone(),
        }))
        .collect()
}

/// Applies [`changes`] to the Shard in one manifest publish. Idempotent. The error is the
/// cause.
pub fn align(
    shard: &Shard,
    fields: &[u16],
    definitions: &[IndexDefinition],
    active: &[IndexDefinition],
    caught_up: bool,
) -> Result<(), String> {
    let changes = changes(&shard.schema(), fields, definitions, active, caught_up);
    if changes.is_empty() {
        return Ok(());
    }
    shard.change_schema(changes).map_err(|e| e.to_string())
}

impl ShardHost {
    /// Opens the Shard at `root` (an empty root creates it), brings its Schema into line with
    /// the declared `fields` and `definitions` and the `active` ones, as this Node has
    /// `caught_up` with the Catalog since its start or not ([`align`]), and starts its
    /// derived worker. The error is the cause, for the readiness probe. A `replicated` Shard is
    /// opened with a Replication group, in Replica generation `generation`, the one its Replica's
    /// selection record names (`Engine::open_replica_generation`, INVARIANTS.md RS7), which the
    /// caller starts (`crate::groups::Groups::start`).
    pub fn open(
        engine: &Engine,
        config: &EngineConfig,
        fs: Arc<dyn Fs>,
        root: &Path,
        (identity, replicated, generation): (ShardIdentity, bool, u64),
        schema: (&[u16], Vec<IndexDefinition>, &[IndexDefinition], bool),
    ) -> Result<Self, (String, bool)> {
        // A replicated Shard takes Batches only as its Replication group's committed entries.
        let opened = match replicated {
            false => engine.open_shard(fs, root, identity, Arc::new(SystemClock)),
            true => {
                let at = (identity, generation);
                engine.open_replica_generation(fs, root, at, Arc::new(SystemClock))
            }
        };
        let shard = match opened {
            Ok(shard) => Arc::new(shard),
            // Only an active Collection's Shards are opened, so the catalog and the Engine
            // disagree. The mark is for good: the Shard is not hosted and never retried.
            Err(e @ LogError::Dropped(_)) => {
                let why = format!(
                    "{e}, yet the catalog says its Collection is active: the catalog and the Engine disagree"
                );
                return Err((why, false));
            }
            Err(e) => {
                let damaged = matches!(
                    e,
                    LogError::NoAppliedPosition { .. }
                        | LogError::Corrupt { .. }
                        | LogError::Manifest(ManifestError::Corrupt { .. })
                );
                return Err((e.to_string(), damaged));
            }
        };
        let host = Self::over(shard, config, (identity, replicated), schema);
        let host = host.map_err(|why| (why, false))?;
        host.host();
        Ok(host)
    }

    /// [`Self::open`], over `shard`, open already: a replicated Shard's Replica generation that a
    /// Shard snapshot imported (INVARIANTS.md RS7). Not in place, its series untouched, until
    /// [`Self::host`].
    pub fn over(
        shard: Arc<Shard>,
        config: &EngineConfig,
        (identity, replicated): (ShardIdentity, bool),
        (fields, definitions, active, caught_up): (
            &[u16],
            Vec<IndexDefinition>,
            &[IndexDefinition],
            bool,
        ),
    ) -> Result<Self, String> {
        align(&shard, fields, &definitions, active, caught_up)?;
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
        Ok(Self {
            _worker: DerivedWorker::start(deriver, config),
            identity,
            shard,
            replicated,
            searcher,
            vectors: Mutex::new(vectors),
            open: shard_open_gauge(identity),
            hosting: AtomicBool::new(false),
        })
    }

    /// Put in place: its Shard's host from now, its series 1.
    pub(crate) fn host(&self) {
        self.hosting.store(true, Ordering::SeqCst);
        self.open.set(1.0);
    }

    /// A host over a later Replica generation of its Shard took its place: its close leaves the
    /// series to that one.
    pub(crate) fn superseded(&self) {
        self.hosting.store(false, Ordering::SeqCst);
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

/// Opens a handle for each vector definition of `definitions` that `vectors` lacks. The Engine's
/// trainer thread trains none of them: the Server trains through its Catalog
/// (`coordinator::codebooks`), whose failed trainings back off from the Engine's
/// `vector.trainer_interval`, the Server's, not the handles' zero.
fn open_vectors(
    shard: &Shard,
    definitions: &[IndexDefinition],
    config: &EngineConfig,
    vectors: &mut Vec<VectorIndex>,
) -> Result<(), String> {
    let mut config = config.clone();
    config.vector.trainer_interval = std::time::Duration::ZERO;
    let config = &config;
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
        if self.hosting.load(Ordering::SeqCst) {
            self.open.set(0.0);
        }
    }
}

pub struct CollectionHost {
    pub fields: Arc<FieldDictionaryStore>,
    pub codec: Arc<Codec>,
    pub shards: Vec<Arc<ShardHost>>,
}

impl CollectionHost {
    /// The least advanced state of the field's definitions among the Shards, from each
    /// Shard's `states` (`shard_ops::index_states`), `backfilling` at most until the Catalog
    /// lists them all `active` (clustering design section 7.2); `None` for a field that is
    /// stored, not indexed.
    pub fn index_state(
        &self,
        name: &str,
        decl: &FieldDecl,
        states: &[Vec<(u64, IndexState)>],
        active: &[IndexDefinition],
    ) -> Option<&'static str> {
        let field_id = self.fields.id(name)?;
        let definitions = decl.definitions(field_id);
        let ceiling = match definitions.iter().all(|d| active.contains(d)) {
            true => 2,
            false => 1,
        };
        definitions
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
            .map(|rank| ["registered", "backfilling", "active"][rank.min(ceiling)])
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

    /// A schema under outside activation of `fields` and `indexes` in registration order, each
    /// retired or not.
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
            outside_activation: true,
        }
    }

    fn add(d: &IndexDefinition) -> SchemaChange {
        SchemaChange::AddIndex {
            definition_id: d.definition_id(),
            definition: d.clone(),
        }
    }

    /// [`super::changes`], of a Node that has caught up with the Catalog.
    fn changes(
        schema: &Schema,
        fields: &[u16],
        definitions: &[IndexDefinition],
        active: &[IndexDefinition],
    ) -> Vec<SchemaChange> {
        super::changes(schema, fields, definitions, active, true)
    }

    /// thoth-ng-5eyq.104: on a Catalog of before the alter that added a field and its definition,
    /// neither goes, and what the Catalog declares is added beside them; both go once the Node has
    /// caught up, if the Catalog still lacks them.
    #[test]
    fn a_schema_loses_nothing_to_a_catalog_its_node_has_not_caught_up_with() {
        let (old, new) = (text(1, true), IndexDefinition::filter(2));
        let altered = schema(&[1, 2], &[(&new, false)]);
        let before = std::slice::from_ref(&old);
        assert_eq!(
            super::changes(&altered, &[1], before, before, false),
            [add(&old)]
        );
        let gone = SchemaChange::DropIndex(new.definition_id());
        assert_eq!(
            changes(&altered, &[1], before, before),
            [SchemaChange::OrphanField(2), gone, add(&old)]
        );
    }

    #[test]
    fn a_schema_is_brought_into_line_with_the_declared_fields_and_definitions() {
        let (old, filter) = (text(1, true), IndexDefinition::filter(2));
        let drop = |d: &IndexDefinition| SchemaChange::DropIndex(d.definition_id());
        // Everything is missing from an empty schema, which is put under outside activation
        // first; then nothing is.
        let empty = Schema::default();
        let declared = [old.clone(), filter.clone()];
        assert_eq!(
            changes(&empty, &[1, 2, 3], &declared, &declared),
            [
                SchemaChange::OutsideActivation,
                SchemaChange::AddField(1),
                SchemaChange::AddField(2),
                SchemaChange::AddField(3),
                add(&old),
                add(&filter)
            ]
        );
        let both = schema(&[1, 2, 3], &[(&old, false), (&filter, false)]);
        assert_eq!(changes(&both, &[1, 2, 3], &declared, &declared), []);
        // A field that lost its definition, a field no longer declared, and a retired
        // definition declared again.
        let only_filter = std::slice::from_ref(&filter);
        assert_eq!(
            changes(&both, &[1, 2, 3], only_filter, only_filter),
            [drop(&old)]
        );
        let only_old = std::slice::from_ref(&old);
        assert_eq!(
            changes(&both, &[1, 3], only_old, only_old),
            [SchemaChange::OrphanField(2), drop(&filter)]
        );
        let retired = schema(&[1], &[(&old, true)]);
        assert_eq!(changes(&retired, &[1], only_old, only_old), [add(&old)]);
    }

    #[test]
    fn a_replaced_definition_serves_until_the_catalog_activates_its_replacement() {
        let (old, new) = (text(1, true), text(1, false));
        let drop = |d: &IndexDefinition| SchemaChange::DropIndex(d.definition_id());
        let (old_only, new_only) = (std::slice::from_ref(&old), std::slice::from_ref(&new));
        // The replacement is registered and the old definition, still the active one, serves.
        let before = schema(&[1], &[(&old, false)]);
        assert_eq!(changes(&before, &[1], new_only, old_only), [add(&new)]);
        let replacing = schema(&[1], &[(&old, false), (&new, false)]);
        assert_eq!(changes(&replacing, &[1], new_only, old_only), []);
        // The Catalog activates the replacement: the old definition goes, on every Shard at
        // that version.
        assert_eq!(changes(&replacing, &[1], new_only, new_only), [drop(&old)]);
        // Declared back before the replacement was activated: the newer one goes.
        assert_eq!(changes(&replacing, &[1], old_only, old_only), [drop(&new)]);
        // A definition of the same field and another kind replaces nothing.
        let filter = IndexDefinition::filter(1);
        let filter_only = std::slice::from_ref(&filter);
        assert_eq!(
            changes(&before, &[1], filter_only, &[]),
            [drop(&old), add(&filter)]
        );
    }
}

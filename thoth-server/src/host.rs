//! The Shard host: what a serving Shard needs around it. Written from the bench's `ShardRig`
//! (`thoth-bench/src/soak.rs`), which keeps its own copy.
use crate::catalog::FieldDecl;
use crate::codec::Codec;
use crate::coordinator::{REPLICA_INDEXING_LAG_SECONDS, SHARD_OPEN};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::clock::Clock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{DerivedWorker, Deriver, SegmentIndexBuilder};
use thoth_engine::fields::FieldDictionaryStore;
use thoth_engine::fs::Fs;
use thoth_engine::log::{Engine, LogError, Shard, ShardIdentity};
use thoth_engine::manifest::ReplicaRole;
use thoth_engine::schema::{IndexState, Schema, SchemaChange};
use thoth_engine::search::{IndexDefinition, IndexKind, Searcher};
use thoth_engine::vector::{VectorDefinition, VectorIndex};

/// One Shard with its Searcher, vector indexes and derived worker.
pub struct ShardHost {
    /// Declared first: dropped before the Shard.
    worker: DerivedWorker,
    pub identity: ShardIdentity,
    pub shard: Shard,
    pub searcher: Searcher,
    /// One per vector definition declared; the reconcile adds the ones an alter declares.
    vectors: Mutex<Vec<VectorIndex>>,
    /// Its `thoth_api_shard_open` series: 1 while hosted and serving, 0 from a failure or the
    /// close on.
    open: metrics::Gauge,
    /// As a Secondary Replica, until when it is in touch with its Primary Replica:
    /// `server.replica_lag_timeout` past the time it sent an ask its Primary Replica heard when
    /// it lacked nothing that one held durably: one answered with nothing to ship, or one whose
    /// whole answer a later answered ask names all of (`Coordinator::ship_once`); none before.
    in_touch_until: Mutex<Option<Instant>>,
    /// Its Indexing lag series as the Primary Replica and as a Secondary Replica
    /// ([`Self::report_indexing_lag`]); both 0 once closed.
    indexing_lag: [metrics::Gauge; 2],
    /// As the Primary Replica, the Seq its committed Seq must reach before it answers gets
    /// ([`Self::gets_from`]).
    gets_from: AtomicU64,
    /// As a Move's destination, the Primary term its hand-over took, or as a Replica reopened as
    /// the Primary Replica, the one it holds; the Catalog window it waits before a write under
    /// it, and when that wait ends, once known ([`Self::writes_from`]).
    handed_over: Mutex<Option<(u64, Duration, Option<Instant>)>>,
}

/// The `thoth_api_shard_open` series of the Shard `identity`.
pub(crate) fn shard_open_gauge(identity: ShardIdentity) -> metrics::Gauge {
    let collection = uuid::Uuid::from_u128(identity.collection_id).to_string();
    metrics::gauge!(SHARD_OPEN, "collection" => collection, "shard" => identity.label())
}

/// The `thoth_cluster_replica_indexing_lag_seconds` series of the Replica of Shard `identity`,
/// as the Primary Replica and as a Secondary Replica.
fn indexing_lag_gauges(identity: ShardIdentity) -> [metrics::Gauge; 2] {
    let collection = uuid::Uuid::from_u128(identity.collection_id).to_string();
    ["primary", "secondary"].map(|role| {
        let labels = [
            ("collection", collection.clone()),
            ("shard", identity.label()),
            ("role", role.to_owned()),
        ];
        metrics::gauge!(REPLICA_INDEXING_LAG_SECONDS, &labels)
    })
}

/// The changes that bring `schema` into line with the Collection: `fields` are its active
/// fields, `definitions` the definitions it declares and `active` those active for it in the
/// Catalog (clustering design section 7.2). The Shard is put under outside activation first
/// (`SchemaChange::OutsideActivation`): a declared replacement leaves the definition it
/// replaces serving until the Catalog activates it, and only then is that one dropped, here,
/// so every Shard switches at the same Catalog version. Fields no longer declared are orphaned
/// and definitions neither declared nor active dropped, then what is missing is added, in that
/// order so a full schema has room.
fn changes(
    schema: &Schema,
    fields: &[u16],
    definitions: &[IndexDefinition],
    active: &[IndexDefinition],
) -> Vec<SchemaChange> {
    let live = |d: &IndexDefinition| schema.live().any(|i| i.definition == *d);
    let outside = (!schema.outside_activation).then_some(SchemaChange::OutsideActivation);
    let orphaned = schema.fields.iter().filter(|f| !fields.contains(f));
    let dropped = (schema.live())
        .filter(|i| !definitions.contains(&i.definition) && !active.contains(&i.definition));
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
) -> Result<(), String> {
    let changes = changes(&shard.schema(), fields, definitions, active);
    if changes.is_empty() {
        return Ok(());
    }
    shard.change_schema(changes).map_err(|e| e.to_string())
}

impl ShardHost {
    /// Opens the Shard at `root` (an empty root creates it) on `clock`, brings its Schema into
    /// line with the declared `fields` and `definitions` and the `active` ones ([`align`]) and
    /// starts its derived worker. The error is the cause, for the readiness probe.
    pub fn open(
        engine: &Engine,
        config: &EngineConfig,
        fs: Arc<dyn Fs>,
        clock: Arc<dyn Clock>,
        root: &Path,
        identity: ShardIdentity,
        (fields, definitions, active): (&[u16], Vec<IndexDefinition>, &[IndexDefinition]),
    ) -> Result<Self, String> {
        let shard = match engine.open_shard(fs, root, identity, clock) {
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
        align(&shard, fields, &definitions, active)?;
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
        // Reopened, it may hold acknowledged Batches uncommitted until its In-sync set confirms
        // them (clustering design section 9.2).
        let replica = shard.replica();
        let primary = replica.role == ReplicaRole::PrimaryReplica && replica.outside_commit;
        let gets_from = AtomicU64::new(if primary { shard.durable_seq() } else { 0 });
        Ok(Self {
            worker: DerivedWorker::start(deriver, config),
            identity,
            shard,
            searcher,
            vectors: Mutex::new(vectors),
            open,
            in_touch_until: Mutex::new(None),
            indexing_lag: indexing_lag_gauges(identity),
            gets_from,
            handed_over: Mutex::new(None),
        })
    }

    /// Made the Primary Replica through Seq `seq`, its Primary term marker's: it answers gets only
    /// once it commits through it (CL12). Until then its committed Seq, which its In-sync set
    /// moves, may lack a Batch acknowledged before its term, which the marker follows.
    pub(crate) fn gets_from(&self, seq: u64) {
        self.gets_from.fetch_max(seq, Ordering::Relaxed);
    }

    /// Whether it has committed through the Seq it took the role at ([`Self::gets_from`]).
    pub(crate) fn committed_its_term(&self) -> bool {
        self.shard.committed_seq() >= self.gets_from.load(Ordering::Relaxed)
    }

    /// Made the Primary Replica under `primary_term` by a Move's hand-over, before any Catalog
    /// names it so, or reopened as the Primary Replica under it: it takes a write under that term
    /// only `window` past the first time it is asked when ([`Self::writes_from`]), once a Catalog
    /// names it so (RT2, `thoth-ng-6xc9.103`, `thoth-ng-6xc9.107`).
    pub(crate) fn handed_over(&self, primary_term: u64, window: Duration) {
        *self.handed_over.lock().unwrap_or_else(|p| p.into_inner()) =
            Some((primary_term, window, None));
    }

    /// When it takes writes, asked once its Node's Catalog names it the Primary Replica under the
    /// Primary term it holds, by a write or by the reconcile that reads it so: a Move's
    /// destination under the one its hand-over took, or a Replica reopened as the Primary Replica
    /// under the one it holds, the window past the first ask ([`Self::handed_over`]), by when the
    /// fenced source's Node has applied the change or its Catalog is current no more, so it serves
    /// no search missing the write; `None` for any other.
    pub(crate) fn writes_from(&self) -> Option<Instant> {
        let mut handed_over = self.handed_over.lock().unwrap_or_else(|p| p.into_inner());
        let (term, window, from) = handed_over.as_mut()?;
        let named = *term == self.shard.replica().primary_term;
        named.then(|| *from.get_or_insert_with(|| Instant::now() + *window))
    }

    /// Sets its Indexing lag series for the role it holds, the other role's at 0 (clustering
    /// design section 9.4, `thoth-ng-6xc9.18`): a Node too small for the Segments it builds
    /// shows in its Secondary Replicas', whose lag no throttle bounds.
    pub(crate) fn report_indexing_lag(&self) {
        let secondary = self.shard.replica().role == ReplicaRole::SecondaryReplica;
        let lag = self.shard.indexing_lag().0.as_secs_f64();
        self.indexing_lag[usize::from(secondary)].set(lag);
        self.indexing_lag[usize::from(!secondary)].set(0.0);
    }

    /// Tests only: holds its Segment builds back, or lets them go on again, so that its
    /// Indexing lag grows as a Node building slowly lets it.
    #[doc(hidden)]
    pub fn hold_builds(&self, held: bool) {
        match held {
            true => self.worker.pause(),
            false => self.worker.resume(),
        }
    }

    /// The Shard failed, or its Schema is not in line with the catalog: it no longer serves.
    pub(crate) fn not_open(&self) {
        self.open.set(0.0);
    }

    /// As a Secondary Replica, its Primary Replica answered an ask: it is in touch with it until
    /// `until`.
    pub(crate) fn in_touch(&self, until: Instant) {
        *self
            .in_touch_until
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(until);
    }

    /// As a Secondary Replica, whether it is in touch with its Primary Replica ([`Self::in_touch`]).
    pub(crate) fn hears_primary(&self) -> bool {
        let until = *self
            .in_touch_until
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        until.is_some_and(|until| Instant::now() < until)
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
        self.open.set(0.0);
        self.indexing_lag.iter().for_each(|lag| lag.set(0.0));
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

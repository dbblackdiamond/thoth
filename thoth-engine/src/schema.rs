//! A Shard's schema (ds2.9): its active fields and its Index definitions, kept in the manifest
//! and changed online.
//!
//! A definition is known by its id, the definition hash's first word
//! ([`IndexDefinition::definition_id`]). Its state follows from the manifest
//! ([`Manifest::index_state`]): `Registered` while no Segment carries it, `Backfilling` while
//! some do, `Active` once every Segment does, and `Retired` once dropped, replaced or its field
//! orphaned; a multi-vector definition, which has no Segment files yet (ADR-0013), is Active
//! once registered. The Deriver builds every definition that is not retired on new and merged
//! Segments, and backfills the Segments that lack one from their Projections. Segments trail
//! the committed log by the seal window, so an Active definition covers as far as any
//! definition does: through `committed_seq` minus that window. A retired definition's entries
//! leave the Segments and it leaves the schema, its newest Codebook kept as a lost version
//! floor, and only its id stays, as a tombstone ([`Schema::dropped`]), so a builder or
//! `VectorIndex` of it handed in, before or after a restart, never runs again (SC5). GC
//! removes its files once no pin references them.
//!
//! Replacing: a new definition on a field and kind (text, filter or vector) that already has
//! an Active one leaves the old one serving queries until the new one is Active; the manifest
//! where it is retires the old one. So at most one definition per field and kind is Active,
//! and a query never mixes two.
//!
//! Under outside activation ([`SchemaChange::OutsideActivation`], ds2.42), a Shard of several
//! whose definitions a caller activates across them all: a complete replacement retires
//! nothing, and the caller drops the old definition ([`SchemaChange::DropIndex`]) at its own
//! signal, on every Shard alike. Until then both are live, and a query names the definitions
//! it reads ([`crate::search::Query::active`]), so a search of several Shards reads one
//! definition per field and kind on all of them, whichever each Shard has completed.
//!
//! Field ids come from the Collection's field dictionary ([`crate::fields`]), which never
//! renumbers. The schema holds which of them are active, at most [`MAX_ACTIVE_FIELDS`]:
//! orphaning a field retires its definitions and frees its slot, and its id stays its own.
use crate::log::{LogError, Shard};
use crate::manifest::{Manifest, ManifestError};
use crate::search::{IndexDefinition, IndexKind};
use serde::{Deserialize, Serialize};
use std::ops::RangeInclusive;
use thoth_format::limits::{MAX_ACTIVE_FIELDS, MAX_VECTOR_DIMS, MAX_VECTOR_ROWS};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    /// Active field ids, ascending.
    pub fields: Vec<u16>,
    /// In registration order, retired ones included until a Deriver purges them (SC5).
    pub indexes: Vec<SchemaIndex>,
    /// Ids of the definitions purged from `indexes`, ascending: dropped for good, so a builder
    /// or `VectorIndex` of one handed in later, after a restart too, never runs (SC5).
    /// Registering one again takes it out.
    #[serde(default)]
    pub dropped: Vec<u64>,
    /// Set for good by [`SchemaChange::OutsideActivation`]: a complete replacement retires no
    /// definition, its caller drops the old one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub outside_activation: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaIndex {
    pub definition_id: u64,
    pub definition: IndexDefinition,
    pub retired: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexState {
    Registered,
    Backfilling,
    Active,
    Retired,
}

/// One schema edit, applied in a [`crate::manifest::ManifestDelta`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaChange {
    AddField(u16),
    /// Retires the field's definitions and frees its slot.
    OrphanField(u16),
    /// Registers `definition` under `definition_id` and activates its field. Registering a
    /// retired one again starts it over, as the newest. A known one changes nothing.
    AddIndex {
        definition_id: u64,
        definition: IndexDefinition,
    },
    DropIndex(u64),
    /// Puts the Shard under outside activation, for good: from then on a complete replacement
    /// retires nothing, and the caller retires the old definition with `DropIndex`.
    OutsideActivation,
}

#[derive(Debug, thiserror::Error)]
pub enum SchemaError {
    #[error(transparent)]
    Log(LogError),
    /// The change does not apply to the schema; nothing was published.
    #[error("schema change refused: {0}")]
    Refused(String),
}

impl From<LogError> for SchemaError {
    fn from(e: LogError) -> Self {
        match e {
            LogError::Manifest(ManifestError::Conflict(m)) => SchemaError::Refused(m),
            other => SchemaError::Log(other),
        }
    }
}

impl Schema {
    pub fn index(&self, definition_id: u64) -> Option<&SchemaIndex> {
        self.indexes
            .iter()
            .find(|i| i.definition_id == definition_id)
    }

    pub(crate) fn apply(&mut self, change: &SchemaChange) -> Result<(), String> {
        match change {
            SchemaChange::AddField(f) => self.activate(*f),
            SchemaChange::OrphanField(f) => {
                self.fields.retain(|g| g != f);
                for i in &mut self.indexes {
                    i.retired |= i.definition.field_id == *f;
                }
                Ok(())
            }
            SchemaChange::AddIndex {
                definition_id,
                definition,
            } => {
                let known = self.index(*definition_id);
                if known.is_some_and(|i| i.definition != *definition) {
                    return Err(format!(
                        "definition id {definition_id} names another definition"
                    ));
                }
                if known.is_some_and(|i| !i.retired) {
                    return Ok(());
                }
                if let IndexKind::MultiVector {
                    max_vectors,
                    encoding,
                    ..
                } = definition.kind
                {
                    if max_vectors == 0 || max_vectors as usize > MAX_VECTOR_ROWS {
                        return Err(format!(
                            "{max_vectors} rows; a multi-vector definition has 1..={MAX_VECTOR_ROWS}"
                        ));
                    }
                    if encoding != thoth_format::ELEMENT_F16 {
                        return Err(format!(
                            "encoding {encoding}; a multi-vector definition stores f16 (element 2) only"
                        ));
                    }
                }
                if let Some((dims, _)) = definition.kind.vector_shape() {
                    if dims == 0 || dims as usize > MAX_VECTOR_DIMS {
                        return Err(format!(
                            "{dims} dimensions; a vector definition has 1..={MAX_VECTOR_DIMS}"
                        ));
                    }
                    // Ingest refuses a vector any registered definition of its field refuses.
                    let field = self
                        .live()
                        .filter(|i| i.definition.field_id == definition.field_id);
                    for o in field {
                        let Some((d, _)) = o.definition.kind.vector_shape() else {
                            continue;
                        };
                        if std::mem::discriminant(&o.definition.kind)
                            != std::mem::discriminant(&definition.kind)
                        {
                            return Err(format!(
                                "field {} has definition {} of the other vector kind: a field is single-vector or multi-vector, never both",
                                definition.field_id, o.definition_id
                            ));
                        }
                        if d != dims {
                            return Err(format!(
                                "field {} has vector definition {} of other dims: a new dims needs a new field",
                                definition.field_id, o.definition_id
                            ));
                        }
                    }
                }
                self.activate(definition.field_id)?;
                self.dropped.retain(|d| d != definition_id);
                self.indexes.retain(|i| i.definition_id != *definition_id);
                self.indexes.push(SchemaIndex {
                    definition_id: *definition_id,
                    definition: definition.clone(),
                    retired: false,
                });
                Ok(())
            }
            SchemaChange::DropIndex(id) => {
                match self.indexes.iter_mut().find(|i| i.definition_id == *id) {
                    Some(i) => i.retired = true,
                    None if self.dropped.contains(id) => {}
                    None => return Err(format!("no definition {id}")),
                }
                Ok(())
            }
            SchemaChange::OutsideActivation => {
                self.outside_activation = true;
                Ok(())
            }
        }
    }

    fn activate(&mut self, field: u16) -> Result<(), String> {
        if let Err(at) = self.fields.binary_search(&field) {
            if self.fields.len() == MAX_ACTIVE_FIELDS {
                return Err(format!("more than {MAX_ACTIVE_FIELDS} active fields"));
            }
            self.fields.insert(at, field);
        }
        Ok(())
    }

    /// Takes retired definition `id` out of `indexes`, keeping its id as a tombstone; nothing
    /// for any other.
    pub(crate) fn purge(&mut self, id: u64) {
        if self.index(id).is_some_and(|i| i.retired) {
            self.indexes.retain(|i| i.definition_id != id);
            if let Err(at) = self.dropped.binary_search(&id) {
                self.dropped.insert(at, id);
            }
        }
    }

    /// The definitions not retired, in registration order.
    pub fn live(&self) -> impl Iterator<Item = &SchemaIndex> {
        self.indexes.iter().filter(|i| !i.retired)
    }

    /// Each registered vector or multi-vector definition's shape rule (field, dims, rows):
    /// what ingest accepts.
    pub(crate) fn vector_rules(&self) -> Vec<(u16, u32, RangeInclusive<u32>)> {
        let mut rules: Vec<_> = self
            .live()
            .filter_map(|i| {
                let (dims, rows) = i.definition.kind.vector_shape()?;
                Some((i.definition.field_id, dims, rows))
            })
            .collect();
        rules.sort_unstable_by_key(|(f, d, r)| (*f, *d, *r.start(), *r.end()));
        rules.dedup();
        rules
    }
}

impl Manifest {
    /// Whether the definition was dropped: retired, or purged (a tombstone). One the schema
    /// never named is an unregistered definition, which handed builders build (SC4).
    pub fn dropped(&self, definition_id: u64) -> bool {
        match self.schema.index(definition_id) {
            Some(i) => i.retired,
            None => self.schema.dropped.binary_search(&definition_id).is_ok(),
        }
    }

    /// Whether every Segment carries an entry for the definition. A multi-vector one has no
    /// per-Segment files (ADR-0013), so it covers them all once registered.
    pub fn covers(&self, definition_id: u64) -> bool {
        let no_files = self
            .schema
            .index(definition_id)
            .is_some_and(|i| matches!(i.definition.kind, IndexKind::MultiVector { .. }));
        no_files
            || self
                .segments
                .iter()
                .all(|s| s.indexes.iter().any(|i| i.definition_id == definition_id))
    }

    /// The registered definition's state, `None` if the schema does not list it.
    pub fn index_state(&self, definition_id: u64) -> Option<IndexState> {
        let i = self.schema.index(definition_id)?;
        let carried = |s: &crate::manifest::SegmentInfo| {
            s.indexes.iter().any(|i| i.definition_id == definition_id)
        };
        Some(if i.retired {
            IndexState::Retired
        } else if self.covers(definition_id) {
            IndexState::Active
        } else if self.segments.iter().any(carried) {
            IndexState::Backfilling
        } else {
            IndexState::Registered
        })
    }

    /// Retires, per field and kind, every definition registered before the newest Active one:
    /// replaced definitions leave in the manifest where their replacement is complete. Under
    /// outside activation, none: the caller drops them.
    pub(crate) fn retire_replaced(&mut self) {
        if self.schema.outside_activation {
            return;
        }
        let covered: Vec<bool> = self
            .schema
            .indexes
            .iter()
            .map(|i| !i.retired && self.covers(i.definition_id))
            .collect();
        let indexes = &mut self.schema.indexes;
        for newest in (0..indexes.len()).rev() {
            if !covered[newest] {
                continue;
            }
            let (field, kind) = (
                indexes[newest].definition.field_id,
                std::mem::discriminant(&indexes[newest].definition.kind),
            );
            for older in &mut indexes[..newest] {
                if older.definition.field_id == field
                    && std::mem::discriminant(&older.definition.kind) == kind
                {
                    older.retired = true;
                }
            }
        }
    }
}

impl Shard {
    /// The schema of the manifest the readers' view pins.
    pub fn schema(&self) -> Schema {
        self.pin().manifest().schema.clone()
    }

    /// Applies `changes` in one manifest publish, or none of them.
    pub fn change_schema(&self, changes: Vec<SchemaChange>) -> Result<(), SchemaError> {
        self.publish(crate::manifest::ManifestDelta {
            schema: changes,
            ..Default::default()
        })?;
        Ok(())
    }

    pub fn add_field(&self, field_id: u16) -> Result<(), SchemaError> {
        self.change_schema(vec![SchemaChange::AddField(field_id)])
    }

    pub fn orphan_field(&self, field_id: u16) -> Result<(), SchemaError> {
        self.change_schema(vec![SchemaChange::OrphanField(field_id)])
    }

    /// Registers `definition` under its definition id, which this returns. On a Shard without
    /// Segments it is Active at once; otherwise the Deriver backfills it.
    pub fn add_index(&self, definition: IndexDefinition) -> Result<u64, SchemaError> {
        let definition_id = definition.definition_id();
        self.change_schema(vec![SchemaChange::AddIndex {
            definition_id,
            definition,
        }])?;
        Ok(definition_id)
    }

    /// Retires the definition: queries stop using it at once, and its files go once no pin
    /// holds them.
    pub fn drop_index(&self, definition_id: u64) -> Result<(), SchemaError> {
        self.change_schema(vec![SchemaChange::DropIndex(definition_id)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::ShardIdentity;
    use crate::manifest::{SegmentIndex, SegmentInfo};
    use crate::search::AnalyzerConfig;
    use thoth_format::Metric;

    fn manifest(segments: &[&[u64]]) -> Manifest {
        let mut m = Manifest::empty(ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id: 3,
        });
        for (n, defs) in segments.iter().enumerate() {
            let id = n as u64 + 1;
            m.segments.push(SegmentInfo {
                segment_id: id,
                rowset_id: id,
                first_seq: id,
                last_seq: id,
                tier: 0,
                indexes: defs
                    .iter()
                    .map(|&definition_id| SegmentIndex {
                        definition_id,
                        rowset_id: id,
                        files: vec![],
                    })
                    .collect(),
            });
        }
        m
    }

    fn add(m: &mut Manifest, def: IndexDefinition) -> u64 {
        let definition_id = def.definition_id();
        m.schema
            .apply(&SchemaChange::AddIndex {
                definition_id,
                definition: def,
            })
            .unwrap();
        definition_id
    }

    #[test]
    fn a_state_follows_from_how_many_segments_carry_the_definition() {
        let def = IndexDefinition::filter(4);
        let id = def.definition_id();
        let mut m = manifest(&[&[id], &[]]);
        assert_eq!(m.index_state(id), None);
        add(&mut m, def);
        assert_eq!(m.index_state(id), Some(IndexState::Backfilling));
        m.segments[1].indexes = m.segments[0].indexes.clone();
        assert_eq!(m.index_state(id), Some(IndexState::Active));
        // A new Segment without it (a build from before it was registered) demotes it.
        m.segments.push(SegmentInfo {
            segment_id: 9,
            indexes: vec![],
            ..m.segments[1].clone()
        });
        assert_eq!(m.index_state(id), Some(IndexState::Backfilling));
        m.segments.iter_mut().for_each(|s| s.indexes.clear());
        assert_eq!(m.index_state(id), Some(IndexState::Registered));
        m.schema.apply(&SchemaChange::DropIndex(id)).unwrap();
        assert_eq!(m.index_state(id), Some(IndexState::Retired));
    }

    #[test]
    fn a_complete_replacement_retires_older_definitions_of_its_field_and_kind_only() {
        let unstemmed = AnalyzerConfig {
            stemmer: None,
            ..Default::default()
        };
        let (v1, v2, v3, filter, other_field) = (
            IndexDefinition::text(1, AnalyzerConfig::default()),
            IndexDefinition::text(1, unstemmed.clone()),
            IndexDefinition::text(
                1,
                AnalyzerConfig {
                    lowercase: false,
                    ..unstemmed
                },
            ),
            IndexDefinition::filter(1),
            IndexDefinition::text(2, AnalyzerConfig::default()),
        );
        let ids = [&v1, &v2, &v3, &filter, &other_field].map(|d| d.definition_id());
        let mut m = manifest(&[&ids[..], &[ids[0], ids[2], ids[3], ids[4]]]);
        for d in [v1, v2, v3, filter, other_field] {
            add(&mut m, d);
        }
        // v3 is complete, v2 is not: both older ones go, the other kind and field stay.
        m.retire_replaced();
        let retired: Vec<bool> = m.schema.indexes.iter().map(|i| i.retired).collect();
        assert_eq!(retired, [true, true, false, false, false]);
        // Without Segments every definition is complete: the newest wins at once.
        let mut empty = manifest(&[]);
        let a = add(&mut empty, IndexDefinition::filter(7));
        let b = add(
            &mut empty,
            IndexDefinition::text(7, AnalyzerConfig::default()),
        );
        empty.retire_replaced();
        assert_eq!(empty.index_state(a), Some(IndexState::Active));
        assert_eq!(empty.index_state(b), Some(IndexState::Active));
        // Under outside activation a complete replacement retires nothing: the caller drops.
        let mut outside = manifest(&[&ids[..2]]);
        outside
            .schema
            .apply(&SchemaChange::OutsideActivation)
            .unwrap();
        let ids = [
            AnalyzerConfig::default(),
            AnalyzerConfig {
                stemmer: None,
                ..Default::default()
            },
        ]
        .map(|a| add(&mut outside, IndexDefinition::text(1, a)));
        outside.retire_replaced();
        assert!(outside.schema.indexes.iter().all(|i| !i.retired));
        outside
            .schema
            .apply(&SchemaChange::DropIndex(ids[0]))
            .unwrap();
        assert_eq!(outside.index_state(ids[0]), Some(IndexState::Retired));
        assert_eq!(outside.index_state(ids[1]), Some(IndexState::Active));
    }

    #[test]
    fn existing_definition_ids_never_move() {
        // Pinned before tag 4 (MultiVector) existed: Segments and manifests name these ids.
        let ids = [
            IndexDefinition::text(1, AnalyzerConfig::default()),
            IndexDefinition::filter(4),
            IndexDefinition::vector(100, 4, Metric::L2),
        ]
        .map(|d| d.definition_id());
        assert_eq!(
            ids,
            [
                6211449241953352902,
                2776342747148524689,
                15730500055256463014
            ]
        );
    }

    #[test]
    fn a_multi_vector_definition_is_active_without_segments_and_never_shares_a_field_with_a_vector_one(
    ) {
        let mut m = manifest(&[&[], &[]]);
        let tokens = add(&mut m, IndexDefinition::multi_vector(5, 4, Metric::L2, 8));
        assert_eq!(m.index_state(tokens), Some(IndexState::Active));
        // Another row limit is another definition, complete at once: it replaces the first.
        let wider = add(&mut m, IndexDefinition::multi_vector(5, 4, Metric::L2, 16));
        assert_ne!(tokens, wider);
        m.retire_replaced();
        assert_eq!(m.index_state(tokens), Some(IndexState::Retired));
        assert_eq!(m.index_state(wider), Some(IndexState::Active));
        let refused = |m: &mut Manifest, definition: IndexDefinition| {
            let definition_id = definition.definition_id();
            m.schema
                .apply(&SchemaChange::AddIndex {
                    definition_id,
                    definition,
                })
                .is_err()
        };
        assert!(refused(&mut m, IndexDefinition::vector(5, 4, Metric::L2)));
        assert!(refused(
            &mut m,
            IndexDefinition::multi_vector(5, 8, Metric::L2, 16)
        ));
        let f16 = thoth_format::ELEMENT_F16;
        for (dims, max_vectors, encoding) in [
            (0, 8, f16),
            (4, 0, f16),
            (4, 513, f16),
            (4, 8, 1),
            (4, 8, 3),
        ] {
            let kind = IndexKind::MultiVector {
                dims,
                metric: Metric::L2,
                max_vectors,
                encoding,
            };
            assert!(
                refused(&mut m, IndexDefinition { field_id: 6, kind }),
                "{dims} {max_vectors} {encoding}"
            );
        }
        let single = add(&mut m, IndexDefinition::vector(6, 4, Metric::L2));
        assert!(refused(
            &mut m,
            IndexDefinition::multi_vector(6, 4, Metric::L2, 8)
        ));
        assert_eq!(m.index_state(single), Some(IndexState::Registered));
        assert_eq!(m.schema.vector_rules(), [(5, 4, 1..=16), (6, 4, 1..=1)]);
    }

    #[test]
    fn a_retired_definition_registered_again_is_the_newest_and_no_id_names_two() {
        let mut m = manifest(&[]);
        let a = add(&mut m, IndexDefinition::filter(1));
        let b = add(&mut m, IndexDefinition::filter(2));
        m.schema.apply(&SchemaChange::DropIndex(a)).unwrap();
        add(&mut m, IndexDefinition::filter(1));
        let order: Vec<(u64, bool)> = m
            .schema
            .indexes
            .iter()
            .map(|i| (i.definition_id, i.retired))
            .collect();
        assert_eq!(order, [(b, false), (a, false)]);
        let clash = SchemaChange::AddIndex {
            definition_id: a,
            definition: IndexDefinition::filter(9),
        };
        assert!(m.schema.apply(&clash).is_err());
        assert!(m.schema.apply(&SchemaChange::DropIndex(42)).is_err());
    }
}

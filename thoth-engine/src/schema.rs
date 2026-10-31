//! A Shard's schema (ds2.9): its active fields and its Index definitions, kept in the manifest
//! and changed online.
//!
//! A definition is known by its id, the definition hash's first word
//! ([`IndexDefinition::definition_id`]). Its state follows from the manifest
//! ([`Manifest::index_state`]): `Registered` while no Segment carries it, `Backfilling` while
//! some do, `Active` once every Segment does, and `Retired` once dropped, replaced or its field
//! orphaned. The Deriver builds every definition that is not retired on new and merged
//! Segments, and backfills the Segments that lack one from their Projections. Segments trail
//! the committed log by the seal window, so an Active definition covers as far as any
//! definition does: through `committed_seq` minus that window. A retired definition's entries
//! leave the Segments, and GC removes its files once no pin references them. Retired entries
//! stay in the schema, so a builder of a dropped definition is never run again.
//!
//! Replacing: a new definition on a field and kind (text, filter or vector) that already has
//! an Active one leaves the old one serving queries until the new one is Active; the manifest
//! where it is retires the old one. So at most one definition per field and kind is Active,
//! and a query never mixes two.
//!
//! Field ids come from the Collection's field dictionary ([`crate::fields`]), which never
//! renumbers. The schema holds which of them are active, at most [`MAX_ACTIVE_FIELDS`]:
//! orphaning a field retires its definitions and frees its slot, and its id stays its own.
//!
//! shortcut: per Shard; a Collection-wide change needs a catalog activation epoch across
//! Shards (spec "Online field-specific backfill" step 6), which waits for a cluster.
use crate::log::{LogError, Shard};
use crate::manifest::{Manifest, ManifestError};
use crate::search::{IndexDefinition, IndexKind};
use serde::{Deserialize, Serialize};
use thoth_format::limits::{MAX_ACTIVE_FIELDS, MAX_VECTOR_DIMS};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    /// Active field ids, ascending.
    pub fields: Vec<u16>,
    /// In registration order, retired ones included.
    pub indexes: Vec<SchemaIndex>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaIndex {
    pub definition_id: u64,
    pub definition: IndexDefinition,
    pub retired: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
                if let IndexKind::Vector { dims, .. } = definition.kind {
                    if dims == 0 || dims as usize > MAX_VECTOR_DIMS {
                        return Err(format!(
                            "{dims} dimensions; a vector definition has 1..={MAX_VECTOR_DIMS}"
                        ));
                    }
                    // Ingest refuses a vector any registered definition of its field refuses.
                    let other = self.live().find(|i| {
                        i.definition.field_id == definition.field_id
                            && matches!(i.definition.kind, IndexKind::Vector { dims: d, .. } if d != dims)
                    });
                    if let Some(o) = other {
                        return Err(format!(
                            "field {} has vector definition {} of other dims: a new dims needs a new field",
                            definition.field_id, o.definition_id
                        ));
                    }
                }
                self.activate(definition.field_id)?;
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
                    None => return Err(format!("no definition {id}")),
                }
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

    /// The definitions not retired, in registration order.
    pub fn live(&self) -> impl Iterator<Item = &SchemaIndex> {
        self.indexes.iter().filter(|i| !i.retired)
    }

    /// Each registered vector definition's field and dims: what ingest accepts.
    pub(crate) fn vector_rules(&self) -> Vec<(u16, u32)> {
        let mut rules: Vec<(u16, u32)> = self
            .live()
            .filter_map(|i| match i.definition.kind {
                IndexKind::Vector { dims, .. } => Some((i.definition.field_id, dims)),
                _ => None,
            })
            .collect();
        rules.sort_unstable();
        rules.dedup();
        rules
    }
}

impl Manifest {
    /// Whether every Segment carries an entry for the definition.
    pub fn covers(&self, definition_id: u64) -> bool {
        self.segments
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
        } else if self.segments.iter().all(carried) {
            IndexState::Active
        } else if self.segments.iter().any(carried) {
            IndexState::Backfilling
        } else {
            IndexState::Registered
        })
    }

    /// Retires, per field and kind, every definition registered before the newest Active one:
    /// replaced definitions leave in the manifest where their replacement is complete.
    pub(crate) fn retire_replaced(&mut self) {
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

//! Alter Collection: fields declared, declared anew or dropped. The change is committed by its
//! catalog write; the reconcile then applies it to each hosted Shard's Schema and swaps the
//! Collection's host for one whose codec knows the new fields.
use super::{lock, ApiError, CollectionDecl, CollectionInfo, Coordinator, NotOpen};
use crate::catalog::{Catalog, Collection, CollectionState, FieldDecl};
use crate::codec::Codec;
use crate::host::{align, CollectionHost};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use thoth_format::limits::MAX_FIELD_IDS;

/// An alter Collection request: the fields to declare or to declare anew, and the fields to
/// drop.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct CollectionAlter {
    pub put_fields: BTreeMap<String, FieldDecl>,
    pub drop_fields: BTreeSet<String>,
}

impl Coordinator {
    /// Alters a Collection and returns once the change is committed to the catalog and applied
    /// to its Shards' Schemas. A new definition is then built by Backfill while the Collection
    /// keeps serving; the returned `index_state` and each later get report it. An alter that
    /// changes nothing returns the Collection as it is.
    pub async fn alter_collection(
        self: &Arc<Self>,
        tenant: &str,
        name: &str,
        alter: CollectionAlter,
    ) -> Result<CollectionInfo, ApiError> {
        let (this, tenant, name, span) = (
            Arc::clone(self),
            tenant.to_owned(),
            name.to_owned(),
            tracing::Span::current(),
        );
        // Syncs the catalog, the field dictionary and each Shard's manifest: blocking file work.
        let altered = tokio::task::spawn_blocking(move || {
            span.in_scope(|| this.alter(&tenant, &name, alter))
        });
        let altered = altered
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))??;
        self.info(&altered).await
    }

    /// The Collection altered, or as it is when the alter changes nothing.
    fn alter(
        &self,
        tenant: &str,
        name: &str,
        alter: CollectionAlter,
    ) -> Result<Collection, ApiError> {
        let tenant_id = self.serving(tenant)?;
        let _change = lock(&self.changes);
        let catalog = self.catalog.snapshot();
        let current = (catalog.collection(tenant_id, name))
            .filter(|c| c.state == CollectionState::Active)
            .ok_or_else(|| ApiError::NotFound(format!("no Collection `{name}`")))?;
        let refuse = |why: String| Err(ApiError::InvalidRequest(why));
        let mut altered = current.clone();
        for field in &alter.drop_fields {
            if alter.put_fields.contains_key(field) {
                return refuse(format!("field `{field}` is both put and dropped"));
            }
            if altered.fields.remove(field).is_some() {
                altered.dropped_fields.insert(field.clone());
            } else if !current.dropped_fields.contains(field) {
                // Dropping a dropped field again changes nothing: a retry is safe.
                return refuse(format!("field `{field}` is not declared"));
            }
        }
        for (field, decl) in alter.put_fields {
            if altered.dropped_fields.contains(&field) {
                return Err(ApiError::FieldDropped(field));
            }
            // Its stored documents hold the field's values where the old declaration put
            // them: a vector beside the payload, anything else inside it.
            let moved = |old: &FieldDecl| {
                old.vector != decl.vector || old.multi_vector != decl.multi_vector
            };
            if (current.fields.get(&field)).is_some_and(moved) {
                return Err(ApiError::VectorFixed(field));
            }
            altered.fields.insert(field, decl);
        }
        CollectionDecl::validate_fields(&altered.fields)?;
        // Every name ever declared holds a field id for good.
        if altered.fields.len() + altered.dropped_fields.len() > MAX_FIELD_IDS {
            return refuse(format!(
                "the Collection has used its {MAX_FIELD_IDS} field names, dropped ones included"
            ));
        }
        if altered == *current {
            return Ok(altered);
        }
        let mut next = Catalog::clone(&catalog);
        next.version += 1;
        altered.version = next.version;
        for c in next.collections.iter_mut().filter(|c| c.id == altered.id) {
            *c = altered.clone();
        }
        // The change is committed by this write; the reconcile after it is finished at the
        // next start if the process stops first.
        self.catalog
            .commit(next)
            .map_err(|e| ApiError::Internal(format!("committing the catalog: {e}")))?;
        self.reconcile(&altered);
        self.serving(tenant)?;
        tracing::info!(collection = %altered.name, collection_id = %altered.id, version = altered.version, "Collection altered");
        Ok(altered)
    }

    /// The reconcile of a Collection that is hosted already: resolves the declared names to
    /// field ids, brings each Shard's Schema into line with the declaration, then puts a host
    /// with the new codec in place, over the same Shards. A Shard that could not be brought
    /// into line is reported as not open: the Server stops serving, and the reconcile at its
    /// next start finishes the change.
    pub(super) fn realign(&self, c: &Collection, host: &CollectionHost) {
        let names: Vec<&str> = c.fields.keys().map(String::as_str).collect();
        let ids = (host.fields.resolve(&names)).map_err(|e| format!("field dictionary: {e}"));
        let mut aligned = ids.is_ok();
        for (range, shard) in c.shards.iter().zip(&host.shards) {
            let applied = match &ids {
                Ok(ids) => {
                    let definitions = c.definitions(ids);
                    align(&shard.shard, ids, &definitions)
                        .and_then(|()| shard.add_vectors(&definitions, &self.engine_config))
                }
                Err(cause) => Err(cause.clone()),
            };
            let Err(cause) = applied else { continue };
            let cause = format!(
                "the Collection's catalog version {} is not applied: {cause}",
                c.version
            );
            tracing::error!(collection = %c.name, collection_id = %c.id, shard = range.shard_id, cause, "the Shard's Schema is not in line with the catalog");
            shard.not_open();
            lock(&self.not_open).push(NotOpen {
                collection: c.name.clone(),
                collection_id: c.id,
                shard: range.shard_id,
                cause,
            });
            aligned = false;
        }
        if let (true, Ok(ids)) = (aligned, ids) {
            let host = CollectionHost {
                fields: Arc::clone(&host.fields),
                codec: Codec::new(&c.fields, &ids),
                shards: host.shards.clone(),
            };
            lock(&self.hosts).insert(c.id, Arc::new(host));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use serde_json::{json, Value};
    use std::path::Path;
    use std::time::{Duration, Instant};
    use thoth_engine::fs::RealFs;
    use thoth_engine::search::{FieldBoost, Filter, FilterValue, Query, TextQuery};

    /// A Server whose Packs seal, and whose Segments are built from them, within a moment.
    fn open(dir: &Path) -> Arc<Coordinator> {
        let mut config = Config::default();
        config.server.data_dir = dir.to_owned();
        config.engine.log.seal_age = Duration::from_millis(100);
        config.engine.log.maintenance_interval = Duration::from_millis(50);
        // The test calls the coordinator directly, so no key is ever presented.
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.validate().unwrap();
        Arc::new(Coordinator::open(Arc::new(RealFs), &config).unwrap())
    }

    fn wait(what: &str, mut done: impl FnMut() -> bool) {
        let started = Instant::now();
        while !done() {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "waiting until {what}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn block_on<T>(call: impl std::future::Future<Output = T>) -> T {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        rt.unwrap().block_on(call)
    }

    /// The one Collection's host; it has one Shard.
    fn host(c: &Coordinator) -> Arc<CollectionHost> {
        lock(&c.hosts).values().next().cloned().unwrap()
    }

    /// Stores `fields` under `pk` and returns the document's Seq.
    fn put(c: &Coordinator, pk: &str, fields: &Value) -> Result<u64, ApiError> {
        let document = serde_json::from_value(json!({ "fields": fields })).unwrap();
        block_on(c.put_document(("default", "notes", pk), None, document)).map(|w| w.seq)
    }

    fn alter(c: &Coordinator, alter: Value) -> Result<Collection, ApiError> {
        c.alter("default", "notes", serde_json::from_value(alter).unwrap())
    }

    fn wait_active(c: &Coordinator, field: &str) {
        wait(&format!("`{field}` is active"), || {
            let info = block_on(c.info(&c.catalog().collections[0])).unwrap();
            info.fields[field].index_state == Some("active")
        });
    }

    /// Waits until the Shard's Segments cover `seq`: until then a definition has nothing to
    /// backfill there, and a search does not see the document.
    fn wait_indexed(c: &Coordinator, seq: u64) {
        wait("the Segments cover the documents", || {
            host(c).shards[0].shard.pin().manifest().segment_coverage() >= seq
        });
    }

    fn field_id(c: &Coordinator, field: &str) -> u16 {
        host(c).fields.id(field).unwrap()
    }

    /// The Seqs of the documents that hold `words` in `field`, or that match `filter`.
    fn matched(c: &Coordinator, text: Option<(&str, &str)>, filter: Option<Filter>) -> Vec<u64> {
        let text = text.map(|(field, words)| TextQuery {
            text: words.into(),
            fields: vec![FieldBoost {
                field_id: field_id(c, field),
                boost: 1.0,
            }],
        });
        let query = Query {
            text,
            filter,
            top_k: 100,
            ..Default::default()
        };
        let host = host(c);
        let shard = &host.shards[0];
        let found = (shard.searcher.search(&shard.shard.search_view(), &query)).unwrap();
        assert!(!found.incomplete);
        let mut seqs: Vec<u64> = found.hits.iter().map(|h| h.doc_key.put_seq).collect();
        seqs.sort_unstable();
        seqs
    }

    #[test]
    fn definitions_added_over_stored_documents_are_backfilled_and_skip_the_values_that_do_not_fit()
    {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path());
        let notes = json!({ "name": "notes", "fields": { "body": {}, "kind": {} } });
        c.create("default", serde_json::from_value(notes).unwrap())
            .unwrap();
        // Both fields are stored, not indexed: they take any JSON.
        let stored = [
            json!({ "body": "disk first search", "kind": "a" }),
            json!({ "body": ["on disk", "in arrays"], "kind": ["a", "b"] }),
            json!({ "body": "vector quantization", "kind": 7 }),
            json!({ "body": 42, "kind": true }),
            json!({ "body": { "nested": "disk" }, "kind": { "nested": "a" } }),
            json!({ "body": true, "kind": [["a"]] }),
            json!({ "body": null }),
        ];
        let seqs: Vec<u64> = (stored.iter().enumerate())
            .map(|(i, fields)| put(&c, &format!("doc-{i}"), fields).unwrap())
            .collect();
        wait_indexed(&c, seqs[6]);

        // A text definition and a filter definition over them: the alter succeeds, both reach
        // active, and Backfill skipped the values that do not fit.
        let both = json!({ "put_fields": { "body": { "text": {} }, "kind": { "filter": true } } });
        assert_eq!(alter(&c, both.clone()).unwrap().version, 2);
        assert_eq!(alter(&c, both).unwrap().version, 2, "the same alter again");
        wait_active(&c, "body");
        wait_active(&c, "kind");
        let disk = |c: &Coordinator| matched(c, Some(("body", "disk")), None);
        let kind = |c: &Coordinator, value: FilterValue| {
            let field_id = field_id(c, "kind");
            matched(c, None, Some(Filter::Eq { field_id, value }))
        };
        assert_eq!(disk(&c), [seqs[0], seqs[1]]);
        assert_eq!(kind(&c, FilterValue::Text("a".into())), [seqs[0], seqs[1]]);
        assert_eq!(kind(&c, FilterValue::Int(7)), [seqs[2]]);
        assert_eq!(kind(&c, FilterValue::Bool(true)), [seqs[3]]);

        // Documents written after the alter are checked against it, and indexed.
        let unfit = put(&c, "doc-7", &json!({ "body": 42 }));
        assert!(
            matches!(unfit, Err(ApiError::InvalidRequest(_))),
            "{unfit:?}"
        );
        let later = put(&c, "doc-7", &json!({ "body": "disk again", "kind": "b" })).unwrap();
        wait_indexed(&c, later);
        assert_eq!(disk(&c), [seqs[0], seqs[1], later]);

        // Another analyzer replaces the text definition: the engine retires the old one once
        // the new one is Active.
        let body = field_id(&c, "body");
        let of_body = |c: &Coordinator| {
            let schema = host(c).shards[0].shard.schema();
            let live = schema.live().filter(|i| i.definition.field_id == body);
            live.map(|i| i.definition_id).collect::<Vec<u64>>()
        };
        let replaced = of_body(&c);
        alter(
            &c,
            json!({ "put_fields": { "body": { "text": { "stemmer": null } } } }),
        )
        .unwrap();
        wait_active(&c, "body");
        wait("the replaced definition is retired", || {
            of_body(&c).len() == 1
        });
        assert_ne!(of_body(&c), replaced);
        assert_eq!(disk(&c), [seqs[0], seqs[1], later]);

        // A dropped field is orphaned, its definition retired, and a get stops returning it.
        let kind_id = field_id(&c, "kind");
        let dropped = |c: &Coordinator| {
            let schema = host(c).shards[0].shard.schema();
            !schema.fields.contains(&kind_id)
                && schema.live().all(|i| i.definition.field_id != kind_id)
        };
        let altered = alter(&c, json!({ "drop_fields": ["kind"] })).unwrap();
        assert_eq!(
            (altered.version, altered.fields.contains_key("kind")),
            (4, false)
        );
        assert!(dropped(&c));
        let got = block_on(c.get_document(("default", "notes", "doc-0"), false)).unwrap();
        assert_eq!(got.fields.keys().collect::<Vec<_>>(), ["body"]);
        let again = alter(&c, json!({ "put_fields": { "kind": {} } }));
        assert_eq!(again, Err(ApiError::FieldDropped("kind".into())));

        // A restart brings nothing back: the reconcile registers what the catalog declares.
        let live = of_body(&c);
        drop(c);
        let c = open(dir.path());
        assert_eq!(c.not_open(), []);
        assert!(dropped(&c));
        assert_eq!(of_body(&c), live);
        wait_active(&c, "body");
        assert_eq!(disk(&c), [seqs[0], seqs[1], later]);
    }
}

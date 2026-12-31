//! Alter Collection: fields declared, declared anew or dropped. The change is committed by its
//! write to the Catalog's log; each Node's reconcile then applies it to the Schema of each
//! Replica it holds and swaps the Collection's host for one whose codec knows the new fields.
//! A new definition serves once the Catalog activates it: when every Node holding a Replica has
//! reported it `Active` on each (clustering design section 7.2), or, for a replicated
//! Collection, when each Shard's Primary Replica and enough of its Replicas have (replication
//! design section 9, "Schema activation").
use super::{catalog_error, ApiError, CollectionDecl, CollectionInfo, Coordinator};
use crate::catalog::{CatalogError, Change, Collection, FieldDecl};
use crate::codec::Codec;
use crate::host::{align, CollectionHost};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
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

impl CollectionAlter {
    /// `current` as the alter leaves it, if it may be made on it.
    fn made_on(self, current: &Collection) -> Result<Collection, ApiError> {
        let refuse = |why: String| Err(ApiError::InvalidRequest(why));
        let mut altered = current.clone();
        for field in &self.drop_fields {
            if self.put_fields.contains_key(field) {
                return refuse(format!("field `{field}` is both put and dropped"));
            }
            if altered.fields.remove(field).is_some() {
                altered.dropped_fields.insert(field.clone());
            } else if !current.dropped_fields.contains(field) {
                // Dropping a dropped field again changes nothing: a retry is safe.
                return refuse(format!("field `{field}` is not declared"));
            }
        }
        for (field, decl) in self.put_fields {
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
        Ok(altered)
    }
}

impl Coordinator {
    /// Alters a Collection and returns once the change is committed to the catalog and applied
    /// to the Schema of every Replica, on each Node holding one; the other Nodes are waited for
    /// until nine tenths of the request deadline have passed, then the alter is answered 503
    /// with the change committed ([`Coordinator::placed_open`]). A new definition is then built
    /// by Backfill while the Collection keeps serving; the returned `index_state` and each later
    /// get report it. An alter that changes nothing returns the Collection as it is, once every
    /// Replica's Schema is.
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
        let until = std::time::Instant::now() + self.server.request_deadline * 9 / 10;
        // Syncs the catalog, the field dictionary and each Shard's manifest: blocking file work.
        let altered = tokio::task::spawn_blocking(move || {
            span.in_scope(|| {
                let altered = this.alter(&tenant, &name, alter, until)?;
                let altered_changed = ("altered", "changed", "alter");
                this.placed_open(&altered, until, altered_changed)?;
                // As the other Nodes' reports left it meanwhile.
                this.applied_collection(altered.id)
            })
        });
        let altered = altered
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))??;
        self.info(&altered).await
    }

    /// The Collection altered, or as it is when the alter changes nothing; its waits for
    /// `changes` and its commit end by `until`.
    fn alter(
        &self,
        tenant: &str,
        name: &str,
        alter: CollectionAlter,
        until: std::time::Instant,
    ) -> Result<Collection, ApiError> {
        let tenant_id = self.serving(tenant)?;
        let (id, changed) = self.alter_held(tenant_id, name, alter, until)?;
        // Its Replicas here may wait for this Node's reconcile of a change another made. It
        // reports what they hold Active already, as on a Collection without documents: alone, the
        // Node activates it before the alter returns; out of `changes`, as every report.
        // Past the commit, so its 503 says the alter is made.
        self.reconcile_reported(Some(until)).map_err(|_| {
            ApiError::ClusterUnavailable("the alter is committed, but this Node's reconcile of it waited for the changes before it until the deadline, its reports not made yet; sending it again is safe".into())
        })?;
        self.serving(tenant)?;
        let altered = self.applied_collection(id)?;
        if changed {
            tracing::info!(collection = %altered.name, collection_id = %altered.id, version = altered.version, "Collection altered");
        }
        Ok(altered)
    }

    /// Checks the alter against this Node's Catalog and commits it, under `changes`: the
    /// Collection's id, and whether the alter changed it. Made anew, by `until`, on the
    /// Collection as another change left it meanwhile, made through another Node, rather than
    /// undoing that one ([`Change::Alter`]'s `read`); one that changes nothing changes nothing of
    /// the Collection as the cluster holds it ([`Coordinator::read_fresh_by`]).
    fn alter_held(
        &self,
        tenant_id: u64,
        name: &str,
        alter: CollectionAlter,
        until: std::time::Instant,
    ) -> Result<(uuid::Uuid, bool), ApiError> {
        self.read_fresh_by(until)?;
        let _change = self.changes_by(until)?;
        let mut current = self.listed_here(tenant_id, name)?;
        loop {
            let altered = alter.clone().made_on(&current)?;
            if altered == current {
                return Ok((current.id, false));
            }
            // The change is committed by its write to the Catalog's log; the reconcile after it
            // is finished at the next start if the process stops first.
            let change = Change::Alter {
                id: current.id,
                read: self.catalog.snapshot().read(current.version),
                fields: altered.fields,
                dropped_fields: altered.dropped_fields,
            };
            let Err(refused) = self.commit_by(change, until) else {
                self.reconcile_placed();
                return Ok((current.id, true));
            };
            // This Node applied what refused it: the Collection it lists now is the later one.
            let now = match refused {
                CatalogError::Refused(_) => self.listed_here(tenant_id, name)?,
                e => return Err(catalog_error(e)),
            };
            if (now.id, now.version) == (current.id, current.version) {
                return Err(catalog_error(refused));
            }
            current = now;
        }
    }

    /// The reconcile of a Collection that is hosted already: writes its field dictionary's
    /// local copy from the catalog, brings each Shard's Schema into line with the declaration,
    /// then puts a host with the new codec in place, over the same Shards. A Shard that could
    /// not be brought into line is reported as not open: the Server stops serving, and the
    /// reconcile at its next start finishes the change.
    pub(super) fn realign(&self, c: &Collection, host: &CollectionHost) {
        let ids = self.local_dictionary(c, &host.fields);
        let mut aligned = ids.is_ok();
        for shard in &host.shards {
            let applied = match &ids {
                Ok(ids) => {
                    let definitions = c.definitions(ids);
                    let caught_up = self.caught_up.load(Ordering::SeqCst);
                    align(&shard.shard, ids, &definitions, &c.active, caught_up)
                        .and_then(|()| shard.add_vectors(&definitions, &self.engine_config))
                }
                Err(cause) => Err(cause.clone()),
            };
            let Err(cause) = applied else { continue };
            let cause = format!(
                "the Collection's catalog version {} is not applied: {cause}",
                c.version
            );
            tracing::error!(collection = %c.name, collection_id = %c.id, shard = shard.identity.shard_id, cause, "the Shard's Schema is not in line with the catalog");
            shard.not_open();
            self.list_not_open(c, shard.identity.shard_id, cause, false);
            aligned = false;
        }
        if let (true, Ok(ids)) = (aligned, ids) {
            let host = CollectionHost {
                fields: Arc::clone(&host.fields),
                codec: Arc::new(Codec::new(&c.fields, &ids)),
                shards: host.shards.clone(),
            };
            super::put_host(&self.hosts, c.id, host);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::coordinator::{far, lock};
    use crate::host::ShardHost;
    use serde_json::{json, Value};
    use std::path::Path;
    use std::time::{Duration, Instant};
    use thoth_engine::fs::RealFs;
    use thoth_engine::schema::IndexState;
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
        c.alter(
            "default",
            "notes",
            serde_json::from_value(alter).unwrap(),
            far(),
        )
    }

    /// What the reconcile thread does at each look, which this Server, made without one, does
    /// not run by itself: reconcile, and report the definitions its Replicas hold Active.
    fn follow(c: &Coordinator) {
        c.reconcile_reported(None).unwrap();
    }

    fn wait_active(c: &Coordinator, field: &str) {
        wait(&format!("`{field}` is active"), || {
            follow(c);
            let info = block_on(c.info(&c.catalog().collections[0])).unwrap();
            info.fields[field].index_state == Some("active")
        });
    }

    /// Waits until the Shard's Segments cover `seq` and its visibility worker consumed it: until
    /// then a definition has nothing to backfill there, or a search does not see the document.
    fn wait_indexed(c: &Coordinator, seq: u64) {
        wait("the documents indexed and visible", || {
            let m = host(c).shards[0].shard.pin().manifest().clone();
            (m.segment_coverage()).min(m.derived_checkpoints.visibility_seq) >= seq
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
        c.create("default", serde_json::from_value(notes).unwrap(), far())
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
        let first = alter(&c, both.clone()).unwrap();
        assert_eq!(first.version, 2);
        let again = alter(&c, both).unwrap();
        assert_eq!(again.fields, first.fields, "the same alter again");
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

        // Another analyzer replaces the text definition: the old one is retired once the
        // Catalog activates the new one.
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
            follow(&c);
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
        assert!(!altered.fields.contains_key("kind"));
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

    /// The pks a search of `words` in `field` finds, through the Coordinator: every Shard, the
    /// definitions the Catalog says are active.
    fn found(c: &Coordinator, field: &str, words: &str) -> Result<Vec<String>, ApiError> {
        let request = json!({
            "text": { "query": words, "fields": [{ "field": field }] },
            "top_k": 100
        });
        let request = serde_json::from_value(request).unwrap();
        let found = block_on(c.search(("default", "notes"), request))?;
        let mut pks: Vec<String> = found.hits.into_iter().map(|h| h.document.pk).collect();
        pks.sort_unstable();
        Ok(pks)
    }

    /// The Catalog decides which definition a search reads (clustering design section 7.2): a
    /// definition every Shard holds Active serves only from the Catalog change that activates
    /// it, and a replacement takes over from its predecessor at that change on every Shard.
    #[test]
    fn a_definition_serves_from_the_catalog_change_that_activates_it_on_every_shard_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path());
        let notes = json!({ "name": "notes", "shards": 2,
            "fields": { "body": { "text": {} }, "kind": {} } });
        c.create("default", serde_json::from_value(notes).unwrap(), far())
            .unwrap();
        // Four on each Shard: the Collection's id, drawn anew, decides where a document goes.
        let placed = c.catalog().collections[0].clone();
        let mut pks: Vec<String> = (0..2)
            .flat_map(|shard| {
                let on = |pk: &String| placed.shard_of(pk.as_bytes()) == shard;
                let pks = (0..).map(|i| format!("doc-{i}"));
                pks.filter(on).take(4).collect::<Vec<_>>()
            })
            .collect();
        pks.sort_unstable();
        // Stemmed, `searching` finds `search` too; unstemmed, only itself.
        for (i, pk) in pks.iter().enumerate() {
            let body = ["search engines", "searching engines"][i % 2];
            put(&c, pk, &json!({ "body": body, "kind": "alpha" })).unwrap();
        }
        wait("the Segments of both Shards hold every document", || {
            found(&c, "body", "searching").is_ok_and(|f| f == pks)
        });
        let host = host(&c);
        assert_eq!(host.shards.len(), 2);
        for shard in &host.shards {
            assert!(shard.shard.pin().manifest().segment_coverage() > 0);
        }

        // The replacement and the new definition are registered on Shards with Segments: not
        // Active there, so not reported, and the Catalog activates neither.
        let alter_both = json!({ "put_fields": {
            "body": { "text": { "stemmer": null } }, "kind": { "text": {} } } });
        let altered = alter(&c, alter_both).unwrap();
        let ids = altered.declared_ids().unwrap();
        let declared = altered.definitions(&ids);
        let stemmed = (altered.active.iter())
            .find(|a| a.field_id == ids[0])
            .unwrap()
            .definition_id();
        assert!(declared.iter().all(|d| !altered.active.contains(d)));
        let both_active = |s: &Arc<ShardHost>| {
            let states = crate::shard_ops::index_states(s);
            (declared.iter()).all(|d| states.contains(&(d.definition_id(), IndexState::Active)))
        };
        wait("every Shard holds both Active", || {
            host.shards.iter().all(both_active)
        });

        // Active on every Shard, yet not for the Collection: the search reads the stemmed
        // definition on both Shards, and one of `kind` is not ready.
        assert_eq!(c.catalog().collections[0].version, altered.version);
        assert_eq!(found(&c, "body", "searching").unwrap(), pks);
        assert!(matches!(
            found(&c, "kind", "alpha"),
            Err(ApiError::IndexNotReady(_))
        ));
        let info = block_on(c.info(&c.catalog().collections[0])).unwrap();
        for field in ["body", "kind"] {
            assert_eq!(
                info.fields[field].index_state,
                Some("backfilling"),
                "{field}"
            );
        }

        // The reconcile thread's look reports both: one Catalog change activates them, and
        // the stemmed definition leaves every Shard at that version.
        follow(&c);
        let catalog = c.catalog();
        let activated = &catalog.collections[0];
        assert_eq!(activated.version, altered.version + 1);
        assert_eq!(activated.active, declared);
        let odd: Vec<String> = pks.iter().skip(1).step_by(2).cloned().collect();
        assert_eq!(found(&c, "body", "searching").unwrap(), odd);
        assert_eq!(found(&c, "kind", "alpha").unwrap(), pks);
        for shard in &host.shards {
            let schema = shard.shard.schema();
            assert!(schema.live().all(|i| i.definition_id != stemmed));
        }
        let info = block_on(c.info(activated)).unwrap();
        for field in ["body", "kind"] {
            assert_eq!(info.fields[field].index_state, Some("active"), "{field}");
        }
    }

    /// thoth-ng-5eyq.69: a Node reports the definitions its Replicas hold Active only from a
    /// Catalog it reconciled to. A newer one may place here a Replica not open yet, as a Move's
    /// destination, which a report built from the Replicas open would leave out.
    #[test]
    fn definitions_are_reported_only_from_a_catalog_the_node_reconciled_to() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path());
        let notes = json!({ "name": "notes", "fields": { "body": {}, "kind": {} } });
        c.create("default", serde_json::from_value(notes).unwrap(), far())
            .unwrap();
        let seq = put(&c, "doc-0", &json!({ "body": "disk first search" })).unwrap();
        wait_indexed(&c, seq);
        // Over a Segment, the definition is not Active at the alter: not reported then.
        let text = json!({ "put_fields": { "body": { "text": {} } } });
        let altered = alter(&c, text).unwrap();
        let ids = altered.declared_ids().unwrap();
        let declared = altered.definitions(&ids);
        assert!(altered.active.is_empty());
        let shard = host(&c).shards[0].clone();
        wait("the Shard holds the definition Active", || {
            let states = crate::shard_ops::index_states(&shard);
            (declared.iter()).all(|d| states.contains(&(d.definition_id(), IndexState::Active)))
        });

        // The Catalog changes, and this Node has not reconciled to it yet: no report.
        let mut fields = altered.fields.clone();
        fields.insert("extra".into(), FieldDecl::default());
        let dropped_fields = altered.dropped_fields.clone();
        let change = Change::Alter {
            id: altered.id,
            read: None,
            fields,
            dropped_fields,
        };
        c.catalog.commit(change).unwrap();
        assert!(c.catalog().version > c.catalog.reconciled());
        c.report_placed();
        let unreported = &c.catalog().collections[0];
        assert!(unreported.reported.is_empty() && unreported.active.is_empty());

        // Its reconcile reports it, and the Catalog activates it.
        follow(&c);
        assert_eq!(c.catalog().collections[0].active, declared);
    }

    /// thoth-ng-5eyq.101: a Node that has yet to catch up holds back a Shard it gave up, hosting the
    /// other of the Collection. It reports no definition Active meanwhile, as its report counts for
    /// both; it does once it has caught up and that Shard, open, holds the definition too.
    #[test]
    fn no_definition_is_reported_while_a_shard_placed_here_is_held_back() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path());
        let notes = json!({ "name": "notes", "shards": 2, "fields": { "body": {} } });
        c.create("default", serde_json::from_value(notes).unwrap(), far())
            .unwrap();
        let given_up = c.catalog().collections[0].clone();
        c.remove_replicas(&given_up, &[2]).unwrap();
        c.caught_up.store(false, Ordering::SeqCst);
        c.catalog.forget_caught_up();
        let text = json!({ "put_fields": { "body": { "text": {} } } });
        alter(&c, text).unwrap();
        follow(&c);
        assert_eq!(host(&c).shards.len(), 1);
        let waiting = c.waiting();
        assert!(waiting[0].starts_with("Shard 2 of"), "{waiting:?}");
        let held = &c.catalog().collections[0];
        assert!(
            held.reported.is_empty() && held.active.is_empty(),
            "{held:?}"
        );

        c.catalog.has_caught_up();
        wait("both report it", || {
            follow(&c);
            c.catalog().collections[0].active.len() == 1
        });
        assert_eq!(host(&c).shards.len(), 2);
    }

    /// A Node's field dictionary that names a field the Catalog does not, as one an alter added
    /// before a start on an older Catalog, is left as it is until the Node has caught up, and
    /// refused from then on: a recovery took that alter back. Whatever the Catalog names by that
    /// field's id then is refused too, caught up or not, so no document's value is read under
    /// another field's name (thoth-ng-5eyq.101).
    #[test]
    fn a_field_dictionary_ahead_of_the_catalog_is_refused_once_its_node_has_caught_up() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(dir.path());
        let notes = json!({ "name": "notes", "fields": { "body": {} } });
        c.create("default", serde_json::from_value(notes).unwrap(), far())
            .unwrap();
        let (mut notes, fields) = (c.catalog().collections[0].clone(), host(&c).fields.clone());
        let ahead = ["body", "lost"].map(String::from);
        fields.extend(&ahead).unwrap();
        let read = |notes: &Collection, caught_up| {
            c.caught_up.store(caught_up, Ordering::SeqCst);
            c.local_dictionary(notes, &fields)
        };
        assert_eq!(read(&notes, false), Ok(vec![0]));
        assert!(read(&notes, true).unwrap_err().contains("renumber"));
        notes.fields.insert("other".into(), FieldDecl::default());
        let ids = notes.field_ids.as_mut().unwrap();
        ids.insert("other".into(), 1);
        for caught_up in [false, true] {
            let refused = read(&notes, caught_up).unwrap_err();
            assert!(refused.contains("renumber"), "{refused}");
        }
        assert_eq!(fields.names(), ahead);
    }
}

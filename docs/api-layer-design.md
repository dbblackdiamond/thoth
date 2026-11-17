# Thoth API layer: design

Status: **draft 0.5**, 2026-11-16. Branch `feat/api-layer`, epic `thoth-ng-mzk2`.

The API layer is the process that hosts one Engine and exposes it to network clients. This document plans its surface and its implementation. It uses the vocabulary of `GLOSSARY.md`; section 19 lists the terms it would add.

## 1. Goal and scope

Seven calls on documents, and the Collection calls they depend on:

| # | Call | Engine primitive it lands on |
|---|------|------------------------------|
| 1 | Store a document | `Shard::append_batch` with one `Put` |
| 2 | Store a batch of documents | `Shard::append_batch`, one Batch per Shard touched |
| 3 | Get a document | `Shard::get(pk)` |
| 4 | Delete a document | `Shard::append_batch` with one `DeleteById` |
| 5 | Delete by filter | `visibility::submit_delete_job`, one Delete job per Shard |
| 6 | Search | `Searcher` over each Shard's `search_view()`, merged |
| 7 | Metrics for Prometheus | `Telemetry::snapshot()` |
| 8 | Create, get, list, alter and drop a Collection | none: the catalog is new (section 7) |

Not in v1, named so nobody assumes them: gRPC, the clustering layer itself (section 15 is what v1 does so that it can be added), changing a Collection's Shard count, quotas, pagination or cursors beyond `top_k`, the MaxSim rescore (the engine reports it `Unsupported` until thoth-ng-nre.7), embedding inference (clients send vectors).

## 2. Decisions so far

| Date | Decision |
|------|----------|
| 2026-11-16 | The API is HTTP with JSON bodies. gRPC was preferred with HTTP/JSON generated from it, as Go's grpc-gateway does, but Rust has no settled equivalent; gRPC can be added later as a second transport. |
| 2026-11-16 | Collections are created, altered and dropped through API calls in v1, not declared in a configuration file. |
| 2026-11-16 | The Shard count is a parameter of Collection creation, with a default. So v1 serves Collections of several Shards. |
| 2026-11-16 | Search ranking across Shards is exact for vector distance in v1: the engine gains a search entry point that returns each clause's list before fusion (section 9.3). |
| 2026-11-16 | A document field the Collection does not declare is refused. |
| 2026-11-16 | Dropping a Collection is asynchronous: it can take a long time. |
| 2026-11-16 | Delete by filter is exposed, as an occasional operation and not a frequent one. The API keeps the engine's asynchronous Delete job as it is and does not optimise for volume. |
| 2026-11-16 | v1 authentication is one configured Tenant and a static key. The final version supports per-Tenant keys, so nothing in v1 may assume one Tenant. |
| 2026-11-16 | A clustering layer comes later. The v1 design must leave room for it. |
| 2026-11-16 | Search uses the engine's default view (`search_view()`). A Revision killed by a mutation the visibility worker has not consumed yet can still be returned. No per-request option. |
| 2026-11-16 | When a Shard fails, the server turns unready and exits; its supervisor restarts it. Thoth runs mostly in Kubernetes, which restarts the pod. |
| 2026-11-16 | An unknown Delete job id is reported not found. Only a job in progress reads `pending`. This replaces an earlier answer that reported any unknown id as `pending`, and costs a fourth engine change (section 6.6). |
| 2026-11-16 | The admin port takes no key in v1. |
| 2026-11-16 | A dropping Collection keeps its name taken until the drop finishes, but does not count against the Tenant's Collection limit. A drop cannot be cancelled. |
| 2026-11-16 | Histograms are exported with `_sum`, as Prometheus expects; the engine's histogram gains a sum. |
| 2026-11-16 | TLS is terminated by a reverse proxy. The server speaks plain HTTP. |
| 2026-11-16 | The Shard host is written in `thoth-server`; the bench keeps its own copy. |
| 2026-11-16 | Collections per Tenant: 1 by default. The ceiling on Shards per Collection is set from benchmark results. |
| 2026-11-16 | Two listeners. `/metrics` is served on an admin port, which will also carry cluster operations. |

## 3. What sits between the calls and the engine

The engine's public surface is per Shard and speaks ids and bytes. The calls speak names and JSON. Six things are missing between them, and they are most of this layer's work:

1. **A catalog.** Nothing maps a Collection name to `(tenant_id, collection_id)`, its Shards, its fields or its Index definitions. `schema.rs` and `vector/trainer.rs` both carry a `shortcut:` waiting for one.
2. **A Shard host.** A serving Shard is a `Shard` plus a `Searcher` (text and filter definitions), one `VectorIndex` per vector field, and a `Deriver` on a `DerivedWorker` fed with all their builders. That wiring exists only in the bench today (`ShardRig`, `thoth-bench/src/soak.rs`).
3. **A document codec.** A payload is one CBOR map keyed by `u16` field id (ADR-0002), and vectors travel beside it as inline vectors. Clients send JSON with field names. The Collection's field dictionary (`FieldDictionaryStore`) does the name-to-id part.
4. **Hit hydration.** `Results.hits` are `(DocKey, score)`. A client wants its Primary key and fields back. `SearchView::read_frames` reads the Puts through the same pin.
5. **Routing.** Primary key to Shard for calls 1 to 4, fan-out and merge for 5 and 6 (section 9).
6. **Prometheus rendering.** The registry and its log-linear histograms exist; `MetricsSnapshot`'s `Display` is a private line format, not the exposition format.

## 4. Shape of the layer

A new workspace crate, `thoth-server`: a library and one binary. `thoth-engine` stays a library with no network code.

```text
client ── HTTP/JSON ──▶ thoth-server
Prometheus, kubelet ──▶   admin        /metrics, liveness and readiness probes (its own port)
                          http         routes, JSON, limits, error mapping
                          coordinator  authenticate, look up the Collection, encode, route,
                                       fan out, merge
                          shard ops    one function per Shard-local operation
                          host         per Shard: Shard + Searcher + VectorIndex(es) + DerivedWorker
                          catalog      Collections: name -> ids, Shards, fields, Index definitions
                        thoth-engine (one Engine per process)
```

Two seams matter, and neither is a trait:

- **HTTP handlers are thin.** Each call is a plain async function of the coordinator that takes and returns plain structs. The handler only parses, calls it and maps the result. A gRPC transport added later calls the same functions.
- **The coordinator never touches a `Shard`.** It calls shard ops: `append`, `get`, `submit_delete_job`, `delete_job_state`, `search_clauses`, `fetch`. A shard op takes a Shard and plain data and returns plain data, with no in-process handle in either. In v1 a shard op is a function call; in a cluster it becomes an internal RPC to the node that holds the Shard, and the coordinator does not change (section 15).

**Engine changes this needs.** Four, all additive:

1. A Prometheus text rendering of `MetricsSnapshot` in `telemetry.rs`, because the histogram buckets are private there, and a running sum in `BoundedHistogram` for `_sum` (section 13).
2. A search entry point that returns each ranked clause's list with its native score (BM25 score, vector distance) before fusion. Today `Searcher::search` fuses inside the Shard and a hit carries only its RRF score, which cannot be merged across Shards without losing results (section 9.3). The lists already exist at `search/exec.rs`, just before the `rrf` call.
3. Removing a closed Shard's `ops`, `pk` and `vis` keyspaces from the Engine's fjall Database, for dropping a Collection (section 6.8). fjall has `Database::delete_keyspace`; the Engine does not expose it.
4. A read-only lookup of whether a Shard's Operation directory holds a Delete job's Op id, for telling a queued job from an unknown one (section 6.6). The directory has the lookup internally (`OpDirectory::lookup`); it is not public.

Everything else is already public: `append_batch`, `get`, `submit_delete_job`, `search_view`, `read_frames`, the pinned manifest's `visibility` and `schema`, `Shard::add_index` and `drop_index`, `FieldDictionaryStore`, `hybrid::rrf`.

The host is written in `thoth-server` from the bench's `ShardRig`; the bench keeps its copy, so this work does not touch code the benchmarking uses.

**New dependencies.** An HTTP server (proposed: `axum`, on the tokio the engine already uses), tokio's `rt-multi-thread`, `net` and `signal` features, and `serde_json` (already pinned). All pinned exactly, as the workspace does.

### 4.1 Listeners and lifecycle

Two listeners, each with its own bind address:

- **The API port** serves every call of section 6 except metrics. It requires the API key (section 14) and sits behind the reverse proxy that terminates TLS.
- **The admin port** serves `GET /metrics`, a liveness probe and a readiness probe. It is for the cluster's own network: Prometheus and the kubelet reach it, clients do not. In v1 everything on it is read-only and it takes no key. Cluster operations will be added to this port later, and they will need authentication of their own before they are.

Lifecycle, written for Kubernetes but not dependent on it:

- **Start.** Open the Engine, load the catalog, reconcile every Collection (section 7). The readiness probe fails until that is done; the liveness probe passes as soon as the process is up, so a long recovery is not killed.
- **A failed Shard.** `AppendError::Failed` or a stopped writer means the Shard must be reopened. The server does not reopen in place: it fails readiness, logs the cause, and exits non-zero. The supervisor restarts it and the engine's open path does the recovery it is tested for. One failed Shard therefore restarts every Collection in the process.
- **Stop.** On SIGTERM: fail readiness, stop accepting requests, let requests in flight finish up to a deadline, then drop the hosts so each Shard's writer drains its queue.
- **Data.** One process owns one data directory, on a persistent volume. Two processes on one directory are refused by the engine's own open checks, not by this layer.

## 5. The contract

HTTP/1.1, JSON request and response bodies, paths versioned under `/v1`. Section 6 is the contract until the first endpoints exist. From then on it is an OpenAPI file checked into the repository, and the HTTP tests exercise the server against it.

Conventions that hold for every call:

- **Op id.** Every mutating call takes an optional `Op-Id` header (at most 128 bytes, `MAX_OP_ID_BYTES`): the Op id. A retry with the same Op id and the same content returns the first outcome without appending; the same Op id with other content is a conflict. Without the header the server generates one, and a retry is then a new Batch. Op ids starting with the engine's reserved prefix are refused.
- **Primary key.** A UTF-8 string of at most 512 bytes (`MAX_PK_BYTES`), percent-encoded in paths.
- **Numbers.** JSON integers within the signed 64-bit range are stored and returned as integers, exactly. Other numbers are 64-bit floats.
- **Errors.** One body shape (section 11).

Keeping gRPC possible costs two rules now: every request and response is a plain struct that a protobuf message could mirror, and a header carries nothing but the Op id and the credential, which map to gRPC metadata. How arbitrary field values would travel in protobuf is a question for that day, not this one.

## 6. The calls

### 6.1 Documents on the wire

```json
{ "pk": "doc-1",
  "fields":  { "title": "Disk-first search", "year": 2024, "tags": ["search", "disk"] },
  "vectors": { "embedding": [0.12, -0.03] } }
```

`fields` is the payload: any JSON, under declared top-level names. `vectors` holds the document's vectors by field name, apart from the payload as the engine stores them: an array of numbers for a vector field, an array of such arrays for a multi-vector field.

### 6.2 Store a document

```text
PUT /v1/collections/{collection}/documents/{pk}
{ "fields": {...}, "vectors": {...} }

200 { "shard": 3, "seq": 1042 }
```

An upsert: it creates a new Revision and supersedes the Current revision. `(shard, seq)` is the new Revision's DocKey. The response is sent once the Batch is in the Committed prefix.

### 6.3 Store a batch of documents

```text
POST /v1/collections/{collection}/batches
{ "documents": [ {"pk": "doc-1", "fields": {...}}, {"pk": "doc-2", "fields": {...}} ] }

200 { "shards": [ { "shard": 1, "first_seq": 2000, "last_seq": 2003, "documents": 2 },
                  { "shard": 3, "first_seq": 880,  "last_seq": 882,  "documents": 1 } ] }
```

At most 10,000 documents and 64 MiB encoded per request (`MAX_BATCH_RECORDS`, `MAX_BATCH_BYTES`); a lower configured limit applies first. The request becomes one engine Batch per Shard it touches, each atomic. Section 9.2 says what that means for the request as a whole.

The server decodes the `documents` array one element at a time, encoding each document as it goes, so it never builds a JSON tree of the whole request (section 12).

Puts only in v1. The engine's Batch also carries `DeleteById`; a `deletes` member can be added to the request without breaking this shape.

What the same Primary key twice in one request does is not checked yet; the slice that builds this call pins it with a test.

### 6.4 Get a document

```text
GET /v1/collections/{collection}/documents/{pk}[?vectors=true]

200 { "pk": "doc-1", "shard": 3, "seq": 1042, "fields": {...} }
404
```

The Current revision, or not found if the key was never written or is deleted. Reads its own writes: the PK directory applies a Batch before it is acknowledged. Vectors are left out unless asked for, and come back as stored: f16, so not bit-identical to what was sent.

### 6.5 Delete a document

```text
DELETE /v1/collections/{collection}/documents/{pk}

200 { "shard": 3, "seq": 1043 }
```

A one-mutation Batch holding a `DeleteById`. It succeeds whether or not the key existed: the engine does not report it, and a get-then-delete would race.

### 6.6 Delete by filter

```text
POST /v1/collections/{collection}/delete-jobs
{ "filter": { "and": [ {"eq": {"field": "lang", "value": "fr"}}, {"range": {"field": "year", "lt": 2020}} ] } }

202 { "job_id": "9f3c2a1e5b7d4c80", "state": "pending" }

GET /v1/collections/{collection}/delete-jobs/{job_id}
200 { "job_id": "9f3c2a1e5b7d4c80", "state": "pending" | "completed" | "aborted", "resolved": 1200 }
404
```

Asynchronous by the engine's design (ADR-0006, INVARIANTS VG5): the call appends a `DeleteByFilter` command to every Shard of the Collection and returns; each Shard's visibility worker resolves it. On each Shard it deletes the Revisions that match and were live at that Shard's Snapshot cut, the Seq just before the command. A document put after the cut is never touched. Within a Shard no partial job is ever visible; across Shards the job completes Shard by Shard (section 9.4).

A **filter** only, never a ranked query: a text or vector clause has no "all matches" to delete. The filter grammar is the search filter's.

The job id is 64 bits, derived from the Op id (`BLAKE3(op_id)`, first 8 bytes), so a retry with the same Op id names the same job on every Shard and the engine deduplicates it.

Two properties the API must respect:

- Jobs on a Shard run FIFO and each costs manifest publications. `VisibilityState.completed_jobs` keeps every job id that ever ran and is never pruned. That fits the decided use, occasional bulk deletes. It does not fit a per-request primitive such as "delete this document's chunks before re-ingesting it"; a client with that need deletes by Primary key. The server caps the jobs pending per Collection, as a guard and not as a throughput feature.
- An unknown job id is not found; only a job in progress reads `pending`. The manifest alone cannot tell them apart: a job the visibility worker has not consumed yet is in none of its lists. So a Shard's job state is read in two places. The manifest first: `completed_jobs`, `aborted_jobs`, `pending_jobs`. If the job is in none, the Shard's Operation directory: the job's command was appended under an Op id the engine derives from the job id, and the directory remembers it for the dedupe retention window. Found there, the job is queued and reads `pending`. Found in neither, the Shard does not know it. This lookup is engine change 4.
- One edge remains: a job whose command is still unconsumed when its Op id passes the retention window would read not found until the worker reaches it. The window is 24 hours by default (`log.op_id_retention`), so this needs a visibility worker stalled for that long.

### 6.7 Search

```text
POST /v1/collections/{collection}/search
{
  "text":   { "query": "disk first search", "fields": [ {"field": "title", "boost": 2.0}, {"field": "body"} ] },
  "vector": { "field": "embedding", "values": [0.12, -0.03] },
  "filter": { "eq": {"field": "lang", "value": "en"} },
  "top_k": 10,
  "fields": ["title", "year"]
}

200 {
  "hits": [ { "pk": "doc-1", "shard": 3, "seq": 1042, "score": 0.0325, "fields": {"title": "...", "year": 2024} } ],
  "score_kind": "rrf",
  "incomplete": false,
  "freshness": [ { "shard": 1, "indexed_seq": 1200, "committed_seq": 1250, "visibility_seq": 1240 },
                 { "shard": 3, "indexed_seq": 990,  "committed_seq": 990,  "visibility_seq": 990 } ]
}
```

`text`, `vector` and `filter` are each optional. Text alone scores BM25 (`"bm25"`); a vector clause, alone or with text, scores by reciprocal rank fusion (`"rrf"`); a filter alone returns its matches unscored (`"unscored"`). `text.fields` defaults to every text-indexed field at boost 1. `top_k` is required and at most `text_index.max_top_k`.

`fields` picks which payload fields come back with each hit: all of them when omitted, none for `[]`, otherwise the names listed. Vectors are never returned by search.

`incomplete` is true if any Shard's result was (`Results.incomplete`). `freshness` is each Shard's `Freshness`. A client whose write was acknowledged as `(shard, seq)` knows it is searchable when that Shard's `indexed_seq` has reached `seq`.

Filter grammar, one JSON object per node of the `Filter` AST:

```text
{"and": [f, ...]}   {"or": [f, ...]}   {"not": f}
{"eq":    {"field": name, "value": bool | number | string}}
{"in":    {"field": name, "values": [...]}}
{"range": {"field": name, "gt" | "gte": number, "lt" | "lte": number}}
```

Bounded by `text_index.max_filter_depth` and `max_filter_leaves`, checked before the query runs.

### 6.8 Collections

**Create.**

```text
POST /v1/collections
{ "name": "articles",
  "shards": 4,
  "fields": {
    "title":     { "text": {} },
    "body":      { "text": { "stemmer": null } },
    "lang":      { "filter": true },
    "year":      { "filter": true },
    "embedding": { "vector": { "dims": 768, "metric": "cosine" } },
    "author":    {}
  } }

201 { "name": "articles", "id": "0192f0c1-7b1e-7c3a-9a55-2f1c6d0e4b11", "state": "active",
      "shards": 4, "version": 12,
      "fields": { "title": { "text": {...}, "index_state": "active" }, ... } }
```

- `shards` defaults to 1 and is at most a configured ceiling. Each Shard runs its own log, seal, compaction, visibility and derived-worker threads, so the ceiling is a real resource limit. Its value comes from a benchmark of what a Shard costs, which is not run yet; until then the ceiling ships as 1 and tests raise it. The count is fixed for the Collection's life in v1.
- A Tenant may hold a configured number of Collections, 1 by default. Creating one more is refused with `collection_limit`. A Collection that is dropping does not count.
- A field may carry a text definition, a filter definition, both, a vector definition, a multi-vector definition, or none (stored, not indexed). These are the engine's `IndexDefinition` kinds; a `text` object is the engine's `AnalyzerConfig`, and `{}` is its English default.
- Creating a name that exists with the same declaration returns the existing Collection; with another declaration it is refused as already existing.

**Get and list.** `GET /v1/collections/{name}` returns the shape above; `GET /v1/collections` returns all of the Tenant's. Each definition's `index_state` is the least advanced `IndexState` among the Shards: `registered`, `backfilling` or `active`.

**Alter.**

```text
PATCH /v1/collections/articles
{ "put_fields":  { "summary": { "text": {} }, "year": { "filter": true } },
  "drop_fields": ["author"] }

200 { ...the Collection... }
```

Setting a field registers the definitions it gains and drops the ones it loses. A new definition is built by Backfill while the Collection keeps serving, and one that replaces an Active definition of the same field and kind leaves the old one serving until the new one is Active (the engine's replacement rule). The call returns once the change is committed to the catalog; `index_state` reports the Backfill. Dropping a field orphans it: its definitions retire and its id is never reused. Documents already stored keep the dropped field's bytes until compaction rewrites them; get and search stop returning it at once.

Not alterable: the name, the id, the Shard count.

**Drop.**

```text
DELETE /v1/collections/articles

202 { "name": "articles", "id": "0192f0c1-...", "state": "dropping" }
```

Asynchronous. The call commits the Collection's state as `dropping` in the catalog and returns. From that commit every document, search and alter call on it is refused as not found. A background task then does the work, which is long on a large Collection: stop each Shard's host and close the Shard once requests in flight have finished, remove its keyspaces from the Engine's fjall Database (engine change 3), delete its files and the Collection's field dictionary, and finally commit a catalog version without the Collection.

- `GET /v1/collections/articles` returns `"state": "dropping"` until that last commit, then 404. That is how a client waits for a drop.
- The name stays taken while dropping; creating it is refused with `collection_dropping`. Any other name can be created at once: a dropping Collection does not count against the Tenant's limit. So a Tenant can briefly hold more data than its limit suggests, the old Collection's not yet freed and the new one's. A Collection created later under the same name has a new id and shares nothing with the old one.
- The task is idempotent and driven by the catalog state, so a crash or a restart at any step is finished by the reconcile at the next start (section 7).
- A drop cannot be cancelled. Once `dropping` is committed the data is unreachable, and the first deleted file makes it unrecoverable.

### 6.9 Metrics

```text
GET /metrics          (admin port)
200 text/plain; version=0.0.4
```

Section 13.

## 7. Catalog

The catalog is the record of which Collections exist. It is the only mutable metadata the layer owns, and the piece a clustering layer will later replicate, so it is built as a sequence of immutable versions from the start.

**Content.** Per Collection: its Tenant, name, `collection_id` (a UUIDv7, never reused), its state (`active` or `dropping`), its Shards with the hash range each owns (section 9.1), its declared fields with their definitions, and the catalog version that last changed it. Names are unique per Tenant.

**Storage.** `catalog-{version:06}` files in the data directory, each a complete version, written the way the field dictionary writes its versions: to a temporary file, synced, renamed into place, directory synced, all through the engine's `Fs` seam so the crash-injection filesystem can test it. The newest readable version is the catalog; the previous one is kept.

**Reading.** Requests read an immutable in-memory snapshot of the current version. A change builds the next version, makes it durable, then swaps the snapshot.

**A change is committed by its catalog write.** Everything else is brought into line afterwards by a reconcile step that is idempotent and also runs for every Collection at start:

1. For an `active` Collection: open its field dictionary and resolve the declared names to field ids (`FieldDictionaryStore::resolve` returns the same ids for the same names).
2. Open each Shard (opening an empty root creates it) and start its host.
3. Register the declared definitions the Shard's Schema lacks, drop the ones no longer declared, orphan dropped fields. `Shard::add_index` of a known definition changes nothing.
4. For a `dropping` Collection: run the drop task of section 6.8 from wherever it stopped.

A crash between a catalog write and the end of reconcile is finished by the reconcile at the next start. A crash before the catalog write leaves at most an unused field dictionary directory.

The engine applies a schema change per Shard, and its own `shortcut:` notes that a Collection-wide change needs an activation epoch across Shards. The catalog version is that epoch's natural home. Until then, a search that reads a definition some Shard has not finished building is refused as not ready rather than answered from part of the Collection.

**Fields are declared.** A document field the Collection does not declare is refused. Field ids are therefore assigned only when the catalog changes, never while documents are written. That bounds what a client can consume (65,536 field ids, 4,096 active fields per Collection), keeps a synced file write off the ingest path, and means that in a cluster no document write ever needs a catalog round.

## 8. Document codec

To a `Put`:

- Each member of `fields` becomes one entry of the CBOR payload map under its field id. Null, bool, string, array and object map to their CBOR counterparts; numbers follow the rule of section 5. Nested keys stay strings: only top-level names go through the field dictionary.
- Each member of `vectors` becomes an inline vector (`InlineVector::f32`, or `f32_rows` for an array of arrays), stored as f16. The codec checks its shape against the field's declaration before anything is appended; the engine checks again (`AppendError::InvalidVector`, SC7), as it does the encoded payload (L9).
- A name in `fields` that is declared as a vector, or the reverse, is refused.

A `Revision` back to a document is the inverse, through `FieldDictionaryStore::name`, leaving out fields that are no longer declared.

## 9. Routing and several Shards

### 9.1 Primary key to Shard

Each Shard owns a contiguous range of a 64-bit hash space, recorded in the catalog. A document belongs to the Shard whose range holds `BLAKE3(collection_id ‖ pk)`, first 8 bytes. A Collection created with `n` Shards gets `n` equal ranges.

Ranges, not `hash mod n`: a range can later be split in two without moving any other Shard's documents, which is how the storage design describes Shard splits (child Shards, Origin shard lineage). BLAKE3 because the function is permanent once data exists and must not change with a dependency or a platform; it is already in the workspace.

### 9.2 Writes

A single put or delete goes to one Shard and keeps the engine's guarantees unchanged.

A batch is split by Shard, keeping the request's order within each. Then:

- Everything that can be refused deterministically is checked for the whole request before any Shard is touched: undeclared fields, limits, vector shapes, the Op id. A request that fails these appends nothing anywhere.
- Each Shard's part is appended as its own Batch under the request's Op id. Each is atomic. The request as a whole is not: after an infrastructure failure (a Shard unavailable, a deadline) some Shards may hold their part and others not.
- The response is success only if every part committed. Otherwise it is an error that lists each Shard's outcome.
- A retry with the same Op id converges: Shards that committed return their first acknowledgement, the others append. Routing is deterministic, so each Shard sees the same content again.

With one Shard this is exactly the engine's all-or-nothing Batch.

### 9.3 Search

The coordinator asks every Shard for the query's clauses, merges, fuses once, then fetches only the winners:

1. `search_clauses` on each Shard, through one `SearchView` per Shard: for each ranked clause, its best `top_k` as `(DocKey, native score)`, plus that Shard's `Freshness`. This is engine change 2.
2. Merge each clause across Shards by native score: BM25 descending, vector distance ascending. DocKeys of different Shards never collide, since a DocKey names its Origin shard.
3. One clause: its merged list is the result. Two: `hybrid::rrf` over the two merged lists, which is already a pure function of ranked lists.
4. `fetch` the final `top_k` from their Shards: Primary key and the requested fields.

Why not let each Shard fuse and merge the fused scores: an RRF score is a function of rank alone, so every Shard's first hit ties with every other Shard's first hit. A vector search over three Shards would return roughly the best three or four of each Shard instead of the ten nearest overall.

What remains approximate: BM25's `N`, `df` and `avgdl` are per Shard (INVARIANTS B3). Hash routing makes Shards statistically alike, so the scores are close on large Shards and can visibly differ on small ones. Removing that needs a statistics round before the query; not in v1.

In v1 the coordinator holds each Shard's `SearchView` from step 1 to step 4, so the fetch reads through the same pin as the search. In a cluster the fetch is a second RPC on a newer view, and a winner that died in between is dropped from the result.

### 9.4 Delete jobs

One job per Shard, all with the same job id. The Collection-level state is not found if no Shard knows the job (section 6.6), `aborted` if any Shard aborted, `completed` when all completed, otherwise `pending`; `resolved` is the sum. A job that only some Shards know, after a submit that failed part-way, is `pending`: the client's retry with the same Op id reaches the rest. Each Shard's cut is its own, and Shards complete at different times: a search between two completions sees the job applied on some Shards and not others. The storage design accepts this ("do not claim cluster-wide atomicity by default").

## 10. What clients may rely on

| Call | Guarantee |
|------|-----------|
| Put, delete | Acknowledged means in the Committed prefix: durable under the configured commit policy. |
| Batch | Each Shard's part is all-or-nothing. Success means every part committed. After an error, retry with the same Op id. |
| Get | Reflects every acknowledged write of that Primary key. |
| Search | Trails writes by each Shard's Indexing lag. The Ingest throttle holds that lag near `search.freshness_target` (30 s by default) by slowing appends (ADR-0007). `freshness` says exactly what a response covered. |
| Search after a delete or upsert | A Revision killed by a mutation the visibility worker has not consumed can still appear, with its old content. `visibility_seq` in `freshness` says how far that worker has got. |
| Delete by filter | Asynchronous. Per Shard: exactly the matches live at its Snapshot cut, all-or-nothing visibility. Not atomic across Shards. |
| Create, alter | Committed when the call returns. A new definition serves once its `index_state` is `active`. |
| Drop | Asynchronous and irreversible. The Collection is unreachable when the call returns; its space is freed later. |
| Retry with the same Op id | Same outcome, nothing appended twice, inside the dedupe retention window. |

A request that times out while its Batch is queued may still commit. That is why a client that cares retries with the same Op id.

## 11. Errors

One body shape: `{ "error": { "code": "op_id_conflict", "message": "..." } }`. A failed batch adds the per-Shard outcomes.

| Outcome | Status | Code |
|---------|--------|------|
| Body is not valid JSON, undeclared field, bad filter, `SearchError::InvalidQuery` | 400 | `invalid_request` |
| `AppendError::Refused`, `InvalidVector`, `ReservedOpId` | 400 | `refused` |
| `SearchError::NotIndexed` | 400 | `not_indexed` |
| Missing or wrong key | 401 | `unauthenticated` |
| Unknown or dropping Collection, missing document, unknown Delete job | 404 | `not_found` |
| `AppendError::OpIdConflict` | 409 | `op_id_conflict` |
| Collection name taken with another declaration; name still dropping; the Tenant's Collection limit reached | 409 | `collection_exists`, `collection_dropping`, `collection_limit` |
| `BatchBytesTooLarge`, body over the configured limit | 413 | `too_large` |
| Request memory budget, search cap or pending-job cap not obtained | 429 + `Retry-After` | `overloaded` |
| `SearchError::Unsupported` | 501 | `unsupported` |
| `SearchError::IndexNotReady` (a definition is backfilling) | 503 + `Retry-After` | `index_not_ready` |
| `AppendError::Failed`, `LogError::WriterStopped`, `SearchError::Closed` | 503 | `shard_unavailable` |
| Deadline passed waiting on the Ingest throttle or an engine budget | 504 | `deadline` |
| Corruption, filesystem errors | 500 | `internal` |

A `shard_unavailable` answer is the last thing a failing server sends: section 4.1 says how it then exits and is restarted.

## 12. Backpressure, limits and concurrency

- **Runtime.** A tokio multi-thread runtime. `append_batch` and `submit_delete_job` are async and awaited directly. `get`, search and fetch do blocking file reads and run under `spawn_blocking`.
- **Ingest.** The engine already backpressures: a Batch waits on the Ingest throttle, then on the ingest bytes budget, then on the group-commit backlog (L10, L12). The server adds a request deadline and nothing else.
- **Search.** A search waits for one of the Engine's searching cores (`cpu.max_searching_cores`). Without a cap in front, a burst parks one blocking thread per waiting search per Shard. The server holds a semaphore of in-flight searches, a small multiple of the searching cores.
- **Request memory.** No engine pool counts a request being read and encoded. The server gets its own budget, `api.request_bytes`, taken for a body's size before it is read and released when its Batches are handed to the engine, where `memory.ingest_bytes` takes over. A batch is decoded one document at a time, so a request holds its body and its encoded Puts and no JSON tree. The budget sits beside `memory.engine_budget_bytes`, not inside it (INVARIANTS C2 is about the engine's pools).
- **Limits at the door.** Body size, Primary key and Op id length, document count, `top_k`, filter depth and leaves, Shards per Collection, Collections per Tenant, with the engine's own limits as the ceiling.

## 13. Metrics

`GET /metrics`, on the admin port, renders `Telemetry::snapshot()` in the Prometheus text format. The server installs the engine's `Telemetry` as the global recorder at start, as the bench does, so every existing `thoth_*` series is exported with no change at its call site.

The server adds its own through the same `metrics` facade, so they land in the same registry: `thoth_api_requests_total{route,status}`, `thoth_api_request_seconds{route}`, `thoth_api_request_bytes` (the request budget in use), `thoth_api_searches_in_flight`, `thoth_catalog_version`, `thoth_collections_dropping`.

Rendering lives in `thoth-engine/src/telemetry.rs` because the bucket layout is private there:

- Counters and gauges render directly; the series key already holds sorted labels.
- A histogram has 1,024 log-linear buckets (64 powers of two, 16 steps each). Exported at one `le` per power of two, between its lowest and highest non-empty bucket, plus `+Inf`, `_count` and `_sum`: at most 66 series, usually under 20. Quantiles from `histogram_quantile` are then within a factor of two, coarser than the bench's 1/16.
- `_sum` does not exist today: `BoundedHistogram` keeps counts and a max. It gains a running sum, updated on each `record`. That adds one atomic update to every histogram sample in the engine, so the slice measures it on the hottest histogram before it merges.

## 14. Security

This is the first trust boundary the project has.

- Both listeners bind to loopback by default. Exposing either further is an explicit configuration change.
- A static API key, compared in constant time, required on every route of the API port.
- The admin port takes no key in v1 and serves only metrics and probes (section 4.1). Metrics name Tenants, Collections and Shards by id in their labels, so the port must not be reachable from outside the cluster's network.
- TLS is terminated by a reverse proxy; the server speaks plain HTTP behind it. The key therefore travels in clear between the proxy and the server, which must share a trusted network.
- **One Tenant in v1, but no code path knows that.** A request's Tenant is whatever its credential resolves to. In v1 the resolver has one entry, the configured key and Tenant. The catalog is keyed by `(tenant, name)`, Shard identities carry the Tenant id as they already do, and the Tenant never appears in a path or a body. Per-Tenant keys then replace the resolver's one entry with a table, and no client-visible name changes.

Everything a client sends is validated before the engine sees it, and the engine validates again (L9).

## 15. Leaving room for the clustering layer

Clustering is not designed here. This section lists what v1 does, and avoids, so that it can be added without changing the client contract.

**What v1 does:**

- **Coordinator and shard ops are separate** (section 4). In a cluster any node can coordinate; a shard op becomes an RPC to the node holding the Shard.
- **The catalog is versioned and every change is one record** (section 7), including a Collection's `dropping` state. A cluster replicates that sequence by consensus instead of writing it to one disk. Shard placement and leadership become new fields of a Shard's catalog entry beside its hash range.
- **Long operations are catalog states finished by reconcile**, not work held in one process's memory: a drop, and a schema change's Backfill. Any node, or the same node after a restart, can see what remains.
- **There is an admin port** (section 4.1), apart from the client API, where cluster operations will live.
- **Routing is by hash range** (section 9.1), so Shards can split and move.
- **Search is query then fetch** (section 9.3), the shape a distributed search needs.
- **The client contract already describes a distributed system.** Acknowledgements name a Shard. Freshness is per Shard. A batch is atomic per Shard. A Delete job is not atomic across Shards. "Durable under the configured commit policy" covers a replica quorum as well as a local sync. None of these has to be weakened later.
- **Ids are derived, not counted.** Collection ids are UUIDv7. Job ids come from the Op id. A server-generated Op id is random. No request depends on a counter held by one process.
- **Field ids change only with the catalog** (section 7), so document writes never wait on cluster metadata.

**What v1 deliberately avoids:** `hash mod n` routing; assigning field ids while documents are written; any response that promises atomicity across Shards; sessions or other per-connection server state; the Tenant in a path.

**What the engine already provides for it:** `ShardIdentity` and the Origin shard in every DocKey; per-Shard Op id deduplication; the Canonical log as the replication stream (storage design); Codebook versions agreed across a Collection's Shards, with a noted seam for the catalog.

**Known work for the clustering layer itself**, recorded so it is not mistaken for done: catalog consensus, placement and leader fencing, log replication, an internal shard service and its protocol, moving the field dictionary under the catalog, the activation epoch for schema changes, and cross-Shard BM25 statistics.

## 16. Testing

- **Codec:** property tests that a document round-trips through payload and back, the number rule at the 64-bit edges, and that the filter grammar round-trips through `encode_filter`.
- **Catalog:** create, alter, drop, reopen; a crash at every write point through the crash-injection filesystem, each followed by a reconcile that reaches the committed state. A drop interrupted at each step leaves nothing behind once reconciled.
- **Calls:** each against a real Engine in a temp directory through the coordinator functions, on Collections of one and of several Shards: put then get, a batch across Shards, a retry after a partial batch, delete then get, a Delete job to completion on all Shards, search after the Derivers catch up.
- **Search merge:** over the same documents, a Collection of several Shards returns the same vector hits as a Collection of one.
- **HTTP:** one test per error row of section 11 through the router, without a socket, and the responses checked against the OpenAPI file.
- **Metrics:** the rendered text parses, and a known counter and histogram come out with the right values.

## 17. Implementation slices

Each becomes a child issue of the epic once this document is agreed.

1. Crate skeleton, configuration, one Engine, both listeners. Catalog store. Create, get and list Collections; the host opens their Shards; reconcile at start. Liveness and readiness probes.
2. Codec. Put, get, delete by Primary key, routed by hash range, with Op ids and the error mapping. The OpenAPI file starts here.
3. Batch: split by Shard, up-front validation, per-Shard outcomes, the request memory budget.
4. Engine: unfused clause lists. Search: fan-out, merge, fuse, fetch, the in-flight cap.
5. Engine: the Operation directory lookup. Delete jobs: fan-out and state.
6. Alter Collection, with definition states.
7. Engine: remove a closed Shard's keyspaces. Drop Collection.
8. Engine: Prometheus rendering and the histogram sum. `/metrics` and request metrics.
9. API key and the Tenant resolver, deadlines, failed-Shard exit, graceful shutdown.
10. Benchmark what a Shard costs in threads and memory, and set the Shards-per-Collection ceiling from it.

Slices 4, 5, 7 and 8 touch `thoth-engine`; all four are additive and can be timed around the benchmarking branch.

## 18. Open points

The questions of earlier drafts are answered and recorded in section 2. What is left is to measure or to name, and none of it blocks starting:

- **The Shards-per-Collection ceiling** has no value until slice 10 measures one; it ships as 1.
- **The same Primary key twice in one batch**: what the engine does is not checked; slice 3 pins it with a test.
- **A name for the process** (section 19).

## 19. Glossary additions this would make

- A name for the process. The glossary reserves **Engine** for the in-process host and lists "server", "node" and "instance" as words to avoid for it. The process that hosts an Engine and listens on a socket is a different thing, and in a cluster it is what a node is. This draft says "the server" and names the crate `thoth-server` until a term is chosen.
- **Catalog**: the versioned record of which Collections exist, their ids, state, Shards and hash ranges, fields and Index definitions. Already referred to in code comments and the storage design.
- **Field** (declared): a named top-level member of a document that the Collection's declaration lists.
- **Coordinator**: the part of a request's handling that is not local to one Shard.

Decisions in section 2 that will deserve an ADR once this document settles: HTTP/JSON as the contract, hash-range routing, declared fields, the catalog as a sequence of versions.

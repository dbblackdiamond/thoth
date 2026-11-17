# Thoth API layer: design

Status: **draft 0.2**, 2026-11-16. Branch `feat/api-layer`, epic `thoth-ng-mzk2`.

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
| 8 | Create, get, list and alter a Collection | none: the catalog is new (section 7) |

Not in v1, named so nobody assumes them: the clustering layer itself (section 15 is what v1 does so that it can be added), changing a Collection's Shard count, quotas, pagination or cursors beyond `top_k`, the MaxSim rescore (the engine reports it `Unsupported` until thoth-ng-nre.7), embedding inference (clients send vectors).

## 2. Decisions so far

| Date | Decision |
|------|----------|
| 2026-11-16 | The contract is gRPC. HTTP/JSON is derived from it automatically, in the manner of Go's grpc-gateway, not written by hand. |
| 2026-11-16 | Collections are created and altered through API calls in v1, not declared in a configuration file. |
| 2026-11-16 | The Shard count is a parameter of Collection creation, with a default. So v1 serves Collections of several Shards. |
| 2026-11-16 | v1 authentication is one configured Tenant and a static key. The final version supports per-Tenant keys, so nothing in v1 may assume one Tenant. |
| 2026-11-16 | A clustering layer comes later. The v1 design must leave room for it. |
| 2026-11-16 | Delete by filter is exposed, as an occasional operation and not a frequent one. The API keeps the engine's asynchronous Delete job as it is and does not optimise for volume. |

## 3. What sits between the calls and the engine

The engine's public surface is per Shard and speaks ids and bytes. The calls speak names and structured documents. Six things are missing between them, and they are most of this layer's work:

1. **A catalog.** Nothing maps a Collection name to `(tenant_id, collection_id)`, its Shards, its fields or its Index definitions. `schema.rs` and `vector/trainer.rs` both carry a `shortcut:` waiting for one.
2. **A Shard host.** A serving Shard is a `Shard` plus a `Searcher` (text and filter definitions), one `VectorIndex` per vector field, and a `Deriver` on a `DerivedWorker` fed with all their builders. That wiring exists only in the bench today (`ShardRig`, `thoth-bench/src/soak.rs`).
3. **A document codec.** A payload is one CBOR map keyed by `u16` field id (ADR-0002), and vectors travel beside it as inline vectors. Clients send named fields. The Collection's field dictionary (`FieldDictionaryStore`) does the name-to-id part.
4. **Hit hydration.** `Results.hits` are `(DocKey, score)`. A client wants its Primary key and fields back. `SearchView::read_frames` reads the Puts through the same pin.
5. **Routing.** Primary key to Shard for calls 1 to 4, fan-out and merge for 5 and 6 (section 9).
6. **Prometheus rendering.** The registry and its log-linear histograms exist; `MetricsSnapshot`'s `Display` is a private line format, not the exposition format.

## 4. Shape of the layer

A new workspace crate, `thoth-server`: a library and one binary. `thoth-engine` stays a library with no network code.

```text
client ── gRPC ───────────▶ thoth-server
client ── HTTP/JSON ──────▶   transport    tonic services; generated HTTP/JSON routes; /metrics
                              coordinator  authenticate, look up the Collection, encode, route,
                                           fan out, merge
                              shard ops    one function per Shard-local operation
                              host         per Shard: Shard + Searcher + VectorIndex(es) + DerivedWorker
                              catalog      Collections: name -> ids, Shards, fields, Index definitions
                            thoth-engine (one Engine per process)
```

The split that matters is between the **coordinator** and the **shard ops**. A shard op takes a Shard and plain data and returns plain data: `append`, `get`, `submit_delete_job`, `delete_job_state`, `search_clauses`, `fetch`. The coordinator never touches a `Shard` directly. In v1 a shard op is a function call; in a cluster it becomes an internal RPC to the node that holds the Shard, and the coordinator does not change (section 15). No trait is needed for that today: the rule is only that a shard op's arguments and results hold no in-process handle.

**Engine changes this needs.** Two, both additive:

1. A Prometheus text rendering of `MetricsSnapshot` in `telemetry.rs`, because the histogram buckets are private there (section 13).
2. A search entry point that returns each ranked clause's list with its native score (BM25 score, vector distance) before fusion. Today `Searcher::search` fuses inside the Shard and a hit carries only its RRF score, which cannot be merged across Shards without losing results (section 9.3). The lists already exist at `search/exec.rs`, just before the `rrf` call.

Everything else is already public: `append_batch`, `get`, `submit_delete_job`, `search_view`, `read_frames`, the pinned manifest's `visibility` and `schema`, `Shard::add_index` and `drop_index`, `FieldDictionaryStore`, `hybrid::rrf`.

**New dependencies.** `tonic` and `prost` for gRPC, a transcoder for HTTP/JSON (section 5), and tokio's `rt-multi-thread`, `net` and `signal` features. All pinned exactly, as the workspace does.

## 5. The contract: gRPC, with HTTP/JSON derived from it

One `.proto` package, `thoth.v1`, is the source of truth. Each RPC carries a `google.api.http` annotation, the same annotation grpc-gateway reads, which fixes its HTTP method, path and body. JSON follows the proto3 JSON mapping. Nothing about the HTTP surface is specified anywhere else.

```proto
service Collections {
  rpc CreateCollection(CreateCollectionRequest) returns (Collection) {
    option (google.api.http) = { post: "/v1/collections" body: "*" };
  }
  rpc GetCollection(GetCollectionRequest) returns (Collection) {
    option (google.api.http) = { get: "/v1/collections/{name}" };
  }
  rpc ListCollections(ListCollectionsRequest) returns (ListCollectionsResponse) {
    option (google.api.http) = { get: "/v1/collections" };
  }
  rpc AlterCollection(AlterCollectionRequest) returns (Collection) {
    option (google.api.http) = { patch: "/v1/collections/{name}" body: "*" };
  }
}

service Documents {
  rpc PutDocument(PutDocumentRequest) returns (WriteAck) {
    option (google.api.http) = { put: "/v1/collections/{collection}/documents/{pk}" body: "document" };
  }
  rpc PutBatch(PutBatchRequest) returns (BatchAck) {
    option (google.api.http) = { post: "/v1/collections/{collection}/batches" body: "*" };
  }
  rpc GetDocument(GetDocumentRequest) returns (Document) {
    option (google.api.http) = { get: "/v1/collections/{collection}/documents/{pk}" };
  }
  rpc DeleteDocument(DeleteDocumentRequest) returns (WriteAck) {
    option (google.api.http) = { delete: "/v1/collections/{collection}/documents/{pk}" };
  }
  rpc DeleteByFilter(DeleteByFilterRequest) returns (DeleteJob) {
    option (google.api.http) = { post: "/v1/collections/{collection}/delete-jobs" body: "*" };
  }
  rpc GetDeleteJob(GetDeleteJobRequest) returns (DeleteJob) {
    option (google.api.http) = { get: "/v1/collections/{collection}/delete-jobs/{job_id}" };
  }
  rpc Search(SearchRequest) returns (SearchResponse) {
    option (google.api.http) = { post: "/v1/collections/{collection}/search" body: "*" };
  }
}
```

**How the translation is done.** Go's grpc-gateway has no settled Rust equivalent. A search on 2026-11-16 found these, none of them verified beyond their descriptions:

| Option | How it works | Concern |
|--------|--------------|---------|
| `tonic-rest-build` + `tonic-rest` | At build time, reads the annotations from the descriptor set and generates axum handlers that call the tonic service traits. In process, one port. Pairs with tonic 0.14 and axum 0.8. | Version 0.1.x. |
| `tinc` | Also generates axum routes from proto files. | Described by its authors as under active development. |
| Envoy's gRPC-JSON transcoder, or grpc-gateway itself, as a sidecar | A separate process translates and forwards. Both are mature. | A second process to deploy and to benchmark through. |
| Hand-written axum routes over the same service traits | About a dozen routes. | Not automatic: the annotations and the routes can drift. |

Proposed: generated in-process routes, chosen by a spike that is the first implementation slice. The spike puts one RPC through each of the two generators and checks what this API needs of them: a `google.protobuf.Struct` body, a percent-encoded Primary key in the path, `body: "document"` with the other fields as query parameters, and error mapping. Because the annotations are the contract, the choice is reversible: swapping the generator for a sidecar changes no client.

tonic's server is an axum router underneath, so gRPC, the generated routes and `GET /metrics` share one listener.

## 6. The calls

JSON shown here is the HTTP form; the gRPC messages have the same fields.

### 6.1 Documents on the wire

```proto
message Document {
  string pk = 1;
  google.protobuf.Struct fields = 2;
  map<string, Vector> vectors = 3;
  uint32 shard = 4;   // output only
  uint64 seq = 5;     // output only: with shard, the Revision's DocKey
}
message Vector {
  repeated float values = 1;   // row-major
  uint32 rows = 2;             // 0 or 1 for a single vector; token vectors set it
}
```

```json
{ "pk": "doc-1",
  "fields":  { "title": "Disk-first search", "year": 2024 },
  "vectors": { "embedding": { "values": [0.12, -0.03] } } }
```

Vectors are kept apart from `fields` so that gRPC carries them as packed 32-bit floats. Inside a `Struct` each number would be a boxed 64-bit double.

The Primary key is a UTF-8 string of at most 512 bytes (`MAX_PK_BYTES`).

Every mutating request has an optional `op_id` field (at most 128 bytes, `MAX_OP_ID_BYTES`): the Op id. A retry with the same Op id and the same content returns the first outcome without appending; the same Op id with other content is a conflict. Without it the server generates one, and a retry is then a new Batch. Op ids starting with the engine's reserved prefix are refused.

### 6.2 Store a document

```text
PUT /v1/collections/{collection}/documents/{pk}[?op_id=...]
{ "fields": {...}, "vectors": {...} }

200 { "shard": 3, "seq": 1042 }
```

An upsert: it creates a new Revision and supersedes the Current revision. The response is sent once the Batch is in the Committed prefix.

### 6.3 Store a batch of documents

```text
POST /v1/collections/{collection}/batches
{ "op_id": "load-0007", "documents": [ {"pk": "doc-1", ...}, {"pk": "doc-2", ...} ] }

200 { "shards": [ { "shard": 1, "first_seq": 2000, "last_seq": 2003, "documents": 2 },
                  { "shard": 3, "first_seq": 880,  "last_seq": 882,  "documents": 1 } ] }
```

At most 10,000 documents and 64 MiB encoded per request (`MAX_BATCH_RECORDS`, `MAX_BATCH_BYTES`); a lower configured limit applies first. The request becomes one engine Batch per Shard it touches, each atomic. Section 9.2 says what that means for the request as a whole.

Puts only in v1. The engine's Batch also carries `DeleteById`; a `deletes` field can be added to the request without breaking this shape.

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
DELETE /v1/collections/{collection}/documents/{pk}[?op_id=...]

200 { "shard": 3, "seq": 1043 }
```

A one-mutation Batch holding a `DeleteById`. It succeeds whether or not the key existed: the engine does not report it, and a get-then-delete would race.

### 6.6 Delete by filter

```text
POST /v1/collections/{collection}/delete-jobs
{ "op_id": "purge-fr-old", "filter": { "and": { "filters": [
    { "eq": { "field": "lang", "value": "fr" } },
    { "range": { "field": "year", "lt": 2020 } } ] } } }

200 { "job_id": "9f3c2a1e5b7d4c80", "state": "PENDING" }

GET /v1/collections/{collection}/delete-jobs/{job_id}
200 { "job_id": "9f3c2a1e5b7d4c80", "state": "PENDING" | "COMPLETED" | "ABORTED", "resolved": 1200 }
```

Asynchronous by the engine's design (ADR-0006, INVARIANTS VG5): the call appends a `DeleteByFilter` command to every Shard of the Collection and returns; each Shard's visibility worker resolves it. On each Shard it deletes the Revisions that match and were live at that Shard's Snapshot cut, the Seq just before the command. A document put after the cut is never touched. Within a Shard no partial job is ever visible; across Shards the job completes Shard by Shard (section 9.4).

A **filter** only, never a ranked query: a text or vector clause has no "all matches" to delete. The filter grammar is the search filter's.

The job id is 64 bits, derived from the Op id (`BLAKE3(op_id)`, first 8 bytes), so a retry with the same Op id names the same job on every Shard and the engine deduplicates it.

Two properties the API must respect:

- Jobs on a Shard run FIFO and each costs manifest publications. `VisibilityState.completed_jobs` keeps every job id that ever ran and is never pruned. That fits the decided use, occasional bulk deletes. It does not fit a per-request primitive such as "delete this document's chunks before re-ingesting it"; a client with that need deletes by Primary key. The server caps the jobs pending per Collection, as a guard and not as a throughput feature.
- A job the visibility worker has not consumed yet is in none of the manifest's lists (open question Q7).

### 6.7 Search

```text
POST /v1/collections/{collection}/search
{
  "text":   { "query": "disk first search", "fields": [ {"field": "title", "boost": 2.0}, {"field": "body"} ] },
  "vector": { "field": "embedding", "values": [0.12, -0.03] },
  "filter": { "eq": { "field": "lang", "value": "en" } },
  "top_k": 10,
  "fields": ["title", "year"]
}

200 {
  "hits": [ { "pk": "doc-1", "shard": 3, "seq": 1042, "score": 0.0325, "fields": {"title": "...", "year": 2024} } ],
  "score_kind": "RRF",
  "incomplete": false,
  "freshness": [ { "shard": 1, "indexed_seq": 1200, "committed_seq": 1250, "visibility_seq": 1240 },
                 { "shard": 3, "indexed_seq": 990,  "committed_seq": 990,  "visibility_seq": 990 } ]
}
```

`text`, `vector` and `filter` are each optional. Text alone scores BM25 (`BM25`); a vector clause, alone or with text, scores by reciprocal rank fusion (`RRF`); a filter alone returns its matches unscored (`UNSCORED`). `text.fields` defaults to every text-indexed field at boost 1. `top_k` is required and at most `text_index.max_top_k`.

`fields` picks which payload fields come back with each hit: none by default, `["*"]` for all, or names. Vectors are never returned by search.

`incomplete` is true if any Shard's result was (`Results.incomplete`). `freshness` is each Shard's `Freshness`. A client whose write was acknowledged as `(shard, seq)` knows it is searchable when that Shard's `indexed_seq` has reached `seq`.

Filter grammar, one message per node of the `Filter` AST:

```text
{"and": {"filters": [f, ...]}}   {"or": {"filters": [f, ...]}}   {"not": f}
{"eq":    {"field": name, "value": bool | number | string}}
{"in":    {"field": name, "values": [...]}}
{"range": {"field": name, "gt" | "gte": number, "lt" | "lte": number}}
```

Bounded by `text_index.max_filter_depth` and `max_filter_leaves`, checked before the query runs.

### 6.8 Collections

```text
POST /v1/collections
{ "name": "articles",
  "shards": 4,
  "fields": {
    "title":     { "text": {} },
    "body":      { "text": { "stemmer": "NONE" } },
    "lang":      { "filter": true },
    "year":      { "filter": true },
    "embedding": { "vector": { "dims": 768, "metric": "COSINE" } },
    "author":    {}
  } }

200 { "name": "articles", "id": "0192f0c1-7b1e-7c3a-9a55-2f1c6d0e4b11", "shards": 4, "version": 12,
      "fields": { "title": { "text": {...}, "state": "ACTIVE" }, ... } }
```

- `shards` defaults to 1 and is at most a configured ceiling. Each Shard runs its own log, seal, compaction, visibility and derived-worker threads, so the ceiling is a real resource limit. The count is fixed for the Collection's life in v1.
- A field may carry a text definition, a filter definition, both, a vector definition, a multi-vector definition, or none (stored, not indexed). These are the engine's `IndexDefinition` kinds.
- Creating a name that exists with the same definition returns the existing Collection; with another definition it is refused as already existing.
- `GET` returns the same shape. Each definition's `state` is the least advanced `IndexState` among the Shards: `REGISTERED`, `BACKFILLING` or `ACTIVE`.

```text
PATCH /v1/collections/articles
{ "put_fields":  { "summary": { "text": {} }, "year": { "filter": true } },
  "drop_fields": ["author"] }
```

`AlterCollection` sets fields to a new declaration and drops fields. Setting a field registers the definitions it gains and drops the ones it loses; a new definition is built by Backfill while the Collection keeps serving, and a definition that replaces an Active one of the same field and kind leaves the old one serving until the new one is Active (the engine's replacement rule). Dropping a field orphans it: its definitions retire and its id is never reused. Documents already stored keep the dropped field's bytes until compaction rewrites them; get and search stop returning it at once.

Not alterable: the name, the id, the Shard count.

There is no drop call in this draft: the engine has no operation that removes a Shard's directories from the shared fjall Database (Q9).

### 6.9 Metrics

```text
GET /metrics
200 text/plain; version=0.0.4
```

Plain HTTP, not a gRPC method. Section 13.

## 7. Catalog

The catalog is the record of which Collections exist. It is the only mutable metadata the layer owns, and the piece a clustering layer will later replicate, so it is built as a sequence of immutable versions from the start.

**Content.** Per Collection: its Tenant, name, `collection_id` (a UUIDv7, never reused), its Shards with the hash range each owns (section 9.1), its declared fields with their definitions, and the catalog version that last changed it. Names are unique per Tenant.

**Storage.** `catalog-{version:06}` files in the data directory, each a complete version, written the way the field dictionary writes its versions: to a temporary file, synced, renamed into place, directory synced, all through the engine's `Fs` seam so the crash-injection filesystem can test it. The newest readable version is the catalog; the previous one is kept.

**Reading.** Requests read an immutable in-memory snapshot of the current version. A change builds the next version, makes it durable, then swaps the snapshot.

**A change is committed by its catalog write.** Everything else is brought into line afterwards by a reconcile step that is idempotent and also runs for every Collection at start:

1. Open the Collection's field dictionary and resolve the declared names to field ids (`FieldDictionaryStore::resolve` returns the same ids for the same names).
2. Open each Shard (opening an empty root creates it) and start its host.
3. Register the declared definitions the Shard's Schema lacks, drop the ones no longer declared, orphan dropped fields. `Shard::add_index` of a known definition changes nothing.

A crash between the catalog write and the end of reconcile is finished by the reconcile at the next start. A crash before the catalog write leaves at most an unused field dictionary directory.

The engine applies a schema change per Shard, and its own `shortcut:` notes that a Collection-wide change needs an activation epoch across Shards. The catalog version is that epoch's natural home. Until then, a search that reads a definition some Shard has not finished building is refused as not ready rather than answered from part of the Collection.

**Fields are declared.** A document field the Collection does not declare is refused. Field ids are therefore assigned only when the catalog changes, never while documents are written. That bounds what a client can consume (65,536 field ids, 4,096 active fields per Collection), keeps a synced file write off the ingest path, and means that in a cluster no document write ever needs a catalog round (Q4).

## 8. Document codec

To a `Put`:

- Each entry of `fields` becomes one entry of the CBOR payload map under its field id. Null, bool, string, list and nested struct map to their CBOR counterparts. Nested keys stay strings: only top-level names go through the field dictionary.
- **Numbers.** A `Struct` number is a 64-bit double; JSON has only one number type too. A value that is integral and within ±2^53 is stored as a CBOR integer, anything else as a float. The engine compares integers with floats numerically, so filters behave the same either way. Integers beyond ±2^53 cannot be sent exactly (Q2).
- Each entry of `vectors` becomes an inline vector (`InlineVector::f32`, or `f32_rows` when `rows` is set), stored as f16. The codec checks its shape against the field's declaration before anything is appended; the engine checks again (`AppendError::InvalidVector`, SC7), as it does the encoded payload (L9).

A `Revision` back to a `Document` is the inverse, through `FieldDictionaryStore::name`, leaving out fields that are no longer declared.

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

1. `search_clauses` on each Shard, through one `SearchView` per Shard: for each ranked clause, its best `top_k` as `(DocKey, native score)`, plus that Shard's `Freshness`.
2. Merge each clause across Shards by native score: BM25 descending, vector distance ascending. DocKeys of different Shards never collide, since a DocKey names its Origin shard.
3. One clause: its merged list is the result. Two: `hybrid::rrf` over the two merged lists, which is already a pure function of ranked lists.
4. `fetch` the final `top_k` from their Shards: Primary key and the requested fields.

Why not let each Shard fuse and merge the fused scores: an RRF score is a function of rank alone, so every Shard's first hit ties with every other Shard's first hit. A vector search over three Shards would return roughly the best three or four of each Shard instead of the ten nearest overall. That is the reason for engine change 2.

What remains approximate: BM25's `N`, `df` and `avgdl` are per Shard (INVARIANTS B3). Hash routing makes Shards statistically alike, so the scores are close on large Shards and can visibly differ on small ones. Removing that needs a statistics round before the query; not in v1.

In v1 the coordinator holds each Shard's `SearchView` from step 1 to step 4, so the fetch reads through the same pin as the search. In a cluster the fetch is a second RPC on a newer view, and a winner that died in between is dropped from the result.

### 9.4 Delete jobs

One job per Shard, all with the same job id. The Collection-level state is `ABORTED` if any Shard aborted, `COMPLETED` when all completed, otherwise `PENDING`; `resolved` is the sum. Each Shard's cut is its own, and Shards complete at different times: a search between two completions sees the job applied on some Shards and not others. The storage design accepts this ("do not claim cluster-wide atomicity by default").

## 10. What clients may rely on

| Call | Guarantee |
|------|-----------|
| Put, delete | Acknowledged means in the Committed prefix: durable under the configured commit policy. |
| Batch | Each Shard's part is all-or-nothing. Success means every part committed. After an error, retry with the same Op id. |
| Get | Reflects every acknowledged write of that Primary key. |
| Search | Trails writes by each Shard's Indexing lag. The Ingest throttle holds that lag near `search.freshness_target` (30 s by default) by slowing appends (ADR-0007). `freshness` says exactly what a response covered. |
| Search after a delete or upsert | With the default view, a Revision killed by a mutation the visibility worker has not consumed can still appear (Q5). |
| Delete by filter | Asynchronous. Per Shard: exactly the matches live at its Snapshot cut, all-or-nothing visibility. Not atomic across Shards. |
| Retry with the same Op id | Same outcome, nothing appended twice, inside the dedupe retention window. |

A request that times out while its Batch is queued may still commit. That is why a client that cares retries with the same Op id.

## 11. Errors

gRPC status codes, with the standard HTTP mapping. Each error also carries a stable machine-readable reason.

| Outcome | gRPC | HTTP | Reason |
|---------|------|------|--------|
| Malformed request, undeclared field, bad filter, `SearchError::InvalidQuery` | `INVALID_ARGUMENT` | 400 | `invalid_request` |
| `AppendError::Refused`, `InvalidVector`, `ReservedOpId`, `BatchBytesTooLarge` | `INVALID_ARGUMENT` | 400 | `refused` |
| `SearchError::NotIndexed` | `INVALID_ARGUMENT` | 400 | `not_indexed` |
| Missing or wrong key | `UNAUTHENTICATED` | 401 | `unauthenticated` |
| Unknown Collection, missing document, unknown job | `NOT_FOUND` | 404 | `not_found` |
| `AppendError::OpIdConflict`; Collection name taken with another definition | `ALREADY_EXISTS` | 409 | `op_id_conflict`, `collection_exists` |
| Request over the message size limit; request memory budget or search cap not obtained in time | `RESOURCE_EXHAUSTED` | 429 | `too_large`, `overloaded` |
| `SearchError::Unsupported` | `UNIMPLEMENTED` | 501 | `unsupported` |
| `SearchError::IndexNotReady` (a definition is backfilling) | `UNAVAILABLE` | 503 | `index_not_ready` |
| `AppendError::Failed`, `LogError::WriterStopped`, `SearchError::Closed` | `UNAVAILABLE` | 503 | `shard_unavailable` |
| Deadline passed waiting on the Ingest throttle or a budget | `DEADLINE_EXCEEDED` | 504 | `deadline` |
| Corruption, filesystem errors | `INTERNAL` | 500 | `internal` |

`AppendError::Failed` means the Shard's writer is gone and the Shard must be reopened. Proposed: the server does not try to reopen in place. It turns unready, logs, and exits non-zero; its supervisor restarts it and the engine's open path does the recovery it is tested for (Q6).

## 12. Backpressure, limits and concurrency

- **Runtime.** A tokio multi-thread runtime. `append_batch` and `submit_delete_job` are async and awaited directly. `get`, search and fetch do blocking file reads and run under `spawn_blocking`.
- **Ingest.** The engine already backpressures: a Batch waits on the Ingest throttle, then on the ingest bytes budget, then on the group-commit backlog (L10, L12). The server adds a request deadline and nothing else.
- **Search.** A search waits for one of the Engine's searching cores (`cpu.max_searching_cores`). Without a cap in front, a burst parks one blocking thread per waiting search per Shard. The server holds a semaphore of in-flight searches, a small multiple of the searching cores.
- **Request memory.** No engine pool counts a request being decoded. A decoded batch is larger than its wire bytes, a `Struct` especially: one boxed value per field. The server gets its own budget, `api.request_bytes`, charged from the wire size before a request is decoded and released when its Batches are handed to the engine, where `memory.ingest_bytes` takes over. It sits beside `memory.engine_budget_bytes`, not inside it (INVARIANTS C2 is about the engine's pools). The batch size limit defaults well below the engine's 64 MiB.
- **Limits at the door.** Message size, Primary key and Op id length, document count, `top_k`, filter depth and leaves, Shards per Collection, Collections per Tenant, with the engine's own limits as the ceiling.

## 13. Metrics

`GET /metrics` renders `Telemetry::snapshot()` in the Prometheus text format. The server installs the engine's `Telemetry` as the global recorder at start, as the bench does, so every existing `thoth_*` series is exported with no change at its call site.

The server adds its own through the same `metrics` facade, so they land in the same registry: `thoth_api_requests_total{method,code}`, `thoth_api_request_seconds{method}`, `thoth_api_request_bytes` (the request budget in use), `thoth_api_searches_in_flight`, `thoth_catalog_version`.

Rendering lives in `thoth-engine/src/telemetry.rs` because the bucket layout is private there:

- Counters and gauges render directly; the series key already holds sorted labels.
- A histogram has 1,024 log-linear buckets (64 powers of two, 16 steps each). Exported at one `le` per power of two, between its lowest and highest non-empty bucket, plus `+Inf` and `_count`: at most 65 series, usually under 20. Quantiles from `histogram_quantile` are then within a factor of two, coarser than the bench's 1/16.
- `_sum` does not exist today: `BoundedHistogram` keeps counts and a max. Either add a sum to it or export without one (Q8).

## 14. Security

This is the first trust boundary the project has.

- Listen on loopback by default. Exposing it further is an explicit configuration change.
- A static API key, compared in constant time, required on every method and on `/metrics`. Only a liveness probe is open.
- TLS is left to a reverse proxy in v1.
- **One Tenant in v1, but no code path knows that.** A request's Tenant is whatever its credential resolves to. In v1 the resolver has one entry, the configured key and Tenant. The catalog is keyed by `(tenant, name)`, Shard identities carry the Tenant id as they already do, and the Tenant never appears in a path or a message. Per-Tenant keys then replace the resolver's one entry with a table, and no client-visible name changes.

Everything a client sends is validated before the engine sees it, and the engine validates again (L9).

## 15. Leaving room for the clustering layer

Clustering is not designed here. This section lists what v1 does, and avoids, so that it can be added without changing the client contract.

**What v1 does:**

- **Coordinator and shard ops are separate** (section 4). In a cluster any node can coordinate; a shard op becomes an RPC to the node holding the Shard. tonic is then already in the process for that internal service.
- **The catalog is versioned and every change is one record** (section 7). A cluster replicates that sequence by consensus instead of writing it to one disk. Shard placement and leadership become new fields of a Shard's catalog entry beside its hash range.
- **Routing is by hash range** (section 9.1), so Shards can split and move.
- **Search is query then fetch** (section 9.3), the shape a distributed search needs.
- **The client contract already describes a distributed system.** Acknowledgements name a Shard. Freshness is per Shard. A batch is atomic per Shard. A Delete job is not atomic across Shards. "Durable under the configured commit policy" covers a replica quorum as well as a local sync. None of these has to be weakened later.
- **Ids are derived, not counted.** Collection ids are UUIDv7. Job ids come from the Op id. A server-generated Op id is random. No request depends on a counter held by one process.
- **Field ids change only with the catalog** (section 7), so document writes never wait on cluster metadata.

**What v1 deliberately avoids:** `hash mod n` routing; assigning field ids while documents are written; any response that promises atomicity across Shards; sessions or other per-connection server state; the Tenant in a path.

**What the engine already provides for it:** `ShardIdentity` and the Origin shard in every DocKey; per-Shard Op id deduplication; the Canonical log as the replication stream (storage design); Codebook versions agreed across a Collection's Shards, with a noted seam for the catalog.

**Known work for the clustering layer itself**, recorded so it is not mistaken for done: catalog consensus, placement and leader fencing, log replication, an internal shard service, moving the field dictionary under the catalog, the activation epoch for schema changes, and cross-Shard BM25 statistics.

## 16. Testing

- **Codec:** property tests that a document round-trips through payload and back, the number rule, and that the filter grammar round-trips through `encode_filter`.
- **Catalog:** create, alter, reopen; a crash at every write point through the crash-injection filesystem, each followed by a reconcile that reaches the committed declaration.
- **Calls:** each against a real Engine in a temp directory through the coordinator functions, on Collections of one and of several Shards: put then get, a batch across Shards, a retry after a partial batch, delete then get, a Delete job to completion on all Shards, search after the Derivers catch up.
- **Search merge:** over the same documents, a Collection of several Shards returns the same vector hits as a Collection of one.
- **Transport:** the generated HTTP routes and the gRPC methods return the same results; one test per error row of section 11.
- **Metrics:** the rendered text parses, and a known counter and histogram come out with the right values.

## 17. Implementation slices

Each becomes a child issue of the epic once this document is agreed.

1. **Spike:** the proto package, tonic, and one RPC through each HTTP/JSON generator. Decide Q1.
2. Crate skeleton, configuration, one Engine. Catalog store. Create, get and list Collections; the host opens their Shards; reconcile at start. Liveness probe.
3. Codec. Put, get, delete by Primary key, routed by hash range, with Op ids and the error mapping.
4. Batch: split by Shard, up-front validation, per-Shard outcomes, the request memory budget.
5. Engine: unfused clause lists. Search: fan-out, merge, fuse, fetch, the in-flight cap.
6. Delete jobs: fan-out and state.
7. Alter Collection, with definition states.
8. Engine: Prometheus rendering. `/metrics` and request metrics.
9. API key and the Tenant resolver, deadlines, graceful shutdown.

Slices 5 and 8 touch `thoth-engine`; both are additive and can be timed around the benchmarking branch.

## 18. Open questions

- **Q1. Which HTTP/JSON generator.** Decided by slice 1 among the options in section 5.
- **Q2. How field values travel.** `google.protobuf.Struct` (proposed): natural JSON, but every number is a double, so integers beyond ±2^53 are lost, and decoded requests are memory-heavy. Or a typed value message with distinct integer and float cases: exact and compact, but its JSON is `{"title": {"string": "..."}}`.
- **Q3. Exact cross-Shard ranking in v1.** Add the unfused clause lists to the engine (proposed), or ship v1 merging fused scores and accept worse multi-Shard results until later.
- **Q4. Undeclared fields.** Refuse (proposed, and what section 15 relies on), or assign ids on first sight.
- **Q5. Search view.** `search_view()` by default (proposed): cheap, and what the benchmarks measure, but a just-deleted document can still be returned until the visibility worker catches up. `search_view_latest()` closes that at one directory lookup per candidate. Default, or a per-request option.
- **Q6. A failed Shard.** Exit and let the supervisor restart (proposed), or reopen in place. With many Collections in one process, one failed Shard then restarts all of them.
- **Q7. Job state before the visibility worker has consumed the command.** Report `PENDING` for any id not found in the manifest (cannot tell a typo from a queued job), or add an engine accessor on the Operation directory.
- **Q8. Histogram `_sum`.** Add a sum to `BoundedHistogram`, or export without.
- **Q9. Dropping a Collection.** Needs an engine operation that removes a Shard's keyspaces and files. In v1, or later.
- **Q10. The host's home.** `thoth-server` first, the bench keeps its copy (proposed), or lift it into `thoth-engine` and move the bench onto it now.
- **Q11. Ceilings.** Shards per Collection and Collections per Tenant: what defaults.
- **Q12. One listener or two.** `/metrics` on the API listener (proposed), or a separate admin address.

## 19. Glossary additions this would make

- A name for the process. The glossary reserves **Engine** for the in-process host and lists "server", "node" and "instance" as words to avoid for it. The process that hosts an Engine and listens on a socket is a different thing, and in a cluster it is what a node is. This draft says "the server" and names the crate `thoth-server` until a term is chosen.
- **Catalog**: the versioned record of which Collections exist, their ids, Shards and hash ranges, fields and Index definitions. Already referred to in code comments and the storage design.
- **Field** (declared): a named top-level member of a document that the Collection's declaration lists.
- **Coordinator**: the part of a request's handling that is not local to one Shard.

Decisions in section 2 that will deserve an ADR once this document settles: gRPC as the contract, hash-range routing, declared fields.

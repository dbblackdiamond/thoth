# Thoth API layer: design

Status: **draft 0.1**, 2026-11-16. Branch `feat/api-layer`. Nothing here is decided until section 15 is empty.

The API layer is the process that hosts one Engine and exposes it to network clients. This document plans its surface and its implementation. It uses the vocabulary of `GLOSSARY.md`; section 16 lists the terms it would add.

## 1. Goal and scope

Seven calls, from the outside world to the Engine:

| # | Call | Engine primitive it lands on |
|---|------|------------------------------|
| 1 | Store a document | `Shard::append_batch` with one `Put` |
| 2 | Store a batch of documents | `Shard::append_batch` with many `Put`s (one Batch) |
| 3 | Get a document | `Shard::get(pk)` |
| 4 | Delete a document | `Shard::append_batch` with one `DeleteById` |
| 5 | Delete by filter | `visibility::submit_delete_job` (a Delete job) |
| 6 | Search | `Searcher::search(&shard.search_view(), &Query)` |
| 7 | Metrics for Prometheus | `Telemetry::snapshot()` |

Not in v1, named so nobody assumes them: replication and multi-node routing, online schema changes over the API, quotas, pagination or cursors beyond `top_k`, the MaxSim rescore (the engine reports it `Unsupported` until thoth-ng-nre.7), embedding inference (clients send vectors), gRPC.

## 2. What sits between the calls and the engine

The engine's public surface is per Shard and speaks ids and bytes. The seven calls speak names and JSON. Six things are missing between them, and they are most of this layer's work:

1. **A catalog.** Nothing maps a Collection name to `(tenant_id, collection_id)`, its Shards, its fields or its Index definitions. `schema.rs` and `vector/trainer.rs` both carry a `shortcut:` waiting for one.
2. **A Shard host.** A serving Shard is a `Shard` plus a `Searcher` (text and filter definitions), one `VectorIndex` per vector field, and a `Deriver` on a `DerivedWorker` fed with all their builders. That wiring exists only in the bench today (`ShardRig`, `thoth-bench/src/soak.rs`).
3. **A document codec.** A payload is one CBOR map keyed by `u16` field id (ADR-0002), and vectors travel beside it as inline vectors. Clients send JSON with field names. The Collection's field dictionary (`FieldDictionaryStore`) does the name-to-id part.
4. **Hit hydration.** `Results.hits` are `(DocKey, score)`. A client wants its Primary key and fields back. `SearchView::read_frames` reads the Puts through the same pin.
5. **Routing.** Primary key to Shard for calls 1 to 4, fan-out and merge for 5 and 6. Trivial with one Shard per Collection; a real design problem with more (section 7).
6. **Prometheus rendering.** The registry and its log-linear histograms exist; `MetricsSnapshot`'s `Display` is a private line format, not the exposition format.

## 3. Shape of the layer

A new workspace crate, `thoth-server`: a library and one binary. `thoth-engine` stays a library with no network code.

```text
client ── HTTP/JSON ──▶ thoth-server
                          http      routes, body limits, error mapping, request metrics
                          catalog   Collections: name -> ids, Shards, fields, Index definitions
                          host      per Shard: Shard + Searcher + VectorIndex(es) + DerivedWorker
                          codec     JSON <-> CBOR payload + inline vectors, filter JSON <-> Filter
                          router    Primary key -> Shard; fan-out for search and Delete jobs
                        thoth-engine (one Engine per process)
```

Handlers are thin. Each call is a plain async function on a `Collection` value that the HTTP handler calls, so the same functions are testable without a socket and reusable by another transport later. No trait, no transport abstraction.

**Engine changes this needs.** One, additive: a Prometheus text rendering of `MetricsSnapshot` in `telemetry.rs`, because the histogram buckets are private there (section 11). Everything else is already public: `append_batch`, `get`, `submit_delete_job`, `search_view`, `read_frames`, the pinned manifest's `visibility` (job status) and `schema`, `FieldDictionaryStore`. Keeping this list at one matters while benchmarking is still moving the engine.

**New dependencies.** An HTTP server (proposed: `axum`, on the tokio the engine already uses), tokio's `rt-multi-thread`, `net` and `signal` features, and `serde_json` (already pinned). All pinned exactly, as the workspace does.

## 4. Wire format

Proposed: HTTP/1.1 with JSON bodies. Prometheus scrapes over HTTP, so one stack serves all seven calls. Paths are versioned under `/v1`.

A document on the wire is a Primary key and a map of named fields. A vector is a field like any other; the codec knows from the Collection's definition which fields are vectors.

```json
{ "pk": "doc-1", "fields": { "title": "Disk-first search", "year": 2024, "embedding": [0.12, -0.03] } }
```

The Primary key is a UTF-8 string of at most 512 bytes (`MAX_PK_BYTES`), percent-encoded in paths.

Every mutating call takes an optional `Op-Id` header (at most 128 bytes, `MAX_OP_ID_BYTES`): the Batch's Op id. A retry with the same Op id and the same content returns the first outcome without appending; the same Op id with other content is a conflict. Without the header the server generates one, and a retry is then a new Batch. The engine refuses Op ids starting with its reserved prefix; so does the server.

### 4.1 Store a document

```text
PUT /v1/collections/{collection}/documents/{pk}
{ "title": "...", "year": 2024, "embedding": [...] }

200 { "shard": 1, "seq": 1042 }
```

The body is the fields map. An upsert: it creates a new Revision and supersedes the Current revision. `seq` is the Put's Seq, so `(shard, seq)` is the Revision's DocKey. The response is sent once the Batch is in the Committed prefix.

### 4.2 Store a batch of documents

```text
POST /v1/collections/{collection}/batches
Content-Type: application/x-ndjson
{"pk":"doc-1","fields":{...}}
{"pk":"doc-2","fields":{...}}

200 { "shard": 1, "first_seq": 2000, "last_seq": 2003 }
```

One request is one Batch: at most 10,000 documents and 64 MiB encoded (`MAX_BATCH_RECORDS`, `MAX_BATCH_BYTES`), acknowledged all-or-nothing per Shard. Document `i` has Seq `first_seq + 1 + i`. Newline-delimited JSON so the server can transcode one document at a time and never hold a 64 MiB JSON tree (section 10). What the same Primary key twice in one Batch does is not checked yet; the slice that builds this call pins it with a test.

Puts only in v1. The engine's Batch also carries `DeleteById`; a line shape `{"delete":"doc-9"}` can be added without breaking this one.

### 4.3 Get a document

```text
GET /v1/collections/{collection}/documents/{pk}[?vectors=true]

200 { "pk": "doc-1", "shard": 1, "seq": 1042, "fields": {...} }
404
```

The Current revision, or 404 if the key was never written or is deleted. Reads its own writes: the PK directory applies a Batch before it is acknowledged. Vectors are left out unless asked for, and come back as stored: f16, so not bit-identical to what was sent.

### 4.4 Delete a document

```text
DELETE /v1/collections/{collection}/documents/{pk}

200 { "shard": 1, "seq": 1043 }
```

A one-mutation Batch holding a `DeleteById`. It succeeds whether or not the key existed: the engine does not report it, and a get-then-delete would race.

### 4.5 Delete by filter

```text
POST /v1/collections/{collection}/delete-jobs
{ "filter": { "and": [ {"eq": {"field": "lang", "value": "fr"}}, {"range": {"field": "year", "lt": 2020}} ] } }

202 { "job_id": "9f3c2a1e5b7d4c80", "seq": 1044 }

GET /v1/collections/{collection}/delete-jobs/{job_id}
200 { "state": "pending" | "completed" | "aborted", "resolved": 1200 }
```

This is asynchronous by the engine's design (ADR-0006, INVARIANTS VG5): the call appends a `DeleteByFilter` command and returns; the visibility worker resolves it. It deletes the Revisions that match and were live at the Snapshot cut, the Seq just before the command. A document put after the cut is never touched. No partial job is ever visible to search, and `get` stops returning the keys when the job's completion commits.

A **filter** only, never a ranked query: a text or vector clause has no "all matches" to delete. The filter grammar is the search filter's (section 4.6).

The job id is 64 bits, derived from the Op id (`BLAKE3(op_id)`, first 8 bytes), so a retry with the same `Op-Id` names the same job and the engine deduplicates it.

Two properties the API must respect:

- Jobs on a Shard run FIFO and each costs manifest publications. `VisibilityState.completed_jobs` keeps every job id that ever ran and is never pruned. Delete jobs are for occasional bulk deletes, not a per-request primitive; the server rate-limits them per Collection.
- A job the visibility worker has not consumed yet is in none of the manifest's lists (open question Q8).

### 4.6 Search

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
  "hits": [ { "pk": "doc-1", "score": 0.0325, "fields": {"title": "...", "year": 2024} } ],
  "score_kind": "rrf",
  "incomplete": false,
  "freshness": { "indexed_seq": 1200, "committed_seq": 1250, "visibility_seq": 1240 }
}
```

`text`, `vector` and `filter` are each optional and map one to one onto `Query`. Text alone scores BM25 (`score_kind: "bm25"`); a vector clause, alone or with text, scores by reciprocal rank fusion (`"rrf"`); a filter alone returns its matches unscored in DocKey order (`"unscored"`). `text.fields` defaults to every text-indexed field at boost 1. `top_k` is required and at most `text_index.max_top_k`.

Each hit costs one frame read, to turn its DocKey into a Primary key. `fields` picks which payload fields come back: omitted returns all of them, `[]` returns none. Vectors are never returned by search.

`incomplete` and `freshness` are the engine's `Results.incomplete` and `Freshness`, passed through. A client that wrote Seq `n` knows its write is searchable when `indexed_seq >= n`.

Filter grammar, one JSON object per node of the `Filter` AST:

```text
{"and": [f, ...]}   {"or": [f, ...]}   {"not": f}
{"eq":    {"field": name, "value": bool | number | string}}
{"in":    {"field": name, "values": [...]}}
{"range": {"field": name, "gt" | "gte": number, "lt" | "lte": number}}
```

Bounded by `text_index.max_filter_depth` and `max_filter_leaves`, checked before the query runs.

### 4.7 Metrics

```text
GET /metrics
200 text/plain; version=0.0.4
```

Section 11.

## 5. Catalog: Collections and their definitions

Every call names a Collection, so one must exist before call 1 works, and call 6 needs Index definitions. Creating Collections is not among the seven calls. Proposed for v1: the catalog is the server's configuration file, read at start.

```yaml
engine: { ... }            # EngineConfig, unchanged
api:
  listen: 127.0.0.1:7700
collections:
  - name: articles
    id: 0192f0c1-7b1e-7c3a-9a55-2f1c6d0e4b11     # collection_id, never reused
    shards: 1
    fields:
      title:     { text: {} }                     # AnalyzerConfig; {} is the English default
      body:      { text: { stemmer: null } }
      lang:      { filter: true }
      year:      { filter: true }
      embedding: { vector: { dims: 768, metric: cosine } }
      author:    {}                               # stored, not indexed
```

At start the server opens each Collection's field dictionary, resolves the declared names to field ids, opens its Shards, and reconciles each Shard's Schema with the declaration: definitions the Schema lacks are registered (and Backfill starts), definitions no longer declared are dropped. `Searcher::new` already registers what it is handed, and warns that a definition still listed after a drop comes back; reconciling from one declaration is what keeps that from surprising anyone.

Consequences to accept or reject: a schema change is an edit and a restart; removing a Collection from the file stops serving it but deletes nothing.

**Unknown fields.** A document field that the Collection does not declare is refused (400). The alternative, assigning ids on first sight, lets any client spend the Collection's 65,536 field ids and 4,096 active fields with random names, and each new name is a synced file write on the ingest path. Open as Q5.

## 6. Document codec

JSON to a `Put`:

- Each declared, non-vector field becomes one entry of the CBOR payload map under its field id. JSON null, bool, number, string, array and object map to their CBOR counterparts; integers stay integers. Nested object keys stay strings: only top-level names go through the field dictionary.
- Each vector field becomes an inline vector (`InlineVector::f32`, or `f32_rows` for a multi-vector field given as an array of arrays), stored as f16. The engine refuses a value outside f16's finite range and a shape that breaks the field's registered definition (`AppendError::InvalidVector`, SC7).
- The engine validates the encoded payload again at its boundary (L9), so the codec is not the only check.

A `Revision` back to JSON is the inverse, through `FieldDictionaryStore::name`. A field id with no name in the dictionary cannot happen for data written through this layer and is a 500 if it does.

## 7. Routing and Shards

With one Shard per Collection there is nothing to route, a Batch is atomic as a whole, and search scores need no merge. That is the proposed v1 (Q3).

More than one Shard per Collection changes the contract, not only the code:

- A Batch splits into one engine Batch per Shard and is atomic per Shard only. The response becomes a list of per-Shard outcomes, and a partial failure is possible.
- Search fans out and merges per-Shard top-k lists. BM25 scores come from per-Shard statistics and RRF scores from per-Shard ranks, so the merged order is an approximation of a single-Shard search over the same documents.
- A Delete job becomes one job per Shard with one id, and completes when all have. It is not atomic across Shards (the storage design says so too).
- The Primary-key-to-Shard function is permanent once data exists.

The wire format above already carries `shard` in every acknowledgement so that adding Shards later does not change response shapes.

## 8. What clients may rely on

| Call | Guarantee |
|------|-----------|
| Put, batch, delete | Acknowledged means in the Committed prefix: durable under the configured commit policy. |
| Get | Reflects every acknowledged Batch. |
| Search | Trails writes by the Indexing lag. The Ingest throttle holds that lag near `search.freshness_target` (30 s by default) by slowing appends (ADR-0007). `freshness` says exactly what a response covered. |
| Search after a delete or upsert | With the default view, a Revision killed by a mutation the visibility worker has not consumed can still appear (Q6). |
| Delete by filter | Asynchronous. Exactly the matches live at the Snapshot cut; all-or-nothing visibility. |
| Batch | All-or-nothing per Shard. |
| Retry with the same Op id | Same outcome, nothing appended twice, inside the dedupe retention window. |

A request that times out while its Batch is queued may still commit. That is why a client that cares retries with the same Op id.

## 9. Errors

One body shape: `{ "error": { "code": "op_id_conflict", "message": "..." } }`.

| Engine outcome | Status | Code |
|----------------|--------|------|
| Body is not valid JSON, undeclared field, bad filter, `SearchError::InvalidQuery` | 400 | `invalid_request` |
| `AppendError::Refused`, `InvalidVector`, `ReservedOpId` | 400 | `refused` |
| `SearchError::NotIndexed` | 400 | `not_indexed` |
| Unknown Collection, missing document, unknown job | 404 | `not_found` |
| `AppendError::OpIdConflict` | 409 | `op_id_conflict` |
| `BatchBytesTooLarge`, body over the configured limit | 413 | `too_large` |
| `SearchError::Unsupported` | 501 | `unsupported` |
| `SearchError::IndexNotReady` (a definition is backfilling) | 503 + `Retry-After` | `index_not_ready` |
| Request deadline passed waiting on the throttle or a budget | 503 + `Retry-After` | `overloaded` |
| `AppendError::Failed`, `LogError::WriterStopped`, `SearchError::Closed` | 503 | `shard_unavailable` |
| Corruption, filesystem errors | 500 | `internal` |

`AppendError::Failed` means the Shard's writer is gone and the Shard must be reopened. Proposed: the server does not try to reopen in place. It turns unready, logs, and exits non-zero; its supervisor restarts it and the engine's open path does the recovery it is tested for (Q7).

## 10. Backpressure, limits and concurrency

- **Runtime.** A tokio multi-thread runtime. `append_batch` and `submit_delete_job` are async and awaited directly. `get`, `search` and hydration do blocking file reads and run under `spawn_blocking`.
- **Ingest.** The engine already backpressures: a Batch waits on the Ingest throttle, then on the ingest bytes budget, then on the group-commit backlog (L10, L12). The server adds a request deadline and nothing else.
- **Search.** A search waits for one of the Engine's searching cores (`cpu.max_searching_cores`). Without a cap in front, a burst parks one blocking thread per waiting search. The server holds a semaphore of in-flight searches, a small multiple of the searching cores, and refuses with `overloaded` when the wait passes the deadline.
- **Request memory.** No engine pool counts a request body being read and transcoded. The server gets its own budget, `api.request_bytes`, taken before a body is read and released when the Batch is handed to the engine, where `memory.ingest_bytes` takes over. It sits beside `memory.engine_budget_bytes`, not inside it (INVARIANTS C2 is about the engine's pools).
- **Limits at the door.** Body size, Primary key and Op id length, document count, `top_k`, filter depth and leaves are checked before any work, with the engine's own limits as the ceiling.

## 11. Metrics

`GET /metrics` renders `Telemetry::snapshot()` in the Prometheus text format. The server installs the engine's `Telemetry` as the global recorder at start, as the bench does, so every existing `thoth_*` series is exported with no change at its call site.

The server adds its own through the same `metrics` facade, so they land in the same registry: `thoth_api_requests_total{route,status}`, `thoth_api_request_seconds{route}`, `thoth_api_request_bytes` (the request budget in use), `thoth_api_searches_in_flight`.

Rendering lives in `thoth-engine/src/telemetry.rs` because the bucket layout is private there:

- Counters and gauges render directly; the series key already holds sorted labels.
- A histogram has 1,024 log-linear buckets (64 powers of two, 16 steps each). Exported at one `le` per power of two, between its lowest and highest non-empty bucket, plus `+Inf` and `_count`: at most 65 series, usually under 20. Quantiles from `histogram_quantile` are then within a factor of two, coarser than the bench's 1/16.
- `_sum` does not exist today: `BoundedHistogram` keeps counts and a max. Either add a sum to it or export without one (Q9).

## 12. Security

This is the first trust boundary the project has. Proposed for v1 (Q4):

- Listen on loopback by default. Exposing it further is an explicit configuration change.
- An optional static API key, compared in constant time, required on every route except a liveness probe.
- TLS is left to a reverse proxy.
- One Tenant, named in configuration. The Tenant is never in a URL: when per-Tenant credentials arrive, the Tenant comes from the credential and no path changes.
- `/metrics` exposes Shard labels (`tenant.collection.shard`); it is behind the same key.

Everything a client sends is validated before the engine sees it, and the engine validates again (L9).

## 13. Testing

- **Codec:** property tests that JSON to payload to JSON round-trips, and that the filter grammar round-trips through `encode_filter`.
- **Calls:** each of the seven against a real Engine in a temp directory through the plain `Collection` functions: put then get, batch atomicity on a refused document, delete then get, a Delete job to completion, search after the Deriver catches up, and the Op id retry and conflict cases.
- **HTTP:** one test per error row of section 9 through the router, without a socket.
- **Metrics:** the rendered text parses, and a known counter and histogram come out with the right values.

## 14. Implementation slices

Each is a child issue of the API layer epic once this document is agreed.

1. Crate skeleton, configuration, one Engine, one Collection with one Shard opened through the host (the bench's `ShardRig`, lifted). Liveness probe.
2. Codec: documents and the field dictionary.
3. Put, get, delete by Primary key, with Op ids and the error mapping.
4. Batch (NDJSON) and the request memory budget.
5. Search: query and filter grammar, hydration, the in-flight cap.
6. Delete jobs: submit and status.
7. Prometheus rendering in the engine, `/metrics`, request metrics.
8. API key, deadlines, graceful shutdown.

Slice 7 is the only one that touches `thoth-engine`; it can go first or last depending on what the benchmarking branch is doing to `telemetry.rs`.

## 15. Open questions

Q1 to Q4 shape everything else.

- **Q1. Protocol.** HTTP/JSON (proposed), gRPC, or both.
- **Q2. Where Collections come from.** The configuration file (proposed), or create and alter calls in v1.
- **Q3. Shards per Collection in v1.** One (proposed), or hash routing with fan-out now.
- **Q4. Tenancy and authentication in v1.** One configured Tenant and an optional static key (proposed), or more.
- **Q5. Undeclared fields.** Refuse (proposed), or assign ids on first sight per Collection setting.
- **Q6. Search view.** `search_view()` by default (proposed): cheap, and what the benchmarks measure, but a just-deleted document can still be returned until the visibility worker catches up. `search_view_latest()` closes that at one directory lookup per candidate. Default, or a per-request option.
- **Q7. A failed Shard.** Exit and let the supervisor restart (proposed), or reopen in place.
- **Q8. Job status before the visibility worker has consumed the command.** Report `pending` for any id not found in the manifest (cannot tell a typo from a queued job), or add an engine accessor on the Operation directory.
- **Q9. Histogram `_sum`.** Add a sum to `BoundedHistogram`, or export without.
- **Q10. One listener or two.** `/metrics` on the API listener (proposed), or a separate admin address.
- **Q11. The host's home.** `thoth-server` first, the bench keeps its copy (proposed), or lift it into `thoth-engine` and move the bench onto it now.
- **Q12. Batch body.** NDJSON (proposed) or a JSON array.

## 16. Glossary additions this would make

- A name for the process. The glossary reserves **Engine** for the in-process host and lists "server", "node" and "instance" as words to avoid for it. The process that hosts an Engine and listens on a socket is a different thing and needs its own term; this draft says "the server" and names the crate `thoth-server` until one is chosen.
- **Catalog**: the record of which Collections exist, their ids, Shards, fields and Index definitions. Already referred to in code comments and the storage design.
- **Field** (declared): a named top-level member of a document that the Collection's definition lists.

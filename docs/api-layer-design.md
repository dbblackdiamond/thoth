# Thoth API layer: design

Status: **draft 0.10**, 2026-11-19. Branch `feat/api-layer`, epic `thoth-ng-mzk2`.

The API layer is the Server: the process that hosts one Engine and exposes it to network clients. This document plans its surface and its implementation. It uses the vocabulary of `GLOSSARY.md`; section 19 lists the terms it added.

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

Not in v1, named so nobody assumes them:

- gRPC, and the clustering layer itself (section 15 is what v1 does so that it can be added).
- Changing a Collection's Shard count, and quotas.
- Listing every document of a Collection. An empty search returns a random set instead (section 6.7).
- Partial update of a document, conditional put, deletes inside a batch.
- Waiting for a write to be searchable, and per-request search tuning.
- Multi-vector fields and the MaxSim rescore (the engine reports it `Unsupported` until thoth-ng-nre.7).
- Compression of requests or responses in the Server; a reverse proxy may compress responses.
- Embedding inference: clients send vectors.
- An SDK, a CLI or a Postman collection.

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
| 2026-11-16 | When a Shard fails, the Server turns unready and exits; its supervisor restarts it. Thoth runs mostly in Kubernetes, which restarts the pod. |
| 2026-11-16 | An unknown Delete job id is reported not found. Only a job in progress reads `pending`. This replaces an earlier answer that reported any unknown id as `pending`, and costs a fourth engine change (section 6.6). |
| 2026-11-16 | The admin port takes no key in v1. |
| 2026-11-16 | A dropping Collection keeps its name taken until the drop finishes, but does not count against the Tenant's Collection limit. A drop cannot be cancelled. |
| 2026-11-16 | Histograms are exported with `_sum`, as Prometheus expects; the engine's histogram gains a sum. |
| 2026-11-16 | TLS is terminated by a reverse proxy. The Server speaks plain HTTP. |
| 2026-11-16 | The Shard host is written in `thoth-server`; the bench keeps its own copy. |
| 2026-11-16 | Collections per Tenant: 1 by default. The ceiling on Shards per Collection is set from benchmark results. |
| 2026-11-16 | Two listeners. `/metrics` is served on an admin port, which will also carry cluster operations. |
| 2026-11-19 | A dropped field's name cannot be declared again. The ideal, for later: the engine gives the name a fresh field id, so it can be. |
| 2026-11-19 | A written value is checked against its field's declared index and refused if it does not fit. An alter does not check documents already stored. |
| 2026-11-19 | A vector field's dimensions and metric cannot be altered. Multi-vector fields are not in the v1 API. |
| 2026-11-19 | The same Primary key twice in one batch is refused. |
| 2026-11-19 | Vectors are accepted as a JSON array or as base64 of little-endian 16-bit floats, and returned as JSON arrays. |
| 2026-11-19 | A search with no clause and no filter returns a random set of documents. This costs a sixth engine change. |
| 2026-11-19 | Search paginates with `page_size` and `pagination_token`, up to `top_k`. Without `page_size`, all `top_k` hits come back at once. The token holds no server state: each page reruns the ranking. |
| 2026-11-19 | Search returns vectors for the vector fields a request names, none by default. |
| 2026-11-19 | Delete jobs can be listed, most recently finished first. A finished job reports when it finished, and a completed one its final count; this costs a fifth engine change. |
| 2026-11-19 | Creating a Collection is synchronous. |
| 2026-11-19 | A Shard that cannot open at start leaves the Server alive and never ready, reporting the cause on the admin port. |
| 2026-11-19 | Two classes of key: creating, altering and dropping a Collection need a management key, which is also accepted everywhere else. Keys are sent as `Authorization: Bearer` and read at start from files. |
| 2026-11-19 | One YAML configuration file, no environment overrides. JSON logs to stdout. No distributed tracing. |
| 2026-11-19 | The OpenAPI file is written by hand and checked by tests. |
| 2026-11-19 | The process is the **Server**; the crate and binary are `thoth-server`. "Node" is kept for a member of a cluster. |
| 2026-11-19 | Every path names the Tenant: `/v1/tenants/{tenant}/collections/...`. This replaces the earlier choice of taking the Tenant from the key alone: adding the segment after clients exist would change every path. When the configuration names no Tenant, it is `default`. |
| 2026-11-19 | Storing one document stays `PUT`: it creates or replaces at a key the client chose. Storing a batch is `POST` on the same `documents` path. |
| 2026-11-19 | In a search request, the fields and vectors to return are `return_fields` and `return_vectors`, so they are not confused with `text.fields`, the fields searched. |
| 2026-11-19 | A write held by the engine's backpressure longer than a short wait is refused with 429 and `Retry-After`. This costs a seventh engine change. |
| 2026-11-19 | Deleting every document of a Collection is a Delete job that matches everything. It can be started with the filter `{"all": true}` or with `DELETE .../documents`. |
| 2026-11-19 | Engine changes are made on `feat/api-layer` as separate commits. `feat/ds2-storage-engine` is merged into it regularly; merging back waits for the owner's word. |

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
- **The coordinator never touches a `Shard`.** It calls shard ops: `append`, `get`, `submit_delete_job`, `delete_job_state`, `delete_jobs`, `search_clauses`, `fetch`. A shard op takes a Shard and plain data and returns plain data, with no in-process handle in either. In v1 a shard op is a function call; in a cluster it becomes an internal RPC to the node that holds the Shard, and the coordinator does not change (section 15).

**Engine changes this needs.** Seven, all additive:

1. A Prometheus text rendering of `MetricsSnapshot` in `telemetry.rs`, because the histogram buckets are private there, and a running sum in `BoundedHistogram` for `_sum` (section 13).
2. A search entry point that returns each ranked clause's list with its native score (BM25 score, vector distance) before fusion. Today `Searcher::search` fuses inside the Shard and a hit carries only its RRF score, which cannot be merged across Shards without losing results (section 9.3). The lists already exist at `search/exec.rs`, just before the `rrf` call.
3. Removing a closed Shard's `ops`, `pk` and `vis` keyspaces from the Engine's fjall Database, for dropping a Collection (section 6.8). fjall has `Database::delete_keyspace`; the Engine does not expose it.
4. A read-only lookup of whether a Shard's Operation directory holds a Delete job's Op id, for telling a queued job from an unknown one (section 6.6). The directory has the lookup internally (`OpDirectory::lookup`); it is not public.
5. The final count and the finish time of each finished Delete job, kept in the manifest (section 6.6). Today `VisibilityState.completed_jobs` holds ids only. The count is written to the log in `DeleteJobDone` and not kept; the finish time is the `committed_at_ms` of the Batch that holds that record. The manifest is CBOR with defaulted fields, so a new field is additive: an older manifest reads as "no count, no time".
6. A random set of a Shard's live Revisions, for the empty search (section 6.7). Today a search with no clause and no filter returns the oldest live Revisions, the same on every call (`filter_only` in `search/exec.rs`). The change picks random rows across the Shard's Segments and keeps the live ones, from a seed the caller passes. It is not designed yet.
7. An append that gives up before the writer, for answering 429 under backpressure (section 12). Today `append_batch` waits without bound on the Ingest throttle and the two ingest budgets, and a caller cannot tell a Batch still waiting for admission from one already handed to the writer. The new entry point takes a bound on that wait. When the bound passes it returns a backpressure error with nothing appended, carrying the throttle's estimate of the delay. Once the Batch is handed to the writer it behaves as today. It is not designed yet.

Everything else is already public: `append_batch`, `get`, `submit_delete_job`, `search_view`, `read_frames`, the pinned manifest's `visibility` and `schema`, `Shard::add_index` and `drop_index`, `FieldDictionaryStore`, `hybrid::rrf`.

The host is written in `thoth-server` from the bench's `ShardRig`; the bench keeps its copy, so this work does not touch code the benchmarking uses.

**New dependencies.** An HTTP server (proposed: `axum`, on the tokio the engine already uses), tokio's `rt-multi-thread`, `net` and `signal` features, and `serde_json` (already pinned). All pinned exactly, as the workspace does.

### 4.1 Listeners and lifecycle

Two listeners, each with its own bind address:

- **The API port** serves every call of section 6 except metrics. It requires a key (section 14) and sits behind the reverse proxy that terminates TLS.
- **The admin port** serves `GET /metrics`, a liveness probe and a readiness probe. It is for the cluster's own network: Prometheus and the kubelet reach it, clients do not. In v1 everything on it is read-only and it takes no key. Cluster operations will be added to this port later, and they will need authentication of their own before they are.

Lifecycle, written for Kubernetes but not dependent on it:

- **Start.** Open the Engine, load the catalog, reconcile every Collection (section 7). The readiness probe (`GET /readyz`) fails until that is done; the liveness probe (`GET /livez`) passes as soon as the process is up, so a long recovery is not killed. If the Engine or the catalog itself cannot be opened, the process exits non-zero: there is nothing to report on.
- **A Shard that cannot open at start.** The Server stays alive and never becomes ready: exiting would only make the supervisor restart it into the same failure. The readiness probe answers 503 with a JSON body that names each Collection and Shard that is not open and why, and a gauge per Shard says the same (section 13). No Collection is served, including the healthy ones: every API call answers 503 `shard_unavailable`. The same holds when a Shard fails to open during a create.
- **A failed Shard.** `AppendError::Failed` or a stopped writer means the Shard must be reopened. The Server does not reopen in place: it fails readiness, logs the cause, and exits non-zero. The supervisor restarts it and the engine's open path does the recovery it is tested for. One failed Shard therefore restarts every Collection in the process.
- **Stop.** On SIGTERM: fail readiness, stop accepting requests, let requests in flight finish up to a deadline, then drop the hosts so each Shard's writer drains its queue.
- **Data.** One process owns one data directory, on a persistent volume. Two processes on one directory are refused by the engine's own open checks, not by this layer.

### 4.2 Configuration and logs

One YAML file, named on the command line, with two sections: `engine:` is the engine's `EngineConfig`, and `server:` holds this layer's settings (bind addresses, the Tenant's name and id, key files, limits). No environment variable overrides a value.

Settings under `server:` as built in slice 1: `data_dir` (required; the engine's configuration has no data directory of its own), `api_bind` (default `127.0.0.1:8080`), `admin_bind` (default `127.0.0.1:8081`), `tenant: {name, id}`, `max_collections_per_tenant` and `max_shards_per_collection` (both 1).

Logs are structured JSON lines on stdout, each carrying the id of the request it belongs to. No distributed tracing in v1.

## 5. The contract

HTTP/1.1, JSON request and response bodies, paths versioned under `/v1`. Section 6 is the contract until the first endpoints exist. From then on it is an OpenAPI file checked into the repository, written by hand, and the HTTP tests check the Server's responses against it.

Conventions that hold for every call:

- **Op id.** Every mutating call takes an optional `Op-Id` header (at most 128 bytes, `MAX_OP_ID_BYTES`): the Op id. A retry with the same Op id and the same content returns the first outcome without appending; the same Op id with other content is a conflict. Without the header the Server generates one, and a retry is then a new Batch. Op ids starting with the engine's reserved prefix are refused.
- **Tenant.** Every path starts with the Tenant: `/v1/tenants/{tenant}/...`. `{tenant}` is the Tenant's name, under the same rules as a Collection name (section 6.8). v1 serves one Tenant, whose name and id are set in the configuration. When the configuration names no Tenant, the Tenant is `default`, with id 1. A Tenant that does not exist and a Tenant the key may not act for get the same answer, not found, so a key cannot be used to probe for Tenants.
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

`fields` is the payload, under declared top-level names. `vectors` holds the document's vectors by field name, apart from the payload as the engine stores them.

A value must fit what its field declares (section 6.8), or the document is refused:

| Field declared with | Accepted values |
|---------------------|-----------------|
| a text definition | a string, or an array of strings |
| a filter definition | a bool, a number or a string, or an array of those |
| both | what both accept: a string, or an array of strings |
| neither (stored only) | any JSON |
| a vector definition | a vector of the declared dimensions, in `vectors` |

`null` is accepted for any field.

A vector is written in one of two forms:

- a JSON array of numbers;
- a base64 string of little-endian 16-bit floats, the precision the engine stores. It is several times smaller than the array and needs no number parsing, which matters for bulk loads.

Responses always return vectors as JSON arrays. A 16-bit value written as a JSON number reads back exactly.

### 6.2 Store a document

```text
PUT /v1/tenants/{tenant}/collections/{collection}/documents/{pk}
{ "fields": {...}, "vectors": {...} }

200 { "shard": 3, "seq": 1042 }
```

`PUT`, not `POST`. The call creates the document or replaces it, at a key the client chose, and repeating it gives the same result. That is HTTP's definition of `PUT`, and it lets clients and proxies retry the call on their own. `POST` is kept for calls with no single resource to replace: a batch, a search, a Delete job. `PATCH` stays free for a partial update later. Vespa's document API assigns the verbs the other way, `POST` to store and `PUT` to update in part; this API follows HTTP's definitions.

An upsert: it creates a new Revision and supersedes the Current revision. `(shard, seq)` is the new Revision's DocKey. The response is sent once the Batch is in the Committed prefix.

### 6.3 Store a batch of documents

```text
POST /v1/tenants/{tenant}/collections/{collection}/documents
{ "documents": [ {"pk": "doc-1", "fields": {...}}, {"pk": "doc-2", "fields": {...}} ] }

200 { "shards": [ { "shard": 1, "first_seq": 2000, "last_seq": 2003, "documents": 2 },
                  { "shard": 3, "first_seq": 880,  "last_seq": 882,  "documents": 1 } ] }
```

At most 10,000 documents and 16 MiB per request by default (section 12); the engine's own ceilings are 10,000 and 64 MiB encoded (`MAX_BATCH_RECORDS`, `MAX_BATCH_BYTES`). The request becomes one engine Batch per Shard it touches, each atomic. Section 9.2 says what that means for the request as a whole.

The Server decodes the `documents` array one element at a time, encoding each document as it goes, so it never builds a JSON tree of the whole request (section 12).

`POST`, not `PUT`. A `PUT` replaces the resource its path names with the body. On `.../documents` that would mean "make the Collection hold exactly these documents", removing every other one. A batch adds or replaces the documents it lists and leaves the rest alone, which is what `POST` on a collection means. It is still safe to retry, through the Op id.

Puts only in v1. The engine's Batch also carries `DeleteById`; a `deletes` member can be added to the request without breaking this shape.

The same Primary key twice in one request is refused, before anything is appended. The engine itself would append both and let the later one win (`log/writer.rs`).

### 6.4 Get a document

```text
GET /v1/tenants/{tenant}/collections/{collection}/documents/{pk}[?vectors=true]

200 { "pk": "doc-1", "shard": 3, "seq": 1042, "fields": {...} }
404
```

The Current revision, or not found if the key was never written or is deleted. Reads its own writes: the PK directory applies a Batch before it is acknowledged. Vectors are left out unless asked for, and come back as JSON arrays of the stored 16-bit values: not bit-identical to an array that was sent in higher precision.

### 6.5 Delete a document

```text
DELETE /v1/tenants/{tenant}/collections/{collection}/documents/{pk}

200 { "shard": 3, "seq": 1043 }
```

A one-mutation Batch holding a `DeleteById`. It succeeds whether or not the key existed: the engine does not report it, and a get-then-delete would race.

### 6.6 Delete by filter

```text
POST /v1/tenants/{tenant}/collections/{collection}/delete-jobs
{ "filter": { "and": [ {"eq": {"field": "lang", "value": "fr"}}, {"range": {"field": "year", "lt": 2020}} ] } }

202 { "job_id": "9f3c2a1e5b7d4c80", "state": "pending" }

GET /v1/tenants/{tenant}/collections/{collection}/delete-jobs/{job_id}
200 { "job_id": "9f3c2a1e5b7d4c80", "state": "pending" | "completed" | "aborted", "resolved": 1200,
      "finished_at": "2026-11-19T17:43:05Z" }
404

GET /v1/tenants/{tenant}/collections/{collection}/delete-jobs
200 { "jobs": [ { "job_id": "9f3c2a1e5b7d4c80", "state": "pending", "resolved": 300, "filter": {...} },
                { "job_id": "41c07be2a9d35f16", "state": "completed", "resolved": 1200,
                  "finished_at": "2026-11-19T17:43:05Z" },
                { "job_id": "0d8e6f1b2c4a7935", "state": "aborted", "finished_at": "2026-11-12T08:02:11Z" } ] }
```

`resolved` is the number of documents the job has deleted: each document whose Current revision at the job's cut matched and that no earlier job had deleted, counted once. It is so far while `pending`, final once `completed`. An aborted job deleted nothing and reports none. `finished_at` is present once a job is `completed` or `aborted`, in UTC.

Asynchronous by the engine's design (ADR-0006, INVARIANTS VG5): the call appends a `DeleteByFilter` command to every Shard of the Collection and returns; each Shard's visibility worker resolves it. On each Shard it deletes the Revisions that match and were live at that Shard's Snapshot cut, the Seq just before the command. A document put after the cut is never touched. Within a Shard no partial job is ever visible; across Shards the job completes Shard by Shard (section 9.4).

A **filter** only, never a ranked query: a text or vector clause has no "all matches" to delete. The filter grammar is the search filter's.

**Deleting every document** of a Collection, keeping the Collection, is a Delete job that matches everything. It can be started in two ways, which do the same thing and answer the same way, 202 with a job id:

```text
POST   /v1/tenants/{tenant}/collections/{collection}/delete-jobs     { "filter": { "all": true } }
DELETE /v1/tenants/{tenant}/collections/{collection}/documents

202 { "job_id": "9f3c2a1e5b7d4c80", "state": "pending" }
```

The `all` filter is accepted only in a Delete job, not in a search. The `DELETE` call takes no body and the same optional `Op-Id` header. One guard against sending it by mistake: a path that ends in `documents/`, as a client produces when it deletes a document with an empty Primary key, is not this call and is answered not found.

What to expect of the job:

- It is the same asynchronous job as any other, with the same status call and the same cut: documents put after it are kept.
- It maps to an empty `and`, which the engine's Delete job evaluation matches against every document (`put_matches` in `search/mod.rs`).
- It writes a Tombstone for every document, and the space comes back only as compaction runs. On a large Collection, dropping it and creating it again is much cheaper and frees the space at once; the price is a new Collection id, and the name is taken until the drop finishes.

The job id is 64 bits, derived from the Op id (`BLAKE3(op_id)`, first 8 bytes), so a retry with the same Op id names the same job on every Shard and the engine deduplicates it.

Two properties the API must respect:

- Jobs on a Shard run FIFO and each costs manifest publications. `VisibilityState.completed_jobs` keeps every job id that ever ran and is never pruned. That fits the decided use, occasional bulk deletes. It does not fit a per-request primitive such as "delete this document's chunks before re-ingesting it"; a client with that need deletes by Primary key. The Server caps the jobs pending per Collection, 8 by default, as a guard and not as a throughput feature.
- An unknown job id is not found; only a job in progress reads `pending`. The manifest alone cannot tell them apart: a job the visibility worker has not consumed yet is in none of its lists. So a Shard's job state is read in two places. The manifest first: `completed_jobs`, `aborted_jobs`, `pending_jobs`. If the job is in none, the Shard's Operation directory: the job's command was appended under an Op id the engine derives from the job id, and the directory remembers it for the dedupe retention window. Found there, the job is queued and reads `pending`. Found in neither, the Shard does not know it. This lookup is engine change 4.
- One edge remains: a job whose command is still unconsumed when its Op id passes the retention window would read not found until the worker reaches it. The window is 24 hours by default (`log.op_id_retention`), so this needs a visibility worker stalled for that long.

**The final count and the finish time** of a finished job are engine change 5. The manifest keeps a finished job's id and nothing else. With the change it keeps two more values beside the id: the count from the log's `DeleteJobDone` record, and the commit time of the Batch that holds that record. That time is the Shard writer's wall clock, in the log, so a recovery replays the same value; like every wall clock it can step. A finished job's filter is still not kept.

**The list** returns the pending jobs first, in full, with the filter decoded from the manifest's stored predicate. After them come the 100 most recently finished, from the most recent to the least recent by `finished_at`, each with id, state, finish time and count.

One limit follows from where the list reads. It reads the manifests only, so a job submitted a moment ago, whose command the visibility worker has not consumed, is missing from the list although its status call reads `pending`.

### 6.7 Search

```text
POST /v1/tenants/{tenant}/collections/{collection}/search
{
  "text":   { "query": "disk first search", "fields": [ {"field": "title", "boost": 2.0}, {"field": "body"} ] },
  "vector": { "field": "embedding", "values": [0.12, -0.03] },
  "filter": { "eq": {"field": "lang", "value": "en"} },
  "top_k": 1000,
  "page_size": 100,
  "pagination_token": "...",
  "return_fields": ["title", "year"],
  "return_vectors": ["embedding"]
}

200 {
  "hits": [ { "pk": "doc-1", "shard": 3, "seq": 1042, "score": 0.0325,
              "fields": {"title": "...", "year": 2024}, "vectors": {"embedding": [0.12, -0.03]} } ],
  "pagination_token": "...",
  "score_kind": "rrf",
  "incomplete": false,
  "freshness": [ { "shard": 1, "indexed_seq": 1200, "committed_seq": 1250, "visibility_seq": 1240 },
                 { "shard": 3, "indexed_seq": 990,  "committed_seq": 990,  "visibility_seq": 990 } ]
}
```

`text`, `vector` and `filter` are each optional. Text alone scores BM25 (`"bm25"`); a vector clause, alone or with text, scores by reciprocal rank fusion (`"rrf"`); a filter alone returns its matches unscored (`"unscored"`). `text.fields` defaults to every text-indexed field at boost 1. `top_k` is required and at most `text_index.max_top_k`.

`vector.values` takes either form of section 6.1.

Two members name fields, for two different purposes. `text.fields` is where the text query is searched: the text-indexed fields it is matched against, each with an optional boost. `return_fields` is what comes back: which payload fields each hit carries, all of them when omitted, none for `[]`, otherwise the names listed. `return_vectors` names the vector fields to return with each hit: none when omitted. A hit's vectors are read with its document, so they cost the Server little, but a 768-dimension vector per hit is large on the wire.

**An empty search**, with no `text`, no `vector` and no `filter`, returns a random set of up to `top_k` live documents, unscored and different on each call. It is the way to look at what a Collection holds. It needs engine change 6: without it the engine returns the oldest documents, the same ones every time. Across Shards the set is close to uniform, not exactly so: each Shard contributes an equal share, and hash routing keeps Shards alike in size. A filter alone is not random: it returns its first matches in write order.

**Pagination.** `page_size` is optional.

- Without it, the response holds all `top_k` hits and no token. That can be up to 10,000 full documents in one response.
- With it, the response holds the next `page_size` hits, and a `pagination_token` while hits remain before `top_k`. The client sends the same request again with that token to get the next page. The last page carries no token.

The token is opaque and holds the position reached, a fingerprint of the request and, for an empty search, the random seed. The Server keeps nothing between pages, so a token never expires, survives a restart and will work on any member of a cluster. What follows from that:

- Each page reruns the ranking for `top_k` on every Shard, and reads only that page's documents.
- Because `top_k` is the same on every page, a hybrid search fuses the same window each time: pages are slices of one ranking.
- Pages are not a frozen snapshot. A write, or newly indexed data, between two pages can move a document across a page boundary, so it is seen twice or missed. For an empty search, the same seed picks the same documents only while the Shard's Segments are unchanged.
- A token sent with parameters other than the ones it was issued for is refused.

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
POST /v1/tenants/{tenant}/collections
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

- Synchronous: the call returns once the catalog change is committed and the Collection's Shards are open and hosted. Creating a Shard measured 0.1 to 2 s on a loaded machine, because the Engine's fjall Database syncs three new keyspaces for it. A Collection of many Shards therefore takes several seconds to create.
- Creating, altering and dropping need a management key; get and list accept either key (section 14).
- A Collection name is lowercase letters, digits, `-` and `_`, at most 63 characters. A field name is at most 256 bytes (`MAX_FIELD_NAME_BYTES`) and does not start with `_`.
- `shards` defaults to 1 and is at most a configured ceiling. Each Shard runs its own log, seal, compaction, visibility and derived-worker threads, so the ceiling is a real resource limit. Its value comes from a benchmark of what a Shard costs, which is not run yet; until then the ceiling ships as 1 and tests raise it. The count is fixed for the Collection's life in v1.
- A Tenant may hold a configured number of Collections, 1 by default. Creating one more is refused with `collection_limit`. A Collection that is dropping does not count.
- A field may carry a text definition, a filter definition, both, a vector definition, or none (stored, not indexed). These are the engine's `IndexDefinition` kinds, without multi-vector, which the v1 API leaves out; a `text` object is the engine's `AnalyzerConfig`, and `{}` is its English default.
- Creating a name that exists with the same declaration returns the existing Collection; with another declaration it is refused as already existing.

**Get and list.** `GET /v1/tenants/{tenant}/collections/{name}` returns the shape above; `GET /v1/tenants/{tenant}/collections` returns all of the Tenant's. Each definition's `index_state` is the least advanced `IndexState` among the Shards: `registered`, `backfilling` or `active`.

**Alter.**

```text
PATCH /v1/tenants/{tenant}/collections/articles
{ "put_fields":  { "summary": { "text": {} }, "year": { "filter": true } },
  "drop_fields": ["author"] }

200 { ...the Collection... }
```

Setting a field registers the definitions it gains and drops the ones it loses. A new definition is built by Backfill while the Collection keeps serving, and one that replaces an Active definition of the same field and kind leaves the old one serving until the new one is Active (the engine's replacement rule). The call returns once the change is committed to the catalog; `index_state` reports the Backfill. Dropping a field orphans it: its definitions retire and its id is never reused. Documents already stored keep the dropped field's bytes until the client rewrites or deletes them: compaction moves Revisions and never rewrites a payload. Get and search stop returning the field at once.

Three rules on what an alter may do:

- **A dropped field's name cannot be declared again.** The field dictionary gives a name the same id every time, so declaring it again would bring the old documents' bytes back under the new declaration, whatever its type. The call is refused with `field_dropped`. The ideal is an engine change that gives the name a fresh id; it is noted in section 18.
- **A vector field's dimensions and metric cannot be changed.** A new embedding goes in a new field under a new name.
- **Existing documents are not checked.** Section 6.1's check applies to documents written after the alter. When a text definition is added to a field whose stored documents hold other values, Backfill skips those values (`search/build.rs`) and the alter succeeds. Checking first would mean reading the whole Collection before every alter.

Not alterable: the name, the id, the Shard count.

**Drop.**

```text
DELETE /v1/tenants/{tenant}/collections/articles

202 { "name": "articles", "id": "0192f0c1-...", "state": "dropping" }
```

Asynchronous. The call commits the Collection's state as `dropping` in the catalog and returns. From that commit every document, search and alter call on it is refused as not found. A background task then does the work, which is long on a large Collection: stop each Shard's host and close the Shard once requests in flight have finished, remove its keyspaces from the Engine's fjall Database (engine change 3), delete its files and the Collection's field dictionary, and finally commit a catalog version without the Collection.

- `GET /v1/tenants/{tenant}/collections/articles` returns `"state": "dropping"` until that last commit, then 404. That is how a client waits for a drop.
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
- Each member of `vectors` becomes an inline vector, which holds f16 values. The engine's only constructor for one is `InlineVector::f32`: the name says what it takes, 32-bit values, which it rounds to f16. There is no constructor that takes f16 values. A base64 vector is therefore widened from f16 to f32 for that call and rounded back, which loses nothing. A constructor that takes f16 directly would be a small addition to `thoth-format`; it is not planned unless ingest measurements show the conversion matters. The codec checks the dimensions against the field's declaration before anything is appended; the engine checks again (`AppendError::InvalidVector`, SC7), as it does the encoded payload (L9). The engine also refuses a value that is not finite, and a finite one past f16's range.
- Each value is checked against its field's declared index (the table in section 6.1).
- A name in `fields` that is declared as a vector, or the reverse, is refused.

A `Revision` back to a document is the inverse, through `FieldDictionaryStore::name`, leaving out fields that are no longer declared.

## 9. Routing and several Shards

### 9.1 Primary key to Shard

Each Shard owns a contiguous range of a 64-bit hash space, recorded in the catalog. A document belongs to the Shard whose range holds `BLAKE3(collection_id ‖ pk)`, first 8 bytes. A Collection created with `n` Shards gets `n` equal ranges.

Ranges, not `hash mod n`: a range can later be split in two without moving any other Shard's documents, which is how the storage design describes Shard splits (child Shards, Origin shard lineage). BLAKE3 because the function is permanent once data exists and must not change with a dependency or a platform; it is already in the workspace.

### 9.2 Writes

A single put or delete goes to one Shard and keeps the engine's guarantees unchanged.

A batch is split by Shard, keeping the request's order within each. Then:

- Everything that can be refused deterministically is checked for the whole request before any Shard is touched: undeclared fields, values that do not fit their field, a repeated Primary key, limits, vector shapes, the Op id. A request that fails these appends nothing anywhere.
- Each Shard's part is appended as its own Batch under the request's Op id. Each is atomic. The request as a whole is not: after an infrastructure failure (a Shard unavailable, a deadline) some Shards may hold their part and others not.
- The response is success only if every part committed. Otherwise it is an error that lists each Shard's outcome.
- A Shard under backpressure refuses its part and appends nothing. The response is then 429 and lists each Shard's outcome, so the client sees which parts committed.
- A retry with the same Op id converges: Shards that committed return their first acknowledgement, the others append. Routing is deterministic, so each Shard sees the same content again.

With one Shard this is exactly the engine's all-or-nothing Batch.

### 9.3 Search

The coordinator asks every Shard for the query's clauses, merges, fuses once, then fetches only the winners:

1. `search_clauses` on each Shard, through one `SearchView` per Shard: for each ranked clause, its best `top_k` as `(DocKey, native score)`, plus that Shard's `Freshness`. This is engine change 2.
2. Merge each clause across Shards by native score: BM25 descending, vector distance ascending. DocKeys of different Shards never collide, since a DocKey names its Origin shard.
3. One clause: its merged list is the result. Two: `hybrid::rrf` over the two merged lists, which is already a pure function of ranked lists.
4. `fetch` the hits to return from their Shards: Primary key, the requested fields and the requested vectors. That is the final `top_k`, or one page of it when the request sets `page_size` (section 6.7).

An empty search skips steps 2 and 3: each Shard returns a random set of its live Revisions for the request's seed (engine change 6), and the coordinator takes an equal share from each.

Why not let each Shard fuse and merge the fused scores: an RRF score is a function of rank alone, so every Shard's first hit ties with every other Shard's first hit. A vector search over three Shards would return roughly the best three or four of each Shard instead of the ten nearest overall.

What remains approximate: BM25's `N`, `df` and `avgdl` are per Shard (INVARIANTS B3). Hash routing makes Shards statistically alike, so the scores are close on large Shards and can visibly differ on small ones. Removing that needs a statistics round before the query; not in v1.

In v1 the coordinator holds each Shard's `SearchView` from step 1 to step 4, so the fetch reads through the same pin as the search. In a cluster the fetch is a second RPC on a newer view, and a winner that died in between is dropped from the result.

### 9.4 Delete jobs

One job per Shard, all with the same job id. The Collection-level state is not found if no Shard knows the job (section 6.6), `aborted` if any Shard aborted, `completed` when all completed, otherwise `pending`; `resolved` is the sum, and `finished_at` is the latest of the Shards' finish times. The list (section 6.6) is the union of what the Shards report, each job with that same Collection-level state. A job that only some Shards know, after a submit that failed part-way, is `pending`: the client's retry with the same Op id reaches the rest. Each Shard's cut is its own, and Shards complete at different times: a search between two completions sees the job applied on some Shards and not others. The storage design accepts this ("do not claim cluster-wide atomicity by default").

## 10. What clients may rely on

| Call | Guarantee |
|------|-----------|
| Put, delete | Acknowledged means in the Committed prefix: durable under the configured commit policy. |
| Batch | Each Shard's part is all-or-nothing. Success means every part committed. After an error, retry with the same Op id. |
| Get | Reflects every acknowledged write of that Primary key. |
| Search | Trails writes by each Shard's Indexing lag. The Ingest throttle holds that lag near `search.freshness_target` (30 s by default) by slowing appends (ADR-0007). `freshness` says exactly what a response covered. |
| Search after a delete or upsert | A Revision killed by a mutation the visibility worker has not consumed can still appear, with its old content. `visibility_seq` in `freshness` says how far that worker has got. |
| Paginated search | Pages are slices of one ranking of `top_k`, recomputed for each page. Not a snapshot: a change between pages can repeat or skip a document. |
| Empty search | A random set of live documents, close to uniform across the Collection. Not repeatable between calls. |
| Delete by filter | Asynchronous. Per Shard: exactly the matches live at its Snapshot cut, all-or-nothing visibility. Not atomic across Shards. |
| Create, alter | Committed when the call returns. A new definition serves once its `index_state` is `active`. |
| Drop | Asynchronous and irreversible. The Collection is unreachable when the call returns; its space is freed later. |
| A 429 on a write | The refused put, delete or Shard's part of a batch appended nothing. Retry after the `Retry-After` delay, with the same Op id. |
| Retry with the same Op id | Same outcome, nothing appended twice, inside the dedupe retention window. |

A request that times out while its Batch is queued may still commit. That is why a client that cares retries with the same Op id.

## 11. Errors

One body shape: `{ "error": { "code": "op_id_conflict", "message": "..." } }`. A failed batch adds the per-Shard outcomes.

| Outcome | Status | Code |
|---------|--------|------|
| Body is not valid JSON, undeclared field, a value that does not fit its field, a Primary key repeated in a batch, bad filter, a pagination token used with other parameters, a body sent with `Content-Encoding`, `SearchError::InvalidQuery` | 400 | `invalid_request` |
| `AppendError::Refused`, `InvalidVector`, `ReservedOpId` | 400 | `refused` |
| `SearchError::NotIndexed` | 400 | `not_indexed` |
| Missing or wrong key | 401 | `unauthenticated` |
| A document-and-search key on a call that needs a management key | 403 | `forbidden` |
| Unknown Tenant, or one the key may not act for; unknown or dropping Collection; missing document; unknown Delete job | 404 | `not_found` |
| `AppendError::OpIdConflict` | 409 | `op_id_conflict` |
| Collection name taken with another declaration; name still dropping; the Tenant's Collection limit reached | 409 | `collection_exists`, `collection_dropping`, `collection_limit` |
| An alter that declares a dropped field's name again, or changes a vector field's dimensions or metric | 409 | `field_dropped`, `vector_fixed` |
| `BatchBytesTooLarge`, body over the configured limit | 413 | `too_large` |
| A write held by the Ingest throttle or an ingest budget longer than the ingest wait | 429 + `Retry-After` | `backpressure` |
| Request memory budget, search cap or pending-job cap not obtained | 429 + `Retry-After` | `overloaded` |
| `SearchError::Unsupported` | 501 | `unsupported` |
| `SearchError::IndexNotReady` (a definition is backfilling) | 503 + `Retry-After` | `index_not_ready` |
| `AppendError::Failed`, `LogError::WriterStopped`, `SearchError::Closed` | 503 | `shard_unavailable` |
| Deadline passed: a Batch handed to the writer with no outcome yet, or a read or search still running | 504 | `deadline` |
| Corruption, filesystem errors | 500 | `internal` |

A `shard_unavailable` answer is the last thing a failing Server sends: section 4.1 says how it then exits and is restarted.

## 12. Backpressure, limits and concurrency

- **Runtime.** A tokio multi-thread runtime. `append_batch` and `submit_delete_job` are async and awaited directly. `get`, search and fetch do blocking file reads and run under `spawn_blocking`.
- **Ingest.** The engine already backpressures: a Batch waits on the Ingest throttle, then on the ingest bytes budget, then on the group-commit backlog (L10, L12). The Server turns a long wait into an explicit answer:
  - A write may wait on these for the ingest wait, 1 s by default, so a brief pause costs the client nothing.
  - A write still waiting after that is refused with 429 and a `Retry-After` header giving the delay in seconds: the throttle's own estimate when the throttle held it, otherwise 1. Nothing was appended.
  - Once a Batch is handed to the Shard's writer, the Server waits for its outcome up to the request deadline. Past the deadline the answer is 504 and the outcome is unknown (section 10).
  - The write is not refused the moment the throttle engages. The throttle is a rate limit and most Batches pass at once while it is on; refusing them all would turn a slowdown into a storm of retries. An ingest wait of 0 gives that behaviour to whoever wants it.
  - This needs engine change 7.
- **Search.** A search waits for one of the Engine's searching cores (`cpu.max_searching_cores`). Without a cap in front, a burst parks one blocking thread per waiting search per Shard. The Server holds a semaphore of in-flight searches, a small multiple of the searching cores.
- **Request memory.** No engine pool counts a request being read and encoded. The Server gets its own budget, `api.request_bytes`, taken for a body's size before it is read and released when its Batches are handed to the engine, where `memory.ingest_bytes` takes over. A batch is decoded one document at a time, so a request holds its body and its encoded Puts and no JSON tree. The budget sits beside `memory.engine_budget_bytes`, not inside it (INVARIANTS C2 is about the engine's pools).
- **Limits at the door.** Body size, Primary key and Op id length, document count, `top_k`, filter depth and leaves, Shards per Collection, Collections per Tenant, with the engine's own limits as the ceiling.
- **No compression.** The Server does not decompress request bodies or compress responses. Decompressing a body needs its own guard against a small request that expands into a huge one; ingest over the network is measured first.

Defaults, each a setting under `server:`:

| Limit | Default |
|-------|---------|
| Batch request | 16 MiB and 10,000 documents |
| Single document request | 16 MiB |
| Ingest wait before a 429 | 1 s |
| Request deadline | 30 s |
| Searches in flight | 4 times the Engine's searching cores |
| Delete jobs pending per Collection | 8 |
| `top_k` | 10,000 (`text_index.max_top_k`) |
| Collections per Tenant | 1 |
| Shards per Collection | 1, until slice 11 measures a ceiling |

## 13. Metrics

`GET /metrics`, on the admin port, renders `Telemetry::snapshot()` in the Prometheus text format. The Server installs the engine's `Telemetry` as the global recorder at start, as the bench does, so every existing `thoth_*` series is exported with no change at its call site.

The Server adds its own through the same `metrics` facade, so they land in the same registry: `thoth_api_requests_total{route,status}`, `thoth_api_request_seconds{route}`, `thoth_api_request_bytes` (the request budget in use), `thoth_api_searches_in_flight`, `thoth_catalog_version`, `thoth_collections_dropping`, and `thoth_api_shard_open{collection,shard}`, 1 for a Shard that is open and hosted and 0 for one that is not (section 4.1).

Rendering lives in `thoth-engine/src/telemetry.rs` because the bucket layout is private there:

- Counters and gauges render directly; the series key already holds sorted labels.
- A histogram has 1,024 log-linear buckets (64 powers of two, 16 steps each). Exported at one `le` per power of two, between its lowest and highest non-empty bucket, plus `+Inf`, `_count` and `_sum`: at most 66 series, usually under 20. Quantiles from `histogram_quantile` are then within a factor of two, coarser than the bench's 1/16.
- `_sum` does not exist today: `BoundedHistogram` keeps counts and a max. It gains a running sum, updated on each `record`. That adds one atomic update to every histogram sample in the engine, so the slice measures it on the hottest histogram before it merges.

## 14. Security

This is the first trust boundary the project has.

- Both listeners bind to loopback by default. Exposing either further is an explicit configuration change.
- A static key, sent as `Authorization: Bearer <key>` and compared in constant time, required on every route of the API port.
- Two classes of key. A **management key** is required to create, alter or drop a Collection and is accepted on every other call. A **document-and-search key** is accepted on every call except those three.
- Keys live in two files named in the configuration, one per class, one key per line. Several keys per file are accepted, so a key can be rotated: add the new one, move the clients, remove the old one. The files are read at start, so each step takes a restart.
- The admin port takes no key in v1 and serves only metrics and probes (section 4.1). Metrics name Tenants, Collections and Shards by id in their labels, so the port must not be reachable from outside the cluster's network.
- TLS is terminated by a reverse proxy; the Server speaks plain HTTP behind it. The key therefore travels in clear between the proxy and the Server, which must share a trusted network.
- **One Tenant in v1, but no code path knows that.** Every path names its Tenant (section 5), and a key resolves to the Tenants it may act for. In v1 every configured key may act for the one configured Tenant. The catalog is keyed by `(tenant, name)`, and Shard identities carry the Tenant id as they already do. Per-Tenant keys then narrow what each key may act for, and no path changes. A key that acts for several Tenants, such as an operator's or that of an application serving many Tenants, needs nothing new either.

Everything a client sends is validated before the engine sees it, and the engine validates again (L9).

## 15. Leaving room for the clustering layer

Clustering is not designed here. This section lists what v1 does, and avoids, so that it can be added without changing the client contract.

**What v1 does:**

- **Coordinator and shard ops are separate** (section 4). In a cluster any node can coordinate; a shard op becomes an RPC to the node holding the Shard.
- **The catalog is versioned and every change is one record** (section 7), including a Collection's `dropping` state. A cluster replicates that sequence by consensus instead of writing it to one disk. Shard placement and leadership become new fields of a Shard's catalog entry beside its hash range.
- **Long operations are catalog states finished by reconcile**, not work held in one process's memory: a drop, and a schema change's Backfill. Any node, or the same node after a restart, can see what remains.
- **There is an admin port** (section 4.1), apart from the client API, where cluster operations will live.
- **Paths name the Tenant** (section 5), so adding Tenants adds no path and changes none.
- **Routing is by hash range** (section 9.1), so Shards can split and move.
- **Search is query then fetch** (section 9.3), the shape a distributed search needs.
- **The client contract already describes a distributed system.** Acknowledgements name a Shard. Freshness is per Shard. A batch is atomic per Shard. A Delete job is not atomic across Shards. "Durable under the configured commit policy" covers a replica quorum as well as a local sync. None of these has to be weakened later.
- **Ids are derived, not counted.** Collection ids are UUIDv7. Job ids come from the Op id. A server-generated Op id is random. No request depends on a counter held by one process.
- **Field ids change only with the catalog** (section 7), so document writes never wait on cluster metadata.

**What v1 deliberately avoids:** `hash mod n` routing; assigning field ids while documents are written; any response that promises atomicity across Shards; sessions or other per-connection server state.

**What the engine already provides for it:** `ShardIdentity` and the Origin shard in every DocKey; per-Shard Op id deduplication; the Canonical log as the replication stream (storage design); Codebook versions agreed across a Collection's Shards, with a noted seam for the catalog.

**Known work for the clustering layer itself**, recorded so it is not mistaken for done: catalog consensus, placement and leader fencing, log replication, an internal shard service and its protocol, moving the field dictionary under the catalog, the activation epoch for schema changes, and cross-Shard BM25 statistics.

## 16. Testing

- **Codec:** property tests that a document round-trips through payload and back, the number rule at the 64-bit edges, that a vector sent as base64 and as an array store the same, one test per row of section 6.1's table, and that the filter grammar round-trips through `encode_filter`.
- **Catalog:** create, alter, drop, reopen; a crash at every write point through the crash-injection filesystem, each followed by a reconcile that reaches the committed state. A drop interrupted at each step leaves nothing behind once reconciled.
- **Calls:** each against a real Engine in a temp directory through the coordinator functions, on Collections of one and of several Shards: put then get, a batch across Shards, a retry after a partial batch, delete then get, a Delete job to completion on all Shards, search after the Derivers catch up.
- **Backpressure:** a write held by the throttle past the ingest wait gets 429 with `Retry-After` and appends nothing; one that clears within the wait succeeds.
- **Search merge:** over the same documents, a Collection of several Shards returns the same vector hits as a Collection of one.
- **Pagination:** on an unchanging Collection, the pages of a search joined together equal the same search without `page_size`, for text, vector, hybrid and empty searches; a token sent with other parameters is refused.
- **Empty search:** two calls return different sets, every returned document is live, and none is returned twice in one set.
- **Alter:** a text definition added over documents holding other values reaches `active`, and those documents are not matched by it.
- **HTTP:** one test per error row of section 11 through the router, without a socket, and the responses checked against the OpenAPI file.
- **Metrics:** the rendered text parses, and a known counter and histogram come out with the right values.

## 17. Implementation slices

Each is a child issue of the epic, filed on 2026-11-19: slice `n` is `thoth-ng-mzk2.n`. Slice 1 blocks slices 2, 7, 8 and 11; slice 2 blocks slices 3, 4, 5, 6 and 9; slice 4 blocks slice 10.

1. Crate skeleton, the YAML configuration, JSON logs, one Engine, both listeners. Catalog store. Create, get and list Collections; the host opens their Shards; reconcile at start. Liveness and readiness probes, with the readiness body and the per-Shard gauge for a Shard that cannot open.
2. Codec, with the value checks and both vector forms. Put, get, delete by Primary key, routed by hash range, with Op ids and the error mapping. The OpenAPI file starts here.
3. Engine: the append that gives up before the writer, and 429 on writes. Batch: split by Shard, up-front validation including repeated Primary keys, per-Shard outcomes, the request memory budget.
4. Engine: unfused clause lists. Search: fan-out, merge, fuse, fetch with fields and vectors, pagination, the in-flight cap.
5. Engine: the Operation directory lookup, and the final count and finish time of finished Delete jobs. Delete jobs: submit, state and list, with the delete-everything filter and `DELETE .../documents`.
6. Alter Collection, with definition states and the three rules of section 6.8.
7. Engine: remove a closed Shard's keyspaces. Drop Collection.
8. Engine: Prometheus rendering and the histogram sum. `/metrics` and request metrics.
9. The two classes of key and the Tenant resolver, deadlines, failed-Shard exit, graceful shutdown.
10. Engine: a random set of live Revisions. The empty search.
11. Benchmark what a Shard costs in threads and memory, and set the Shards-per-Collection ceiling from it.

Slices 3, 4, 5, 7, 8 and 10 touch `thoth-engine`. Each engine change is additive and is made on `feat/api-layer` as its own commit, with `feat/ds2-storage-engine` merged in regularly so the two branches do not drift.

## 18. Open points

The questions of earlier drafts are answered and recorded in section 2. What is left is to measure or to design inside a slice, and none of it blocks starting:

- **The Shards-per-Collection ceiling** has no value until slice 11 measures one; it ships as 1.
- **The cost of a page.** Each page reruns the ranking for `top_k`. What that costs at `top_k` 10,000 is not measured; slice 4 measures it.
- **The bounded append** (engine change 7) is not designed: in particular, what delay the throttle can estimate for `Retry-After`, and whether 1 s is the right ingest wait, which the ingest benchmark over the network should say.
- **The delete-everything filter.** The engine's evaluation matches an empty `and` against every document, but whether its filter encoding and its limits accept an empty `and` is not checked; slice 5 pins it with a test.
- **The random set** (engine change 6) is not designed: how rows are drawn across Segments of different sizes, and what it costs on a Shard with many Dead revisions.
- **A filter definition added over stored values that do not fit.** Backfill is known to skip them for a text definition; for a filter definition it is not checked, and slice 6 pins it with a test.

Ideal states that v1 does not reach, recorded so they are not lost:

- Declaring a dropped field's name again, through an engine change that gives the name a fresh field id.
- A finished Delete job's filter, kept the way its count and finish time will be.
- A true snapshot across the pages of a search.
- Vectors returned as base64, as a request option, for bulk export.
- An exactly uniform random set across Shards of unequal size.

## 19. Glossary additions

Added to `GLOSSARY.md` on 2026-11-19, under "Serving":

- **Server**: the process that hosts one Engine and listens for clients. The glossary reserves **Engine** for the in-process host and lists "server", "node" and "instance" as words to avoid for it; the Server is a different thing, the process around it. "Node" stays unused until the clustering layer, where it will name a member of a cluster.
- **Catalog**: the versioned record of which Collections exist, their ids, state, Shards and hash ranges, fields and Index definitions. Already referred to in code comments and the storage design.
- **Field** (declared): a named top-level member of a document that the Collection's declaration lists.
- **Coordinator**: the part of a request's handling that is not local to one Shard.

Decisions in section 2 that will deserve an ADR once this document settles: HTTP/JSON as the contract, hash-range routing, declared fields, the catalog as a sequence of versions.

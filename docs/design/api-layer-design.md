# Thoth API layer: design

Status: **draft 0.16**, 2026-11-23. Branch `feat/api-layer`, epic `thoth-ng-mzk2`.

The API layer is the Server: the process that hosts one Engine and exposes it to network clients. This document describes its surface and its implementation, crate `thoth-server`, as built by slices 1 to 11 of section 17. It uses the vocabulary of `GLOSSARY.md`; section 19 lists the terms it added.

## 1. Goal and scope

Seven calls on documents, and the Collection calls they depend on:

| # | Call | Engine primitive it lands on |
|---|------|------------------------------|
| 1 | Store a document | `Shard::append_batch` with one `Put` |
| 2 | Store a batch of documents | `Shard::append_batch`, one Batch per Shard touched |
| 3 | Get a document | `Shard::get(pk)` |
| 4 | Delete a document | `Shard::append_batch` with one `DeleteById` |
| 5 | Delete by filter | `visibility::submit_delete_job`, one Delete job per Shard |
| 6 | Search | `Searcher::search_clauses` over each Shard's `search_view()`, merged; `search_rescore` for a rescore; `search_random` for the empty search |
| 7 | Metrics for Prometheus | `Telemetry::snapshot()`, rendered by `MetricsSnapshot::prometheus()` |
| 8 | Create, get, list, alter and drop a Collection | none: the catalog is new (section 7) |

Not in v1, named so nobody assumes them:

- gRPC, and the clustering layer itself (section 15 is what v1 does so that it can be added).
- Changing a Collection's Shard count, and quotas.
- Listing every document of a Collection. An empty search returns a random set instead (section 6.7).
- Partial update of a document, conditional put, deletes inside a batch.
- Waiting for a write to be searchable, and per-request search tuning.
- A first-stage index on a multi-vector field: its rows are only rescored (section 6.7), and a rescore on the empty search.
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
| 2026-11-22 | Shards per Collection: at most 32 by default, the largest count the Shard benchmark ran (16 until `thoth-ng-ds2.74` was fixed). On one machine extra Shards add no throughput and divide search throughput by their number; the ceiling bounds the cost, not the benefit (section 12.1). |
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
| 2026-11-20 | Engine changes are made on `feat/ds2-storage-engine`, each as its own commit, and reach `feat/api-layer` by merging that branch. This replaces the decision of 2026-11-19 just above. |
| 2026-11-20 | A Delete job's `resolved` counts documents, not Revisions: each document whose Current revision at the job's cut matched and that no earlier job had deleted, counted once. The engine's count was changed to say so. |
| 2026-11-20 | A Shard whose keyspaces the Engine removed never opens again: the Engine keeps a durable mark and refuses the open (`LogError::Dropped`). Under a Collection the catalog says is active, such a Shard is not hosted and never retried, and readiness lists it. |
| 2026-11-20 | Dropping a Collection that is already dropping is not found. A drop left unfinished is finished at start, before the Server serves. A drop step that fails leaves the Collection `dropping` until the next start and does not fail readiness. |
| 2026-11-20 | The request memory budget is `server.request_bytes`, not `api.request_bytes`. A request holds its share until the call answers, not until its Batches reach the engine, and a request the budget cannot hold is refused at once with 429. |
| 2026-11-20 | A search past the cap of searches in flight is refused at once with 429. It does not wait for a turn. |
| 2026-11-20 | A filter-only search takes an equal share of its hits from each Shard, as the empty search does. In every search each Shard is asked for the full `top_k`. |
| 2026-11-20 | A pagination token is refused when any parameter differs from the request it was issued for, `page_size` included. |
| 2026-11-20 | A search filter may name only fields that carry a filter definition. A Delete job's filter may name any declared field. `{"all": true}` is accepted only as a Delete job's whole filter. |
| 2026-11-20 | A vector definition cannot be added to an existing field or removed from one, as well as not changed. A vector field is declared with its definition and keeps it. |
| 2026-11-20 | An alter returns once every Shard's Schema is changed, not only once the catalog is written. An alter that changes nothing writes no catalog version. |
| 2026-11-20 | The code `unsupported` (501) is not part of the contract. Only a rescore is unsupported in the engine, and a search sends none. |
| 2026-11-20 | The requests in flight at a stop get the request deadline to finish. There is no separate setting. |
| 2026-11-20 | The `route` label of the request metrics is the method and the route template, never the raw path. |
| 2026-11-20 | A document-and-search key is enough to delete every document, by `DELETE .../documents` and by a Delete job with `{"all": true}`. Requiring a management key would protect nothing: a document-and-search key can already match every document with an ordinary filter, such as `{"and": []}` or an `or` of an `eq` and its `not`, and can already destroy every document's content by overwriting it. The line between the keys is what they change: a document-and-search key changes and removes documents; a management key changes the Collection itself (create, alter, drop). Protecting against a leaked key is a job for scoped or read-only keys later, not for gating calls. |
| 2026-11-23 | Multi-vector fields and the MaxSim rescore are in the v1 API (thoth-ng-nre.13), now that the engine scores them (thoth-ng-nre.7). This replaces "Multi-vector fields are not in the v1 API" of 2026-11-19 and the reason given on 2026-11-20 for leaving out `unsupported`, which stays out: the Server sends nothing the engine reports `Unsupported`. A multi-vector definition is fixed as a vector one is. Rows travel in `vectors`, as an array of arrays or as base64 of the rows one after the other. |
| 2026-11-23 | Across Shards a rescore scores the fused window of the whole Collection, the candidates one Shard would rescore over the same documents: each Shard's clause lists are asked at the window's size, merged and fused once by the coordinator, then each Shard rescores its part of that window through the view that ranked it (engine entry point `Searcher::search_rescore`), and the coordinator merges the MaxSim scores, which are absolute. Rescoring inside each Shard's own search was the other way: it needs no engine change, but each Shard would fuse its own window by rank alone (section 9.3 says why that is wrong), so the candidates and the cost would grow with the Shard count and the answer would depend on it. |
| 2026-11-23 | The admin port serves `GET /stats` (thoth-ng-cn2x): the uptime, the documents ingested since the Server started and their rate over the last 10 s, 5 min and 15 min, as one JSON object (section 6.9). A document ingested is a Put acknowledged by `POST .../documents` or `PUT .../documents/{pk}`: an update counts again, a retry whose Op id appends nothing does not, and a retry that appends a Shard part that had not committed counts that part. A rate is the documents in its window over the window, or over the uptime while the Server has been up less than the window. Server-wide only; the count resets at a restart. |
| 2026-11-23 | A search's vector clause may set `nprobe`, the IVF lists each Shard probes, 1 to `vector.max_nprobe` (512 by default), used as given (thoth-ng-iji2). Without it the engine probes `vector.nprobe` (128) at `top_k` up to 10 and twice as many per decade of `top_k` above, so 256 at 100 and 512 at 1,000: at 10M documents nprobe 128 lost recall at large `top_k` (recall@1000 0.909 against 0.940 exact), and the wider probe costs least where `top_k` is large. Both are capped at `vector.max_nprobe` (512, the `top_k`-1,000 width, so no search probes every list: a top_k-10 search took 5 ms at 128 and 25 ms at 1,024 lists, 281 ms p99 under 12 at once) and at a Shard's list count. |
| 2026-11-25 | `GET /stats` also reports the searches answered since the Server started (`searches_served`) and their rates over the same three windows (`searches_per_second`). A search counts when the Coordinator returns its results: a refused (429, 400) or failed search does not, and each page of a paged search is one. |
| 2026-12-01 | In a cluster, each search round another Node sends takes a place in the receiving Node's search cap, refused at once with 429 when none is free, and the search is answered that 429 (thoth-ng-yyyx.53). |
| 2026-12-08 | A search is refused 429 only by the Node that takes it. A round another Node sends takes a place while the places held are under twice the cap, and otherwise waits for one, up to the request deadline, instead of being refused (thoth-ng-yyyx.136, `docs/design/clustering-design.md` section 6.2). It amends the decision of 2026-12-01. |

## 3. What sits between the calls and the engine

The engine's public surface is per Shard and speaks ids and bytes. The calls speak names and JSON. Six things were missing between them, and they are most of this layer's work:

1. **A catalog.** Nothing in the engine maps a Collection name to `(tenant_id, collection_id)`, its Shards, its fields or its Index definitions. `schema.rs` and `vector/trainer.rs` both carry a `shortcut:` waiting for one.
2. **A Shard host.** A serving Shard is a `Shard` plus a `Searcher` (text and filter definitions), one `VectorIndex` per vector field, and a `Deriver` on a `DerivedWorker` fed with all their builders. That wiring existed only in the bench (`ShardRig`, `thoth-bench/src/soak.rs`).
3. **A document codec.** A payload is one CBOR map keyed by `u16` field id (ADR-0002), and vectors travel beside it as inline vectors. Clients send JSON with field names. The Collection's field dictionary (`FieldDictionaryStore`) does the name-to-id part.
4. **Hit hydration.** `Results.hits` are `(DocKey, score)`. A client wants its Primary key and fields back. `SearchView::read_frames` reads the Puts through the same pin.
5. **Routing.** Primary key to Shard for calls 1 to 4, fan-out and merge for 5 and 6 (section 9).
6. **Prometheus rendering.** The registry and its log-linear histograms exist; `MetricsSnapshot`'s `Display` is a private line format, not the exposition format.

## 4. Shape of the layer

A workspace crate, `thoth-server`: a library and one binary, `thoth-server <config.yaml>`. `thoth-engine` stays a library with no network code.

```text
client ── HTTP/JSON ──▶ thoth-server
Prometheus, kubelet ──▶   admin        /metrics, /stats, liveness and readiness probes (its own port)
                          http         routes, JSON, keys, limits, deadline, error mapping
                          coordinator  look up the Collection, encode, route, fan out, merge
                          codec        a document on the wire <-> the engine's Put
                          filter       the filter grammar <-> the engine's Filter
                          shard ops    one function per Shard-local operation
                          host         per Shard: Shard + Searcher + VectorIndex(es) + DerivedWorker
                          catalog      Collections: name -> ids, Shards, fields, Index definitions
                        thoth-engine (one Engine per process)
```

Two seams matter, and neither is a trait:

- **HTTP handlers are thin.** Each call is a plain async function of the coordinator that takes and returns plain structs. The handler only parses, calls it and maps the result. A gRPC transport added later calls the same functions.
- **The coordinator never touches a `Shard`.** It calls shard ops: `append`, `get`, `submit_delete_job`, `delete_job_state`, `delete_jobs`, `search_clauses`, `search_random`, `fetch`. A shard op takes a Shard and plain data and returns plain data. In v1 a shard op is a function call; in a cluster it becomes an internal RPC to the node that holds the Shard, and the coordinator does not change (section 15).

The second seam was not clean in three places, each of which a cluster must close; all three are closed (clustering design section 6.3). `search_clauses` and `search_random` return the Shard's `SearchView`, an in-process handle, so that the rescore and the fetch read through the same pin (section 9.3); a Shard searched as one on another Node keeps no view, and its rerank, rescore and fetch name DocKeys, each on a new view (`rerank_by_key`, `rescore_by_key`, `fetch_by_key`, thoth-ng-yyyx.4). The pending-job cap of section 6.6 and a definition's `index_state` (section 6.8), once read from each Shard's manifest by the coordinator and the host, come from the shard ops `pending_delete_jobs` and `index_states` (thoth-ng-yyyx.5).

**Engine changes this needed.** Seven, all additive, and two follow-ups the slices found:

1. A Prometheus text rendering of `MetricsSnapshot`, `MetricsSnapshot::prometheus()` in `telemetry.rs`, because the histogram buckets are private there, and a running sum in `BoundedHistogram` for `_sum` (section 13).
2. `Searcher::search_clauses`: a search entry point that returns each ranked clause's list with its native score (BM25 score, vector distance) before fusion, as `ClauseLists`. `Searcher::search` fuses inside the Shard and a hit carries only its RRF score, which cannot be merged across Shards without losing results (section 9.3). `search` now runs the same clause stage and then fuses, so there is one code path. Without a ranked clause the lists hold the filter's first live matches in DocKey order, unscored.
3. `Engine::remove_shard_keyspaces`: removes a closed Shard's `ops`, `pk` and `vis` keyspaces from the Engine's fjall Database, for dropping a Collection (section 6.8). It refuses a Shard that is open, and calling it twice is fine.
4. `visibility::delete_job_submitted`: a read-only lookup of whether a Shard's Operation directory holds a Delete job's command, for telling a queued job from an unknown one (section 6.6). It honours `log.op_id_retention`.
5. The final count and the finish time of each finished Delete job, kept in the manifest as `VisibilityState.finished_jobs` (section 6.6). The count is the `DeleteJobDone` record's; the finish time is the `committed_at_ms` of the Batch that holds that record. The manifest is CBOR with defaulted fields, so the new field is additive: an older manifest reads as "no count, no time".
6. `Searcher::search_random`: a random set of a Shard's live Revisions from a seed the caller passes, for the empty search (section 6.7). `search` with no clause and no filter returns the oldest live Revisions, the same on every call. Section 9.3 says how the set is drawn.
7. `Shard::append_batch_within`: an append that gives up before the writer, for answering 429 under backpressure (section 12). `append_batch` waits without bound on the Ingest throttle, the ingest bytes budget and the group-commit backlog. The new entry point takes a bound on that wait, in all. When the bound passes it returns `AppendError::Backpressure` with nothing appended and the Op id not remembered, carrying the throttle's estimate of the delay when the throttle held the Batch. Once the Batch is handed to the writer it behaves as `append_batch`. Its companion `visibility::submit_delete_job_within` bounds a Delete job's command the same way on the two budgets (`thoth-ng-ds2.72`).

A later one, for the rescore (thoth-ng-nre.13): `Searcher::search_rescore`, the rescore stage of `search` alone, over the keys the coordinator passes, this Shard's part of the fused window, through the view `search_clauses` used. It checks the query as `search` does, and drops what `search` drops (section 9.3).

A later one, for `GET /stats` (thoth-ng-cn2x): `Shard::append_batch_within` returns `Appended`, the Batch's `Ack` and whether this call appended it (`deduped` when the Op id's Batch was committed before or another call with it was in flight). The Ack alone cannot say: a retry gets the first attempt's.

The two follow-ups:

- **The count of a Delete job counts documents.** `DeleteJobDone`'s count was every matching Put at or below the cut, superseded ones included. It is now the documents the job deletes (section 6.6). A chunk of deleted DocKeys gains an optional count of the live ones; an older chunk reads as before.
- **A dropped Shard never opens again.** `remove_shard_keyspaces` first writes the Shard's identity to a durable `dropped` keyspace of the Engine, and opening a marked identity is refused with `LogError::Dropped`. The mark is permanent. Opening and removing take the same lock, so an open racing a removal either holds its keyspaces, and the removal is refused, or is refused itself.

Everything else was already public: `append_batch`, `get`, `submit_delete_job`, `search_view`, `read_frames`, the pinned manifest's `visibility` and `schema`, `Shard::change_schema`, `FieldDictionaryStore`, `hybrid::rrf`.

The host is written in `thoth-server` from the bench's `ShardRig`; the bench keeps its copy, so this work does not touch code the benchmarking uses.

**New dependencies.** `axum` as the HTTP server, on the tokio the engine already uses, with tokio's `rt-multi-thread`, `net`, `signal` and `time` features. `serde_json` with `float_roundtrip`, so a float a client sends is stored as the nearest 64-bit float. `serde_yaml_ng` and `humantime-serde` for the configuration, `tracing-subscriber` for the JSON logs, `uuid`, `blake3`, `crc32c`, `ciborium` and `half`. All pinned exactly, as the workspace does. The cluster port (section 4.1) adds axum's `http2` feature and the HTTP/2 client of `hyper`, `hyper-util` and `http-body-util`, the versions axum already locks, which bring in `h2`.

### 4.1 Listeners and lifecycle

Two listeners, each with its own bind address, and since clustering stage 1a a third:

- **The API port** serves every call of section 6 except metrics. It requires a key (section 14) and sits behind the reverse proxy that terminates TLS.
- **The admin port** serves `GET /metrics`, `GET /stats`, a liveness probe and a readiness probe. It is for the cluster's own network: Prometheus and the kubelet reach it, clients do not. In v1 everything on it is read-only and it takes no key. Since clustering stage 1a it also lists the cluster's Nodes, without a key, and serves the cluster operations, which need a management key: the join, taking a vote away, marking a Node draining, removing a Node, the recovery, and setting the voter count (section 6.10).
- **The cluster port** carries what Nodes say to each other (`docs/design/clustering-design.md` section 4): HTTP/2 without TLS, CBOR bodies, every call sending the cluster key as `Authorization: Bearer <key>`, and answered 401 without it or with another. It is bound only when `cluster_key_file` is set: a Node without a cluster key is a cluster of one that nobody reaches. Neither clients nor operators call it. The three listeners also accept HTTP/2 without TLS (prior knowledge), the same server serving all three.

Lifecycle, written for Kubernetes but not dependent on it:

- **Start.** Bind the listeners, so a bad address fails before anything is opened, log the addresses bound (`the Server listens`, with `api`, `admin` and `cluster`), and serve the probes at once, and the cluster port once its key file is read: a Node restarted in a cluster takes what it missed through it before its start is done. Then read the key files, open the Engine, load the catalog and reconcile every Collection the catalog places on this Node (section 7), which also finishes any drop left unfinished (section 6.8). Only then does the API port serve. The readiness probe (`GET /readyz`) fails until that is done; the liveness probe (`GET /livez`) passes as soon as the process is up, so a long recovery is not killed. If the configuration is invalid, the process says why on stderr and exits with status 2. If a key file cannot be read, or the Engine or the catalog itself cannot be opened, the process exits non-zero: there is nothing to report on.
- **The readiness answer.** `GET /readyz` answers 200 or 503 with the same body: `{ "ready": false, "starting": false, "not_open": [ { "collection": "articles", "collection_id": "0192f0c1-...", "shard": 2, "cause": "..." } ], "waiting": [], "rebuilding": [] }`. `starting` is true until start is done. `not_open` names each Shard that is not open, and why. `waiting` names what the Node waits for before it serves all it holds: the Replication groups' timing its first Replica's open decides, its Replicas that still read back their Replication WALs, by how many and the first (they acknowledge nothing and do not vote until then, so a rolling restart that went on would leave their Shards without a majority; about 1 s a GB from a fast disk: `thoth-ng-5eyq.130`), its Data Replicas that run but have yet to catch up with their groups, by how many and the first (a majority that needs one of them acknowledges nothing until it has what was written while its Node was away, so the next Node stopped would hold those writes up; caught up is having applied what its Primary Replica had committed 2 s before, or two Replication heartbeats where longer; waited for 5 minutes at most once the last has read back its log, then the Node is ready and logs one warning naming their Shards, as where a Shard's majority is lost: `thoth-ng-5eyq.134`; not waited for are a Replica new to the Node, one reopened after it ran, a Search-only Replica, one that is sent a whole Shard snapshot, and one that halted), the field dictionary of each Collection of before the Catalog has yet to record (`thoth-ng-5eyq.79`), and, on a Node that started with no Leader reached, each Shard its Catalog places on it that it gave up before, whose calls answer 503 there until it has caught up with the Catalog (`thoth-ng-5eyq.104`): the other Shards are served meanwhile. `rebuilding` names, as `not_open` does, each Shard whose Replica on the Node lost its state and is rebuilt from its Replication group, and why; it does not make the Node unready, and each entry goes once its rebuild is done (`thoth-ng-5eyq.26.8`).
- **A Shard that cannot open at start.** The Server stays alive and never becomes ready: exiting would only make the supervisor restart it into the same failure. The readiness probe answers 503 and names the Shard, and a gauge per Shard says the same (section 13). No Collection is served, including the healthy ones: every API call answers 503 `shard_unavailable`. The same holds when a Shard fails to open during a create, and when an alter cannot bring a Shard's Schema into line with the catalog (section 6.8): the Shard is listed as not open until the next start.
- **A Shard the Engine dropped.** A Shard whose keyspaces were removed is marked dropped in the Engine for good (section 4, the second follow-up). Only the Shards of an active Collection are opened, so meeting the mark means the catalog and the Engine disagree. The Shard is not hosted, not created again and never retried, and the readiness probe lists it with that cause. It needs an operator.
- **A failed Shard.** `AppendError::Failed` or a stopped writer means the Shard must be reopened. The Server does not reopen in place. The call that met the failure answers 503 `shard_unavailable`. The Server then logs the cause, lists the Shard in the readiness answer, stops as on SIGTERM and exits non-zero. The supervisor restarts it and the engine's open path does the recovery it is tested for. One failed Shard therefore restarts every Collection in the process.
- **Stop.** On SIGTERM: fail readiness, stop accepting requests, let requests in flight finish for up to the request deadline (section 12), drop the ones still running then, and drop the hosts so each Shard's writer drains its queue. The replicated Shards' hand-overs, Replica stops and closes are cut at 20 s from the close's start (`coordinator::CLOSE_WITHIN`, replication design section 9); a Shard of one copy drains whole and a Move's pin publish under way ends, with no bound, as before. The process exits 0 once its runtimes end, which wait for any task held on its disk.
- **Data.** One process owns one data directory, on a persistent volume. A second process on the same directory is refused when it opens the Engine: fjall takes a lock file in `directories/` and a second open fails (`Locked`), before the catalog or any Shard is read. thoth takes no lock of its own. Section 7 says what the directory holds.

### 4.2 Configuration and logs

One YAML file, named on the command line, with two sections: `engine:` is the engine's `EngineConfig`, and `server:` holds this layer's settings. No environment variable overrides a value. A missing setting takes its default; an unknown one is an error.

Settings under `server:`:

| Setting | Default | Meaning |
|---------|---------|---------|
| `data_dir` | required | The one data directory the process owns. The engine's configuration has no data directory of its own. |
| `api_bind` | `127.0.0.1:8080` | The API port's address. |
| `api_address` | the address `api_bind` binds | The address clients reach this Node's API at, `host:port`, as the Catalog records it and the Node listing gives it (section 6.10). Recorded as `cluster_address` is, below (`thoth-ng-yyyx.83`). |
| `admin_bind` | `127.0.0.1:8081` | The admin port's address. |
| `tenant: {name, id}` | `default`, 1 | The one Tenant v1 serves. The name follows the rule of a Collection name. |
| `management_key_file` | required | The management keys, one per line (section 14). |
| `document_key_file` | required | The document-and-search keys, one per line. The file may be empty. |
| `cluster_key_file` | none | The cluster key, the same file on every Node of a cluster. Without it the Node neither joins a cluster nor lets another join its own (section 6.10), and binds no cluster port. A file set and unreadable, holding no key, or a key a header cannot carry stops the start. |
| `cluster_bind` | `127.0.0.1:8082` | The cluster port's address (section 4.1), bound only with a cluster key. |
| `cluster_address` | the address `cluster_bind` binds | The address the other Nodes reach this one at, `host:port`, as the Catalog records it (section 6.10). Required when `cluster_bind` binds every interface (`0.0.0.0`, `::`). Recorded when the Node starts its cluster or joins one, and again at a start that finds it changed: the Node asks the Leader, through any Node it knows, to record it (one Catalog change, refused for an address another Node holds), before it waits for what it missed. If no Leader records it during the start, the Node starts on the Catalog it applied and goes on asking until one answers. |
| `raise_cluster_level` | `auto` | `auto` or `manual`: whether the Leader raises the cluster level by itself, or only `POST /cluster/level` does (section 6.10; `docs/design/clustering-design.md` section 13.5). The same on every Node. |
| `max_collections_per_tenant` | 1 | Section 6.8. |
| `max_shards_per_collection` | 32 | At least 1. Sections 6.8 and 12.1. |
| `max_document_bytes` | 16 MiB | The largest body of a single-document request. |
| `max_batch_bytes` | 16 MiB | The largest body of a batch request. |
| `max_batch_documents` | 10,000 | The most documents in a batch request. At most 10,000, the engine's limit of a Batch. |
| `request_bytes` | 256 MiB | The request memory budget (section 12). At least the larger of `max_document_bytes` and `max_batch_bytes`. |
| `ingest_wait` | `1s` | How long a write may wait on the engine's backpressure before a 429. `0s` refuses it the moment it is held. |
| `request_deadline` | `30s` | A call still running past it is answered 504. Greater than zero, and greater than `ingest_wait`. |
| `max_pending_delete_jobs` | 8 | Delete jobs pending per Collection (section 6.6). |
| `max_searches_in_flight` | 0 | Searches in flight: those the Server coordinates and, in a cluster, the search rounds other Nodes send it (`docs/design/clustering-design.md` section 6.2). 0 means `searches_per_search_turn` times the Engine's searching cores times the Nodes in the cluster (1 on a single Server). |
| `searches_per_search_turn` | 4 | The places in the default search cap per Engine searching core and per Node. At least 1. |

A duration is written with its unit, as `30s` or `1m 30s`. Sizes are in bytes.

Logs are structured JSON lines on stdout. The Server gives each request an id, a UUIDv7, and every line logged while the request is served carries it as `span.request_id`. Each request logs one line when it is served, with its method, path and status. The Server logs at INFO and above unless the environment variable `THOTH_LOG` names other levels (`docs/operations/configuration.md`, "The log level"). No distributed tracing in v1.

## 5. The contract

HTTP/1.1, JSON request and response bodies, paths versioned under `/v1`. The contract is `thoth-server/openapi.yaml`, an OpenAPI file written by hand. The HTTP tests check every response against it: the operation and the status must be declared there, and the body must fit the declared schema. Section 6 describes the same calls in prose.

Conventions that hold for every call:

- **Op id.** Every mutating call takes an optional `Op-Id` header (1 to 128 bytes, `MAX_OP_ID_BYTES`): the Op id. A retry with the same Op id and the same content returns the first outcome without appending; the same Op id with other content is a conflict. Without the header the Server generates one, a UUIDv7, and a retry is then a new Batch. An Op id that is empty, too long or starts with the engine's reserved prefix is refused before any Shard is touched.
- **Tenant.** Every path starts with the Tenant: `/v1/tenants/{tenant}/...`. `{tenant}` is the Tenant's name, under the same rules as a Collection name (section 6.8). v1 serves one Tenant, whose name and id are set in the configuration. When the configuration names no Tenant, the Tenant is `default`, with id 1. A Tenant that does not exist and a Tenant the key may not act for get the same answer, not found, so a key cannot be used to probe for Tenants. The name is compared with the path segment as sent, so a percent-encoded Tenant name is not found. A Tenant name never needs encoding.
- **Primary key.** A UTF-8 string of at most 512 bytes (`MAX_PK_BYTES`), percent-encoded in paths.
- **Numbers.** JSON integers within the signed 64-bit range are stored and returned as integers, exactly. Other numbers are 64-bit floats.
- **Unknown members.** A request body member the call does not know is refused, not ignored. The one call that reads a query string, the get of a document, refuses a parameter it does not know; the other calls do not read theirs.
- **Keys.** Every call needs a key, sent as `Authorization: Bearer <key>` (section 14).
- **Deadline.** A call still running at the request deadline is answered 504 (section 12).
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
| a multi-vector definition | 1 to `max_vectors` rows of the declared dimensions, in `vectors` |

`null` is accepted for any field, and a `null` vector is no vector. Both members are optional. A document holds at most 16 vectors (`MAX_VECTOR_FIELDS_PER_RECORD`), a multi-vector field's rows counting as one.

A vector is written in one of two forms:

- a JSON array of numbers;
- a base64 string of little-endian 16-bit floats, the precision the engine stores, in the standard alphabet with or without padding. It is several times smaller than the array and needs no number parsing, which matters for bulk loads.

A multi-vector field's rows (token vectors, ADR-0013) are written as a JSON array of such arrays, one per row, even for one row, or as one base64 string of the rows one after the other, whose length gives the row count. No rows, a row of other dimensions and more rows than `max_vectors` are refused.

Responses always return vectors as JSON arrays, a multi-vector field's as an array of rows. A 16-bit value written as a JSON number reads back exactly.

### 6.2 Store a document

```text
PUT /v1/tenants/{tenant}/collections/{collection}/documents/{pk}
{ "fields": {...}, "vectors": {...} }

200 { "shard": 3, "seq": 1042 }
```

`PUT`, not `POST`. The call creates the document or replaces it, at a key the client chose, and repeating it gives the same result. That is HTTP's definition of `PUT`, and it lets clients and proxies retry the call on their own. `POST` is kept for calls with no single resource to replace: a batch, a search, a Delete job. `PATCH` stays free for a partial update later. Vespa's document API assigns the verbs the other way, `POST` to store and `PUT` to update in part; this API follows HTTP's definitions.

An upsert: it creates a new Revision and supersedes the Current revision. `(shard, seq)` is the new Revision's DocKey. The response is sent once the Batch is in the Committed prefix. Shards are numbered from 1.

### 6.3 Store a batch of documents

```text
POST /v1/tenants/{tenant}/collections/{collection}/documents
{ "documents": [ {"pk": "doc-1", "fields": {...}}, {"pk": "doc-2", "fields": {...}} ] }

200 { "shards": [ { "shard": 1, "first_seq": 2000, "last_seq": 2003, "documents": 2 },
                  { "shard": 3, "first_seq": 880,  "last_seq": 882,  "documents": 1 } ] }
```

At most 10,000 documents and 16 MiB per request by default (section 12); the engine's own ceilings are 10,000 and 64 MiB encoded (`MAX_BATCH_RECORDS`, `MAX_BATCH_BYTES`). The request becomes one engine Batch per Shard it touches, each atomic. Section 9.2 says what that means for the request as a whole, and what the answer is when a part fails.

Each entry of `shards` is one Shard's Batch. `first_seq` and `last_seq` are the Seqs of the Batch's start and commit records; its documents have the Seqs between, in the request's order. In the example, Shard 1's two documents are at Seqs 2001 and 2002.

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

The Current revision, or not found if the key was never written or is deleted. Reads its own writes: the PK directory applies a Batch before it is acknowledged. Vectors are left out unless asked for with `vectors=true`, and come back as JSON arrays of the stored 16-bit values: not bit-identical to an array that was sent in higher precision. A field the Collection no longer declares is left out.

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

`resolved` is the number of documents the job has deleted: each document whose Current revision at the job's cut matched and that no earlier job had deleted, counted once. A document deleted at or before the cut is not counted, nor is one whose matching Revision was superseded by then by a Revision that does not match. One deleted or superseded after the cut is counted. It is so far while `pending`, final once `completed`. It is absent from the answer to the submit. An aborted job reports none: a Shard that aborted it deleted nothing, the others ran it or run it still. A job is `aborted` too where a Shard was reset, then recovered from one Replica (section 6.10), and does not know it, as it may have been lost there with documents still to delete (section 9.4). So a job that every Shard had finished before that reset, and that read `completed` until then, reads `aborted` after the recovery too. Submit a new job, under another Op id, as the same one sent again does not run there. `finished_at` is present once a job is `completed`, or `aborted` once a Shard ended it, in UTC, to the second.

Asynchronous by the engine's design (ADR-0006, INVARIANTS VG5): the call appends a `DeleteByFilter` command to every Shard of the Collection, and returns once each Shard's command is in its Committed prefix; each Shard's visibility worker resolves it. On each Shard it deletes the Revisions that match and were live at that Shard's Snapshot cut, the Seq just before the command. A document put after the cut is never touched. Within a Shard no partial job is ever visible; across Shards the job completes Shard by Shard (section 9.4).

The command is appended to one Shard after the other, each waiting for its commit, so a submit takes one commit wait per Shard; in a cluster a Shard reset (section 6.10) comes first, the most recently reset first (section 9.4). That is a known shortcut while Collections have few Shards. In a cluster each Shard's command goes to its Primary Replica on whichever Node holds it, under the Primary term the Catalog gives, as a write does (`docs/design/clustering-design.md` section 6.4), and a submit through any Node is the same job. The command is the engine's own Batch, appended through `visibility::submit_delete_job_within`. It waits on the ingest bytes budget and the group-commit backlog as a write does, for the ingest wait in all across the Shards, and is then answered 429 `backpressure` with `Retry-After: 1`. It does not wait on the Ingest throttle: the lag waits on the visibility worker, which must not wait on the lag. A Shard that refuses leaves the command on the Shards before it. The job id comes from the Op id, so a retry with the same Op id names the same job, finds it on those Shards and submits it to the rest, but for a Shard reset since that lost it (section 9.4). A client that sent no Op id gets a new job on retry, and the first one still runs on the Shards that hold it.

On a replicated Collection (section 6.7) each Shard's command goes to its Replication group's Primary Replica as a write does, and becomes an entry of the group's history; the job's chunks and its completion are entries too, so every Replica deletes the same documents and a change of Primary Replica in the middle of a job resumes it (`docs/design/replication-wal-design.md` section 9, "Background mutations"). A submit past the group's write budget is answered 429 `backpressure` at once, as a write is, without the ingest wait. The state and the list are read from each Shard's Primary Replica, after a Read barrier and once its Visibility generation consumed the job records it applied, so a state never reads lower than an earlier read; a Primary Replica whose Visibility worker stays behind is asked again, and answers 503 at the request's bound.

A **filter** only, never a ranked query: a text or vector clause has no "all matches" to delete. The filter grammar is the search filter's (section 6.7), with one difference in what it may name. A Delete job's filter may name any declared field, indexed or not: the engine evaluates it on a field without a filter definition from the stored payloads. A search filter may name only fields with a filter definition.

**Deleting every document** of a Collection, keeping the Collection, is a Delete job that matches everything. It can be started in two ways, which do the same thing and answer the same way, 202 with a job id:

```text
POST   /v1/tenants/{tenant}/collections/{collection}/delete-jobs     { "filter": { "all": true } }
DELETE /v1/tenants/{tenant}/collections/{collection}/documents

202 { "job_id": "9f3c2a1e5b7d4c80", "state": "pending" }
```

The `all` filter is accepted only as the whole filter of a Delete job. It is refused in a search, and inside an `and`, an `or` or a `not`. Only `true` is accepted: `{"all": false}` is refused. The `DELETE` call takes no body and the same optional `Op-Id` header. One guard against sending it by mistake: a path that ends in `documents/`, as a client produces when it deletes a document with an empty Primary key, is not this call and is answered not found.

Both ways accept a document-and-search key, as every Delete job does. A management key is not required: it would protect nothing, since an ordinary filter such as `{"and": []}` already matches every document (section 14).

What to expect of the job:

- It is the same asynchronous job as any other, with the same status call and the same cut: documents put after it are kept.
- It maps to an empty `and`, which the engine's Delete job evaluation matches against every document (`put_matches` in `search/mod.rs`). The engine's filter encoding and its limits accept an empty `and`: a test pins it. The list shows such a job's filter as `{"and": []}`, not as `{"all": true}`.
- It writes a Tombstone for every document, and the space comes back only as compaction runs. On a large Collection, dropping it and creating it again is much cheaper and frees the space at once; the price is a new Collection id, and the name is taken until the drop finishes.

The job id is 64 bits, derived from the Op id (`BLAKE3(op_id)`, first 8 bytes), so a retry with the same Op id names the same job on every Shard and the engine deduplicates it. On the wire it is those 8 bytes as 16 hex digits. A `job_id` that is not 16 hex digits names no job and is answered not found. The same Op id with another filter is an Op id conflict. Without an `Op-Id` header the Server generates one, so each such submit is a new job.

Two properties the API must respect:

- Jobs on a Shard run FIFO and each costs manifest publications. `VisibilityState.completed_jobs` keeps every job id that ever ran and is never pruned. That fits the decided use, occasional bulk deletes. It does not fit a per-request primitive such as "delete this document's chunks before re-ingesting it"; a client with that need deletes by Primary key. The Server caps the jobs pending per Collection, `server.max_pending_delete_jobs`, 8 by default, as a guard and not as a throughput feature. A submit past the cap is refused with 429 `overloaded` and `Retry-After: 1`; a retry of a job that is already pending is not. The cap counts the distinct jobs the Shards' manifests hold as pending; in a cluster, the Shards on every Node, each asked by the Node that takes the submit, so the cap is the Collection's whichever Node takes it. A job whose command no visibility worker has consumed is not counted yet, so a burst of submits faster than the workers can pass the cap.
- An unknown job id is not found; only a job in progress reads `pending`. The manifest alone cannot tell them apart: a job the visibility worker has not consumed yet is in none of its lists. So a Shard's job state is read in two places. The manifest first: `completed_jobs`, `aborted_jobs`, `pending_jobs`. If the job is in none, the Shard's Operation directory: the job's command was appended under an Op id the engine derives from the job id, and the directory remembers it for the dedupe retention window. Found there, the job is queued and reads `pending`, with `resolved` 0. Found in neither, the Shard does not know it. This lookup is engine change 4.
- One edge remains: a job whose command is still unconsumed when its Op id passes the retention window would read not found until the worker reaches it. The window is 24 hours by default (`log.op_id_retention`), so this needs a visibility worker stalled for that long.

**The final count and the finish time** of a finished job are engine change 5. Beside a finished job's id the manifest keeps two more values: the count from the log's `DeleteJobDone` record, and the commit time of the Batch that holds that record. That time is the Shard writer's wall clock, in the log, so a recovery replays the same value; like every wall clock it can step. A finished job's filter is still not kept.

**The list** returns the pending jobs first, in full, with the filter decoded from the manifest's stored predicate. After them come the 100 most recently finished, from the most recent to the least recent by `finished_at`, each with id, state, finish time and count. A pending filter that names a field dropped since shows the field's name, read from the field dictionary.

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

`text`, `vector` and `filter` are each optional. Text alone scores BM25 (`"bm25"`); a vector clause, alone or with text, scores by reciprocal rank fusion (`"rrf"`); a filter alone returns its matches unscored (`"unscored"`), each with score 0. `text.fields` defaults to every text-indexed field at boost 1. `top_k` is required and at most `text_index.max_top_k`; 0 is accepted and returns no hits.

`vector.values` takes either form of section 6.1.

`vector.nprobe`, optional, is how many IVF lists each Shard probes for the vector clause, 1 to `vector.max_nprobe` (512 by default), refused with `invalid_request` otherwise. A Shard with fewer lists probes them all. It is used as given, whatever `top_k`. Without it the engine probes `vector.nprobe` lists (128 by default) at `top_k` up to 10, and twice as many per decade of `top_k` above: 256 at 100, 512 at 1,000, never more than `vector.max_nprobe` (with a rescore, the `window` counts, as it is what the clause ranks). A wider probe misses fewer neighbours and costs more, roughly in proportion at small `top_k`, less at large `top_k` where the rerank dominates. Under a filter the engine widens the probe further, from either width, as it needs to.

**A rescore**, optional, scores the clauses' candidates again by late interaction (ColBERT's MaxSim, ADR-0013) against a multi-vector field:

```text
"rescore": { "field": "tokens", "query_vectors": [[0.1, 0.4, ...], [0.3, -0.2, ...]], "window": 200 }
```

- The clauses rank and fuse as without it, but to `window` candidates instead of `top_k`: the fused window. Each candidate scores the sum over the query rows of each one's best similarity among its own rows, by the field's metric (inner product; cosine; minus the squared distance for `l2`). The best `top_k` return, best first, ties by Shard and Seq, and `score_kind` is `"maxsim"`.
- A candidate without the field's rows is dropped, as it has no such score: fewer than `top_k` hits may return, and fewer than `window` are rescored. So are rows the declaration would refuse now, and a document whose rows are all zero under `cosine`.
- `query_vectors` is 1 to 512 rows (`MAX_VECTOR_ROWS`) of the field's dimensions, in either form of a multi-vector field's rows (section 6.1), finite. Under `cosine` a zero row has no direction and is refused. `window` is at least `top_k` and at most `text_index.max_top_k`. Each is refused with `invalid_request` otherwise. A `field` that is declared but not multi-vector is refused with `not_indexed`.
- It needs a `text`, `vector` or `filter` clause: the empty search's random set is not rescored.
- Across Shards it scores the window of the whole Collection, as one Shard would (section 9.3). Its cost is the window's rows read from the Puts, at most `window` documents whatever the Shard count, and pages rerun it like the rest of the ranking.

Two members name fields, for two different purposes. `text.fields` is where the text query is searched: the text-indexed fields it is matched against, each with an optional boost. `return_fields` is what comes back: which payload fields each hit carries, all of them when omitted, none for `[]`, otherwise the names listed. `return_vectors` names the vector and multi-vector fields to return with each hit: none when omitted. A hit's vectors are read with its document, so they cost the Server little, but a 768-dimension vector per hit is large on the wire. A name in `return_fields` must be a declared field that is not a vector, and a name in `return_vectors` a declared vector field; anything else is refused.

A clause may read only a field that carries the definition it needs: a text definition for `text.fields`, a vector definition for `vector.field`, a filter definition for every field the filter names. A declared field without it is refused with `not_indexed`; a field that is not declared is refused with `invalid_request`. A definition not yet active for the Collection is refused with 503 `index_not_ready` and `Retry-After: 1`: the search is not answered from part of the Collection (section 7). The Catalog decides it, not the Shards: a definition is active from the Catalog change that activates it, once every Node holding a Replica has reported it `Active` on each (clustering design section 7.2), so every Node refuses alike, and a definition that replaces another of its field and kind takes over from it at that change on every Shard.

**A filter alone** is not ranked. Each Shard returns its first `top_k` live matches in write order, and the coordinator takes an equal share from each Shard: the first match of each, then the second of each, and so on up to `top_k`. A Shard with fewer matches leaves its share to the others.

**An empty search**, with no `text`, no `vector` and no `filter`, returns a random set of up to `top_k` live documents, unscored and different on each call. It is the way to look at what a Collection holds. It is engine change 6: the engine's own search without a clause returns the oldest documents, the same ones every time. Across Shards the set is close to uniform, not exactly so: each Shard contributes an equal share, taken as for a filter alone, and hash routing keeps Shards alike in size. Like every search it reads what the Segments index, so a document just written is not in the set yet. On a Shard that is mostly Dead revisions the set is still filled with live documents, but its tail is no longer uniform (section 9.3).

**Pagination.** `page_size` is optional, and at least 1.

- Without it, the response holds all `top_k` hits and no token. That can be up to 10,000 full documents in one response.
- With it, the response holds the next `page_size` hits, and a `pagination_token` while hits remain before `top_k`. The client sends the same request again with that token to get the next page. The last page carries no token.

The token is opaque. It is 40 hex digits: a fingerprint of the request (8 bytes), the position reached (4 bytes) and the random seed (8 bytes), which only an empty search reads; 56 for a page of a partial result, a hash of the Shards its ranking left out (8 bytes) following; and on a Collection of several Data Replicas, after that hash (0 when none was left out), the Replica that answered each Shard (8 bytes each, the low 64 bits of its Node's id, 0 for a Shard without a Replication group or left out). The fingerprint is the first 8 bytes of BLAKE3 over the Collection's name and the request as the Server parsed it, without its token. The Server keeps nothing between pages, so a token never expires, survives a restart and will work on any member of a cluster. What follows from that:

- Each page reruns the ranking for `top_k` on every Shard, and reads only that page's documents.
- Because `top_k` is the same on every page, a hybrid search fuses the same window each time: pages are slices of one ranking.
- Pages are not a frozen snapshot. A write, or newly indexed data, between two pages can move a document across a page boundary, so it is seen twice or missed. For an empty search, the same seed picks the same documents, in the same order, while what is live is unchanged, whatever seals, merges of Segments or compactions happen between pages.
- A token sent with parameters other than the ones it was issued for is refused. `page_size` is one of them: it cannot change between pages. A vector written in the other form of section 6.1 is another parameter too.

**What a page costs.** Each page is a full search for `top_k`, whatever `page_size` is. At `top_k` 10,000 that is, on every Shard, a vector clause that reranks up to 32 times `top_k` candidates against the stored vectors (`vector.rerank_factor`), 320,000 of them, whose frames it reads without caching since they take more than `vector.rerank_cache_fraction` of the block cache (thoth-ng-8x1c), and a text clause whose heap of 10,000 keeps its pruning threshold low, so its scoring is close to exhaustive. The merge and the fusion in the coordinator are small beside that. Walking 10,000 hits by pages of 100 therefore costs 100 such searches. Pagination is for walking a small `top_k`; a client that wants all of a large `top_k` sends no `page_size`. The Server sets no cap on this. These figures are read from the code, not measured.

`incomplete` is true if any Shard's result was (`Results.incomplete`): a Shard's vector clause may have missed hits. `freshness` is each Shard's `Freshness`. A client whose write was acknowledged as `(shard, seq)` knows it is searchable when that Shard's `indexed_seq` has reached `seq`. A Shard of several Data Replicas adds the Replica that answered it, `replica` (its Node's id), and `confirmation_age_ms` (below); its `committed_seq` is the Seq that Replica applied.

**Partial results** are opt-in. In a cluster, a search one of whose Shards cannot be read (its Node down, lost or not reached, or late) fails with 503 `shard_unavailable`. With `"allow_partial": true` in the request it answers 200 from the Shards that answered instead, and says so:

```text
200 { "hits": [ ... ], "score_kind": "bm25", "incomplete": false, "freshness": [ ... ],
      "partial": true, "coverage": { "shards_answered": 3, "shards_total": 4 } }
```

- A Shard is left out when its clauses round cannot be served: no Node the Catalog lists serves it, its Node is not reached or answers it unavailable, or its Node has not answered by half the request deadline (not the nine tenths of a search without the flag, so that the rounds after it have time).
- The rerank, the fusion, the rescore and the fetch run over the Shards that answered. Each Shard scores with its own statistics (BM25's `N`, `df` and `avgdl` are its own; distances and MaxSim are absolute), so the hits are those a single Server holding only those Shards returns. A reciprocal rank fusion scores by rank, so an `rrf` score moves when another Shard's hits leave.
- `coverage` counts Shards, not documents: no Node knows how many documents a Shard that did not answer holds, and the Catalog keeps no count per Shard. Hash routing keeps Shards alike in size. `freshness` lists the Shards that answered.
- At full coverage the answer is the one without the flag, with `"partial": false` and every Shard counted. Without the flag neither member is present.
- A Shard lost later, its Node not reached or refusing it at the rerank, the rescore or the fetch, is left out too. Its candidates were ranked with the others', so the search runs again without it, from the clauses round, and answers as if it had left it out from the start, counted out of `coverage`. A Node that takes such a call and does not answer it by nine tenths of the request deadline leaves no time to run again: 503. With no Shard answering, the search answers 503.
- A page's token records the Shards its ranking left out. A next page ranked without other Shards, fewer or more, is refused with 409 `coverage_changed` rather than slicing another ranking: search again from the first page. That happens once a Node returns, and when a Shard lost at the fetch of one page holds none of the next page's hits, so the next page reads it.
- The flag is the request's: a Collection sets no default for it (`docs/design/clustering-design.md` section 6.2).
- Writes, gets and Delete jobs are unchanged: a Shard that cannot be reached answers 503.

**A Shard of several Data Replicas** (a Collection created with `data_replicas` above 1, section 6.8) is searched on any one of its Replicas, Data or Search-only: the one the page's token names, else the Node's own, else the one the request's seed falls on, so that searches spread over them. A Replica answers only under a Confirmation it asked its Primary Replica for within `server.search_freshness_bound` (30 s by default) less `server.search_clock_margin` (100 ms), on its own clock, whose position it has applied and whose Seq its Segments and Visibility generation both cover; it asks for one every `server.search_probe_interval` (1 s). One that holds none within the bound refuses before its round, and one whose view falls short of its Confirmations after it. One not eligible for the search (a Codebook or a Schema not installed yet, a Shard snapshot being installed), not reached, or failing its round on an error of its own refuses too. The Node's next searches then pass that Replica over for another for a probe interval: every search, or, after a refusal as not eligible of a vector search, those reading its vector field. `confirmation_age_ms` in `freshness` is the age of the Confirmation the Replica answered under, so the Shard's part holds every write acknowledged more than the Freshness bound before its view was taken:

```text
"freshness": [ { "shard": 1, "indexed_seq": 1200, "committed_seq": 1250, "visibility_seq": 1240,
                 "replica": "0192f0c1-...", "confirmation_age_ms": 840 } ]
```

- Once every Replica of a Shard refused, the search waits for one to answer, about as long as replacing a lost Primary Replica takes: twice the longest election timeout, heartbeat and probe interval of the timings the Nodes' Replication groups run (12 s at the defaults), at most nine tenths of the request deadline, counted from the search's start. Asleep between its rounds it gives its place under `max_searches_in_flight` back, and takes one again to ask again, refused 429 `overloaded` if none is free. Apart from that cap, it holds one of `server.max_searches_waiting`'s places (1024 by default) from its first pause until it is answered, and a search that would pause while every one is held is refused at once, 429 `overloaded` with `Retry-After`. Past the wait it answers 503 `shard_unavailable`, with `Retry-After` only when a Replica of that Shard last refused it as not eligible, as one not fresh does.
- Waiting mends nothing when every Replica's last refusal was an error of its own or its Node shedding load: the search answers at once, 429 `overloaded` with `Retry-After` if one shed load, else 500 `internal`, `allow_partial` and `allow_stale` set or not. An error of the request (a field not indexed, a definition not ready, a pagination token) answers at once, as on a Shard without a Replication group.
- With `allow_partial` the Shard is left out as soon as every Replica refused, unless every other Shard is left out already: that last one waits as without the flag.
- A get is never answered by this rule, nor stale: its Shard's Primary Replica answers it under a Read barrier of its own, after the get arrived (section 6.4).

**Stale results** are opt-in too. With `"allow_stale": true`, a Shard of several Data Replicas none of whose Replicas answered fresh is asked again at once, each Replica reached a moment ago once, a Stale answer allowed. A Replica on a Node powered off takes 2 s to be found so, up to 7 s on a connection already made, once a search, or again where another Node failed the same round, so such an answer takes that long for each. One on a Node that takes the call and never answers it, though its connection's pings are answered, may use the whole time up: 503. With `allow_partial` too it does not, another Replica being asked at half the request deadline. Such a round makes every check but the Confirmation: the Shard, its Replication group running, the Replica generation its host serves, the active Schema and Codebooks. A Replica whose view a Confirmation within the bound still qualifies answers fresh, unflagged; else one that has applied an entry answers stale from its own published view, its committed writes only; one that has applied none, as one awaiting its Shard snapshot, refuses. The first Replica to answer stale is taken, however far behind another. Only once every Replica asked so refused does the Shard fall to the default policy (the wait, then 503) or to `allow_partial`'s (left out), and after each pause of the wait each is asked stale again. A Shard none of whose Replicas is reached adds nothing, stale or not. The answer lists each Shard answered stale in `failover`:

```text
200 { "hits": [ ... ], "score_kind": "bm25", "incomplete": false,
      "freshness": [ { "shard": 1, "indexed_seq": 1180, "committed_seq": 1250, "visibility_seq": 1240,
                       "replica": "0192f0c1-..." }, ... ],
      "failover": [ { "shard": 1, "replica": "0192f0c1-...", "confirmation_age_ms": 95210,
                      "applied_seq": 1250, "indexed_seq": 1180, "visibility_seq": 1240 } ] }
```

- `failover` is present whenever the request asks `allow_stale`, `[]` when every Shard answered fresh, and absent without it. A Shard listed has no `confirmation_age_ms` in `freshness`.
- Its `confirmation_age_ms` is the age of the youngest Confirmation the Replica's view covers, however old: the Shard's part holds every write its Primary Replica had committed when the Replica asked for it. `null` when the view covers none the Replica holds (up to 64, spaced by age): none since its start or since its Replica generation was installed, or a view behind all of them. `applied_seq`, `indexed_seq` and `visibility_seq` are the Seqs the Replica applied, its Segments index and its Visibility generation excludes the kills through: the writes through the lower of the last two are searched.
- `allow_partial` alone never lets a Shard answer stale. With both, a Shard is asked stale first, and left out only once every Replica refused even that.
- A page's token names the Replica that answered each Shard, stale or not, and the next page goes back to it while it answers, unflagged if it may answer fresh by then. Once true the flag is in the request's fingerprint, so it is sent again with the token; a request without it fingerprints as before the flag existed.
- No effect on a Shard without a Replication group, nor on gets, writes and Delete jobs. The flag is the request's: a Collection sets no default.

A search past the cap of searches in flight is refused at once with 429 `overloaded` (section 12). In a cluster only the Node the search is sent to refuses it: a Node holding its Shards that is at its own cap makes the search's round wait for a place, up to the request deadline.

Filter grammar, one JSON object per node of the `Filter` AST:

```text
{"and": [f, ...]}   {"or": [f, ...]}   {"not": f}
{"eq":    {"field": name, "value": bool | number | string}}
{"in":    {"field": name, "values": [...]}}
{"range": {"field": name, "gt" | "gte": number, "lt" | "lte": number}}
```

Bounded by `text_index.max_filter_depth` and `max_filter_leaves`, 64 and 1,024 by default, checked before the query runs. Numbers follow the rule of section 5. A `range` takes at most one lower and one upper bound; with none it is accepted. A Delete job also takes `{"all": true}` as its whole filter (section 6.6).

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
- `shards` defaults to 1 and is at most a configured ceiling, 32 by default. Each Shard runs its own log, seal, compaction, visibility and derived-worker threads, and every search goes to every Shard. Section 12.1 gives what a Shard costs, measured; on one machine, 1 Shard serves search best. The count is fixed for the Collection's life in v1.
- A Tenant may hold a configured number of Collections, 1 by default. Creating one more is refused with `collection_limit`. A Collection that is dropping does not count.
- A field may carry a text definition, a filter definition, both, a vector definition, a multi-vector definition, or none (stored, not indexed). These are the engine's `IndexDefinition` kinds; a `text` object is the engine's `AnalyzerConfig`, and `{}` is its English default. A vector or multi-vector field carries no other definition. Its `dims` is 1 to 16,384 (`MAX_VECTOR_DIMS`) and its `metric` is `l2`, `inner_product` or `cosine`. A multi-vector field, `{ "multi_vector": { "dims": 128, "metric": "cosine", "max_vectors": 32 } }`, also declares `max_vectors`, the rows a document may hold, 1 to 512 (`MAX_VECTOR_ROWS`); its rows are stored as 16-bit floats and have no first-stage index: only a search's rescore reads them, and its `index_state` is `active` once declared. A Collection declares at most 4,096 fields (`MAX_ACTIVE_FIELDS`).
- Creating a name that exists with the same declaration, the same Shard count and the same fields, returns the existing Collection; with another declaration it is refused as already existing. Made on any Node, it is answered from a Catalog that holds every change committed before the call, so never with a Collection dropped since; so it needs a Leader, as a create that makes one does (`docs/design/clustering-design.md` section 6.1).
- `data_replicas` above 1, or `search_replicas` above it, make a replicated Collection (section 6.7), which every Node of the cluster must run release 0.0.4 or a later one to read: while the cluster level is below 0.0.4, its create is refused, 409 `level_refused`, the message naming the Node of an earlier release to upgrade, or, every Node upgraded, saying that `POST /cluster/level` raises it (section 6.10). The level is checked again when the create is applied.
- A replicated Collection's `activation_replicas` is how many of each Shard's Replicas, its Primary Replica among them, hold a new index definition built before searches read it (`docs/design/replication-wal-design.md` section 9, "Schema activation"): 1, the Primary Replica alone, to its Replicas per Shard (`search_replicas`, else `data_replicas`), at most the Replicas a Shard holds when a drained Node's Search-only Replica was removed. Not given, it is a majority of its `data_replicas`, the same failure budget as its writes, and at least two Replicas serving a definition once it activates; the Collection returns it either way, and a create of the same name compares it. Above its Replicas per Shard, 0, or given for a `data_replicas` of 1, which activates a definition once every Node holding a Replica reports it, the create is refused, 400 `invalid_request`. It is fixed at the create: no alter changes it yet (thoth-ng-5eyq.26).
- In a cluster any Node takes a create, and the Leader decides it (`docs/design/clustering-design.md` section 6.4): one catalog change, checked again when applied for the name and the Tenant's limit, so two creates on two Nodes at once are answered as if one came after the other, `collection_exists` or `collection_limit` alike on every Node. Applying it places each Shard (section 6.10). With no Leader known or reached, or none that commits it within 30 seconds, the answer is 503 `cluster_unavailable`; the create may still have been committed, and its retry returns the Collection.

**Get and list.** `GET /v1/tenants/{tenant}/collections/{name}` returns the shape above; `GET /v1/tenants/{tenant}/collections` returns all of the Tenant's as `{ "collections": [...] }`, the dropping ones included. In a cluster the list is what this Node's Catalog holds: a Node that has yet to catch up since its start, or hears no Leader, lists neither a Collection created since nor a drop, where a get of one Collection asks the other Nodes for one it does not list (`docs/design/clustering-design.md` section 6.1). `version` is the catalog version that last changed the Collection. A field's `index_state` is the least advanced `IndexState` of its definitions among the Shards this Node holds: `registered`, `backfilling` or `active`, and `backfilling` at most until the Catalog has activated them all. A field that is stored and not indexed has none, nor a field on a Node that holds no Replica of the Collection.

**Alter.**

```text
PATCH /v1/tenants/{tenant}/collections/articles
{ "put_fields":  { "summary": { "text": {} }, "year": { "filter": true } },
  "drop_fields": ["author"] }

200 { ...the Collection... }
```

`put_fields` declares a field, or declares it anew: the new declaration replaces the old one whole. Setting a field registers the definitions it gains and drops the ones it loses. A new definition is built by Backfill while the Collection keeps serving, and one that replaces an active definition of the same field and kind leaves the old one serving until the Catalog activates the new one, which happens once every Replica has it `Active`; the old one then leaves every Shard. The call returns once the change is committed to the catalog and every Replica's Schema is changed, on each Node holding one; a Node that has not changed its Replicas by nine tenths of the request deadline makes it answer 503 `cluster_unavailable`, the change committed, and the same alter sent again returns once it has. `index_state` reports the Backfill. On Shards without Segments a definition is `Active` at once, and the alter returns with it activated already, at the Catalog version after the alter's. Dropping a field orphans it: its definitions retire and its id is never reused. Documents already stored keep the dropped field's bytes until the client rewrites or deletes them: compaction moves Revisions and never rewrites a payload. Get and search stop returning the field at once.

Three rules on what an alter may do:

- **A dropped field's name cannot be declared again.** The field dictionary gives a name the same id every time, so declaring it again would bring the old documents' bytes back under the new declaration, whatever its type. The catalog remembers the names dropped from each Collection, and the call is refused with `field_dropped`. The ideal is an engine change that gives the name a fresh id; it is noted in section 18.
- **A vector definition is fixed**, and so is a multi-vector one. It cannot be changed, added to a field that exists or removed from one: the call is refused with `vector_fixed`. A stored document holds a vector beside its payload and any other value inside it, so a field cannot move between the two. A new embedding goes in a new field under a new name.
- **Existing documents are not checked.** Section 6.1's check applies to documents written after the alter. When a text or a filter definition is added to a field whose stored documents hold values that do not fit it, Backfill skips those values (`search/build.rs`) and the alter succeeds. A test pins both. Checking first would mean reading the whole Collection before every alter.

What else an alter answers:

- An alter that changes nothing returns the Collection as it is and writes no catalog version, so the same alter sent twice is safe. Whether it changes anything is told from every change committed before the call, made through any Node, so it needs a Leader too (`docs/design/clustering-design.md` section 6.1).
- Of two alters of a Collection made at once through two Nodes, neither undoes the other: the later is made anew on the Collection the first left, and answered as if sent after it, so 409 `field_dropped` for a field the first dropped (INVARIANTS.md RG8, `thoth-ng-5eyq.105`). The same field put by both is as the later put it. While the cluster level is below 0.0.4 it is not so, as in the releases before: the later replaces every field, and may undo the first, both answered 200.
- Dropping a field that was dropped already changes nothing. Dropping a name that was never declared is refused, as is a name both put and dropped in one request.
- Every name ever declared holds a field id for good. A Collection may use 65,536 names in its life (`MAX_FIELD_IDS`), the dropped ones included; an alter past that is refused.
- If a Shard's Schema cannot be brought into line with the committed change, the Shard is reported as not open and the Server stops serving until it is restarted (section 4.1). The reconcile at the next start finishes the change.

Not alterable: the name, the id, the Shard count.

**Drop.**

```text
DELETE /v1/tenants/{tenant}/collections/articles

202 { "name": "articles", "id": "0192f0c1-...", "state": "dropping", ...the rest of the Collection... }
```

Asynchronous. The call commits the Collection's state as `dropping` in the catalog and returns. From that commit every document, search, Delete job and alter call on it is refused as not found, and so is a second drop. Only get and list still return it. A background task then does the work on each Node a Shard of the Collection is placed on (on the one Server, there), which is long on a large Collection:

1. Take the Collection's host away, and close each of its Shards there once no request in flight holds it.
2. Remove those Shards' keyspaces from the Engine's fjall Database (engine change 3). The Engine first marks each Shard dropped, for good.
3. Delete the Collection's directory there: its Shards' files and its field dictionary.
4. Report it in a catalog change, which takes the Node out of the Placement of each of the Collection's Shards (`docs/design/clustering-design.md` section 6.4). The last Node's report takes the Collection out of the catalog.

What a client and an operator can rely on:

- `GET /v1/tenants/{tenant}/collections/articles` returns `"state": "dropping"` until the last report, then 404. That is how a client waits for a drop. `thoth_collections_dropping` counts the Collections in that state.
- The name stays taken while dropping; creating it is refused with `collection_dropping`. Any other name can be created at once: a dropping Collection does not count against the Tenant's limit. So a Tenant can briefly hold more data than its limit suggests, the old Collection's not yet freed and the new one's. A Collection created later under the same name has a new id and shares nothing with the old one.
- The task is idempotent and driven by the catalog state, so a crash or a restart at any step is finished by the reconcile at the Node's next start (section 7). A `dropping` Collection's Shards are never opened again. A Node that is down during the drop does its part when it returns, and the Collection stays `dropping`, its name taken, until it has; but for a Node the Leader takes as lost, counted down and reached by no connection, or another Node answering at its address, whose part the Leader reports for it: that Node, should it return, removes what it holds of the Collection then (clustering design section 6.4).
- A step that fails is logged and leaves the Collection `dropping`, and the Node in its Placement. The Node runs it again at its next start, and a Node with a cluster listener also after the next catalog change it applies. A report that finds no Leader is the exception: it is sent again, after 100 ms and twice as long each time up to 5 s, until one commits it. It is not reported as a Shard that is not open, so readiness does not fail and the other Collections keep serving. The same holds for a drop still waiting for a request in flight when the Server stops.
- At start, a drop left unfinished runs to its end before the Server serves. A large one therefore delays the start: liveness passes and readiness fails meanwhile. Moving it to a background task is a known shortcut to lift if that delay matters.
- A drop cannot be cancelled. Once `dropping` is committed the data is unreachable, and the first deleted file makes it unrecoverable.

### 6.9 Metrics and stats

```text
GET /metrics          (admin port)
200 text/plain; version=0.0.4
```

Section 13.

```text
GET /stats            (admin port)
200 { "uptime_seconds": 2, "documents_ingested": 11,
      "ingest_docs_per_second": { "current": 7, "avg_5m": 7, "avg_15m": 7 },
      "searches_served": 3,
      "searches_per_second": { "current": 2, "avg_5m": 2, "avg_15m": 2 } }
503 { "starting": true }
```

For a person or a script with `jq`, read-only and without a key like the rest of the port (`curl -s 127.0.0.1:8081/stats | jq .ingest_docs_per_second.current`). It answers 503 until the Coordinator is open.

- Every field is a whole number: the uptime and the rates are rounded to the nearest second, document a second and search a second.
- `uptime_seconds` counts from the moment start opens the Coordinator (`Coordinator::open`), which `Server::serve` does right after the admin port starts serving, so it includes the recovery.
- `documents_ingested` counts the Puts acknowledged by `POST .../documents` and `PUT .../documents/{pk}` since then, also exported as `thoth_api_documents_ingested_total` (section 13). A Put that updates a key counts again. A deleted document does not count. The count is taken where the coordinator gets each Batch's outcome from the engine, and only for a Batch this call appended (`Appended::deduped` false, section 4): a retry whose Op id is already committed, or that waited for the attempt in flight with the same Op id, counts nothing, and a retry that appends a Shard part that had not committed counts that part. A batch part is counted in its own task, so it counts even if the client has gone; a single put is counted in the request, so one whose client goes while it commits is not counted, and neither is its retry. Resets at a restart.
- `ingest_docs_per_second`: `current` over the last 10 s, `avg_5m` and `avg_15m` over the last 300 s and 900 s. Each is the documents in its window over the window's length, or over the uptime while the Server has been up less than the window, so a fresh Server does not report a falsely low rate. The documents are kept per second since start in a ring of 901 buckets, one per second of the longest window and one more, updated on each count and summed on each read; the second the window starts in counts for the share of it inside the window. No background task.
- `searches_served` counts the searches answered 200 since start (each page of a paged search is one), counted as the Coordinator returns the results. A search refused (429 at `max_searches_in_flight`, 400) or failed is not counted. `searches_per_second` has the same three windows, kept in a ring of its own. Resets at a restart.

### 6.10 The cluster's Nodes, its Placement, joining a cluster, taking a vote away, draining and removing a Node, recovering one, the voter count, the cluster level, the Replication groups' heartbeat, starting, cancelling and promoting a Move, and resetting a Shard

Clustering stage 1a (`docs/design/clustering-design.md` section 13, `thoth-ng-yyyx.9`, `thoth-ng-yyyx.11`, `thoth-ng-yyyx.15`, `thoth-ng-yyyx.13`, `thoth-ng-yyyx.12`, `thoth-ng-yyyx.23`), and the start, the cancel and the promotion of a Move of stage 1b (`thoth-ng-yyyx.40`, `thoth-ng-yyyx.31`, `thoth-ng-yyyx.70`), the reset of a Shard lost with its Nodes (`thoth-ng-yyyx.79`), and the operator's raise of the cluster level (`thoth-ng-6xc9.25`). All on the admin port; all answer 503 `{ "starting": true }` until the Coordinator is open.

```text
GET /cluster/nodes       (admin port, no key)
200 { "version": 4, "voter_count": 3, "level": "0.0.4", "level_due": null,
      "replication_heartbeat_ms": 1000,
      "nodes": [ { "id": "0192f0c1-...", "api": "10.0.0.1:8080", "cluster": "10.0.0.1:8082",
                   "state": "active", "voter": true, "down": false, "release": "0.0.4",
                   "heartbeat_in_use": { "heartbeat_ms": 1000, "election_ms": 1000 } }, ... ] }
```

The Nodes as this Node's Catalog records them, by id, with the Catalog version that holds them. `api` is where clients reach the Node's API (its `api_address`, or its `api_bind` when it sets none, which may be `0.0.0.0:8080`), `cluster` the address the other Nodes reach it at (`cluster_address`, section 4.2; for a Node without a cluster key, which no Node reaches, its id). `state` is `active`, or `draining` once an operator marked it (below). `voter` tells whether its agreement counts when the Catalog changes. `voter_count` is the cluster's voter count, 3 until the last call below sets it: Nodes become voters in the order they join, as many as the largest odd number the count and the Nodes allow (1 voter for 1 or 2 Nodes, 3 for 3 or more), so the Nodes past the count hold the same Catalog without a vote (`docs/design/clustering-design.md` section 13). `down` is true for a Node the Leader has had no answer from for 3 seconds, or none since it was elected; liveness is not in the Catalog, so the Node that answers asks the Leader, and `down` is `null` when no Leader answers. A voter that is down keeps its seat until the call below. Read on any Node, the answer is the same once that Node holds the Catalog's latest version. A Node restarted on other addresses is listed at them once its start has had the Leader record them, one Catalog version, none on a new Server at version 0 (`cluster_address`, section 4.2). `release` is the release the Node was recorded running, `thoth-server`'s version, recorded the same way when it starts on another, as on an upgrade; `null` for a Node recorded before releases were (`docs/design/clustering-design.md` section 13.5). `level` is the cluster level: the earliest release every Node runs, as `major.minor.patch`, so `"0.0.3"` for Nodes of `0.0.3` as for a build that says `0.0.3-dev`. The Leader raises it by itself, one Catalog version, once every Node is recorded at that release or a later one, and it never goes down; a new Server has its own from its start, at version 0. It is `null` while a Node of the cluster is recorded at v0.0.2 or with no release, as during a rolling upgrade from v0.0.2. Once it is set, a Node of an earlier release neither joins nor is recorded at its start (below, and `docs/design/clustering-design.md` section 13.5). With `server.raise_cluster_level: manual` no Leader raises it by itself, a new Server included, which starts with none: `POST /cluster/level` does (below). `level_due` is the level that call would raise it to, made on the Node that answers: the earliest release the Nodes are recorded at, or this Node's own if earlier, when it is 0.0.3 or later and above `level`; `null` when there is none, as while a Node is recorded at an earlier release or with none, or once the level is raised. A `level_due` that stays set shows every Node upgraded and the level held. `replication_heartbeat_ms` is the heartbeat of every Shard's Replication group as the Catalog records it (`PUT /cluster/replication-heartbeat`, below), `null` when it records none, as in a cluster started before 0.0.4; a Node's `heartbeat_in_use` is the timing its Replication groups run with, as it committed it before the first started, the Catalog checking it safe with every other Node's (`docs/design/replication-wal-design.md` section 11): their `heartbeat_ms`, and the `election_ms` their election timeouts are three to four times, the two apart while a change of the heartbeat rolls out; `null` until it committed one; a Node that leaves the cluster takes it out.

```text
GET /cluster/placement   (admin port, no key)
200 { "version": 4,
      "collections": [ { "id": "0192f0c1-...", "name": "articles", "state": "active",
                         "shards": [ { "shard_id": 1, "hash_start": 0, "hash_end": 4611686018427387903,
                                       "placement": ["0192f0c2-..."], "primary_replica": "0192f0c2-...",
                                       "primary_term": 0, "in_sync": ["0192f0c2-..."], "moving": null }, ... ] }, ... ] }
```

Every Collection's Shards as this Node's Catalog records them, with the Catalog version: each Shard's hash range, its Placement (the Nodes holding its Replicas, by id), its Primary Replica, its Primary term, its In-sync set, and its Move under way, `null` when there is none (`POST /cluster/moves`, below), with `waiting` when it waits, saying why: at its step `catch_up`, its destination's Replica cannot lead yet, as a definition not yet `Active` on it or a Codebook version not installed there (`thoth-ng-yyyx.108`); at its step `bootstrap` or `catch_up`, its source and destination record different releases the Catalog does not allow a Move between, or the Catalog records one of them at another release than the one it runs, as after a restart until the Leader records it, naming the releases, the Move waiting where it is until they match or the pair is allowed (`thoth-ng-yyyx.131`, `thoth-ng-yyyx.137`): the Node answering asks the destination, waiting a second at most, so `waiting` is absent for a Move that goes on, copying, catching up or handing over, and for a destination that does not answer in time; and on a Shard reset only, `reset`, the Catalog version that last reset it (below). A replicated Shard whose Replication group an operator started anew lists `shard_incarnation`, how many times it did, above 0, and `started_from`, what it last started from: `{ "survivor": { "node": "<id>" } }` or `{ "nothing": { "node": "<id>" } }` (`docs/design/replication-wal-design.md` section 9). A Node in the Placement and not in the In-sync set is catching up. With one Replica per Shard the three name the same Node: a create places each Shard on the Node holding the fewest Replicas, the lowest Node id breaking ties, and a Collection of a Server of before is placed on its one Node. Read on any Node, the answer is the same once that Node holds the Catalog's latest version. Until each Node opens what the Placement names (`thoth-ng-yyyx.16`), the Node that took a create hosts all its Shards.

```text
POST /cluster/join       (admin port, management key)
{ "address": "<the cluster address of any Node of the cluster>" }
200 the Node listing, as above, once this Node holds the cluster's Catalog
```

Made on the Node that joins. The Node named passes the request to the Leader, which adds this Node as a non-voter, then makes voters of the Nodes a seat is due to, this one or others, in one more Catalog version that the call does not wait for; this Node drops its own Catalog and takes the cluster's, and holds no Replica of its Collections. A Node already a member of that cluster is answered 200 at once, so the call can be repeated. The Node is refused, 409 `join_refused`, if it holds a Collection, belongs to another cluster, is at the cluster address another Node of the cluster is listed at (as a Server on an empty volume is at the stable name of a Node whose volume was lost: remove that Node first, below), runs a release earlier than the cluster level (the message names its release and the level: start it on that release or a later one), or the two Nodes do not hold the same cluster key (`server.cluster_key_file`, none on either side included: the Node named refuses the call itself); nothing changes then. When the Node named is not reached, or its cluster has no Leader, the answer is 503 `cluster_unavailable`: before this Node dropped its Catalog nothing has changed; after, the join stays under way, and the next call, or the next start, finishes it. A key is checked as on the API port: 401 without a valid one, 403 with a document-and-search key.

```text
POST /cluster/nodes/{id}/unseat       (admin port, management key)
{ "successor": "<the id of the Node that takes the seat>" }      optional; the body may be empty
200 the Node listing, as above, once this Node's Catalog shows the change
```

Takes the vote from the Node `id`, as a rule a voter that is down, and the cluster gives its seat to another Node; made on any Node, which passes it to the Leader. Without `successor`, the seat goes to the Node that is up with the most recent Catalog (the most of the Leader's log), the lowest Node id breaking ties. A Node may take the seat if it does not vote, is not down, and is not far behind: lacking no more than 100 changes of the Leader's log. The Node named keeps its place in the cluster as a non-voter. The change is two Catalog versions: the successor seated, then the vote taken. A Node that does not vote is answered 200 at once, so the call can be repeated. 400 `invalid_request` for an `id` that is not a Node id, 404 `not_found` for one this Node's Catalog does not list. 409 `seat_refused` when the Node named is the Leader, which keeps its seat, when `successor` votes already, is down, is far behind or is not in the cluster, and when no Node may take the seat; nothing changes then. The Node the call is made on asks the Leader again while it answers not now, as when the Leader's seat task ends the change's joint membership before the change itself does, which then fails with the vote taken all the same. 503 `cluster_unavailable` when no Leader answers within 30 seconds or the voters keep changing (a join's promotion, another call); the call can be repeated. A key is checked as for the join.

```text
POST /cluster/nodes/{id}/drain       (admin port, management key)
{ "draining": false }      optional; the body may be empty, which marks the Node draining
200 the Node listing, as above, once this Node's Catalog shows the change
```

Marks the Node `id` draining, one Catalog change made on any Node, or with `"draining": false` takes the mark away. No create places a Shard on a draining Node; a create when every Node is draining is answered 503 `cluster_unavailable`. The mark stays through joins and changes of the voters, and the listing shows it as the Node's `state`. A replicated Shard leaves a draining Node as its Replication group acts (`docs/design/replication-wal-design.md` section 9): each Data Replica there is replaced by another Node's, chosen by the Catalog among the Nodes not draining (one holding no Replica of the Shard, the fewest Replicas first, else the one holding its Search-only Replica, which is then no longer placed), added first and then made a Data Replica in its place, the role of Primary Replica handed over first where it holds it; each Search-only Replica there is taken out of its group and not placed elsewhere. So it is for a Node lost for good that is still in the cluster, marked draining, as long as its groups' other Data Replicas are a majority; a Node a recovery took out of the cluster has its Data Replicas replaced so with no call. Each replacement needs a Node in the cluster, not draining, that holds no Data Replica of the Shard: with none, as with 3 Nodes for Shards of 3 Data Replicas, it waits, and the removal below is refused, until one joins or another's mark is taken away, or the Node is removed as lost for good. Taking the mark away does not stop a replacement its Shard's Catalog lists already: it goes on, and the Node leaves that Shard's Placement all the same. A Node in the state asked for already, whichever Node was told so, is answered 200 with nothing changed. 400 `invalid_request` for an `id` that is not a Node id or a body that is not as above, 404 `not_found` for a Node the cluster does not list. 503 `cluster_unavailable` when no Leader commits the change within 30 seconds, one that changes nothing too. A key is checked as for the join.

```text
DELETE /cluster/nodes/{id}?lost=true (admin port, management key; `lost` false when left out)
200 the Node listing, as above, once this Node's Catalog no longer lists the Node
```

Takes the Node `id` out of the cluster; made on any Node but that one, which passes it to the Leader. The Node must be draining and hold no Replica: refused, 409 `remove_refused`, while it is not draining, while any Shard's Placement names it or has it replace a Data Replica (the message names each Shard: its Collection's name and id, and its Shard id; a replicated Shard's Placement names a draining Node until its group reports its Replica there replaced or taken out, so the call is made again once it has; a Data Replica there waits for a Node in the cluster that can replace it, as above), for the Leader (stop it, and remove it once another Node leads), and when made on the Node itself; nothing changes then. **With `lost=true`**, for a Node lost for good, its Replicas of replicated Shards do not keep it (`thoth-ng-5eyq.102`): it leaves holding them, and each group replaces them once a Node that can is in the cluster, one joining later included, such as the same machine back on an empty data directory. Each Shard serves meanwhile on its Data Replicas left. The Node must be draining all the same. Refused then too, 409 `remove_refused`: while the Leader hears it, or it takes a connection from the Node called and no other Node answers there, as it is not lost; while it holds the only copy of a Shard, which is reset first or its Collection dropped; and while it holds a Replica of a replicated Shard whose other Data Replicas that are up, one being rebuilt on its own Node not counted, are no majority: they come back up, or the Shard is recovered, first. 400 `invalid_request` for another query. A Node that votes gives its seat first, when the Nodes left are due as many voters as stay, by the rule of the call above: to the Node that is up with the most recent Catalog, the lowest id breaking ties, among those that do not vote, are not down and are not far behind (409 `remove_refused` when there is none); otherwise its vote just goes, and the Leader brings the voters to an odd number. The change is one Catalog version, or two when a seat is filled: the successor seated, then the Node taken out. A removed Node is refused if it asks to join again (409 `join_refused`): it comes back only on an empty data directory, as a new Node. Restarted on its data directory, it is refused what it asks of the Leader, which takes nothing from a Node out of the cluster: a create, alter or drop made on it is answered 503 `cluster_unavailable`, a vote taken or a removal 409 `seat_refused` or `remove_refused`, and nothing changes. A Node removed already is answered 200 at once, so the call can be repeated. 400 `invalid_request` for an `id` that is not a Node id, 404 `not_found` for one this Node's Catalog neither lists nor records removed. 503 `cluster_unavailable` when no Leader answers within 30 seconds or the voters keep changing; the call can be repeated. A key is checked as for the join.

```text
POST /cluster/recover    (admin port, management key)
{ "lost": ["<the id of a Node lost for good>", ...], "confirm": true }
200 the Node listing of the Catalog the recovery makes, as above, and
    { "held": 12, "held_recovery": 0, "last_entry": { "term": 3, "leader": "<Node id>", "index": 41 },
      "recovered": true, "price": "<what the call costs>",
      "unavailable": [{ "collection_id": "<id>", "collection": "articles", "shard_id": 2,
                        "placement": ["<the id of each lost Node it is placed on>"] }] }
```

For when voters are lost for good and the ones left are no majority, so the cluster has no Leader and never will: made on one surviving Node, it makes that Node the only voter. The Nodes of `lost` leave the cluster; every other Node stays as a non-voter, follows this one, and drops any Catalog change it holds that this one does not; the Leader then makes voters among them as after a join. Without `"confirm": true` nothing changes, and the answer says what the call would make: the operator asks each survivor and confirms on the one that holds the latest Catalog, which the call tells: any other is refused, naming a survivor that holds a later one (`thoth-ng-5eyq.97`). `held` is the Catalog version the Node holds, its own with every change its Raft log holds applied; `held_recovery` is the count of the cluster's recoveries that Catalog follows, 0 before the first. `last_entry` is the last entry of the Node's Raft log, committed or not: its term, the Node that led then, and its index. Of two, that of the higher `held_recovery` is the later, then that of the higher `term`, then `leader`, as one term may have two, then `index`: by it the call tells the later Catalog. `held` alone misleads: a survivor of an earlier recovery (`thoth-ng-yyyx.104`), or a former Leader cut off that counted up changes no majority took, may hold the higher version and the older Catalog. The listing is the Catalog the recovery makes, version `held` + 1, this Node its only voter, `down` `null` on every Node. `recovered` says whether the call made it. `price` says, in every answer, what it costs: a Catalog change that the lost Nodes held and this Node does not is gone for good, and a lost Node that returns is refused by every Node of the cluster, so it comes back only on an empty data directory, as a new Node, and that each Shard `unavailable` lists stays unavailable until it is reset or its Collection dropped. The call returns once the Node leads. A Shard placed on a lost Node only stays placed there and is served by no Node, the recovered one included: its writes, gets and Delete jobs, and every search of its Collection, answer 503 `shard_unavailable`, never as if it were empty, until it is reset onto a Node of the cluster (below) or the Collection is dropped (`docs/design/clustering-design.md` sections 13.1 and 13.4). `unavailable` lists them, in every answer, so the operator sees them before confirming: each Shard of an active Collection whose Placement, a Move's destination included, names no Node of the Catalog the recovery makes, by its Collection's id and name, its `shard_id`, and the Nodes it is placed on; empty when there is none. It is the rule the reset call takes a Node out of the cluster by, so each Shard listed is one the reset takes (one placed only on Nodes an earlier recovery named lost, not reset since, is listed too). A Shard with a Move from a lost Node onto a survivor is not listed: at the step `catch_up` its copy is promoted (below); at its bootstrap the Leader abandons the Move after the stall timeout, which leaves the Shard placed on lost Nodes only, to reset. A recovery needs every Node of the Catalog not named lost: the call, with or without `confirm`, asks each other Node over the cluster listener whether it would promise the recovery, and once confirmed has each promise it, a vote for this Node durable on that Node, before it changes the Catalog; so a second recovery of the cluster, on this survivor or another, at once or later, is refused (`docs/design/clustering-design.md` section 13, INVARIANTS RG2). It is refused, 409 `recovery_refused`, while the Node leads or hears from a Leader within a second (a Node that led when the other voters were lost stops leading 10 to 13.5 seconds after their last answer, and the call can then be made on it), while a join is under way on it, when `lost` names the Node itself or a Node its Catalog does not hold, when the voters left without `lost` are a majority, which can elect a Leader, and unless every Node not named lost promises and no Node named lost runs. The message names each Node that stops it: one not named lost that does not answer within 10 seconds, one that refuses and why (it leads or hears from a Leader, its join is under way, the Node asking is not in its cluster, it is the only voter of its Catalog after a recovery of its own, it is making one, it holds a vote for another Node at the recovery's term or later, or it is of an earlier release and does not know the ask), one that holds a later Catalog than this Node, of a later recovery or, of the same, of a later last entry, which would be drawn back to this one's (make the call on it instead), and one named lost that runs, which is not lost: a connection to its cluster address is made, over one made for the ask alone, and it answers, answers any status, or does not answer within 10 seconds; stop it, or cut it off for good, and make the call again. A Node named lost that no connection reaches within 10 seconds is taken as lost, and so is a Node that answers at a lost Node's address as another Node, as one on an empty data directory. Nothing changes on a refusal, but one while the Nodes promise: those that promised refuse the Nodes of before from then on, without a Leader, and the call made again, on this survivor or another, goes past it. The call cannot tell a Node named lost that is up but cut off from this one: name a Node lost only when it is down for good (the operator's steps are in `docs/design/clustering-design.md` section 13.1). A key is checked as for the join.

```text
PUT /cluster/voter-count       (admin port, management key)
{ "voter_count": 5 }
200 the Node listing, as above, once this Node's Catalog shows the voters seated
```

Sets the cluster's voter count to 1, 3 or 5; made on any Node, which passes the change to the Leader. The count is one Catalog version, after which the Leader seats the largest odd number of voters the count and the Nodes allow, so 5 of three Nodes seats three. Raised, the Nodes that do not vote are seated in the order they joined; lowered, the voters that joined most recently lose their seat and stay Nodes, non-voters, while the Leader keeps its own, so the Leader does not change. The seats are one more version, a membership change through a joint one, during which the Catalog keeps changing. The count it is already changes nothing, so the call can be repeated. A Leader that stops after the count and before the seats leaves them to the Leader after it, and the call answers once this Node's Catalog shows them, or after 30 seconds. 400 `invalid_request` for any count but 1, 3 or 5, or a body that is not `{ "voter_count": n }`; nothing changes then. 503 `cluster_unavailable` when no Leader is known or reached, or none commits the count within 30 seconds. A key is checked as for the join.

```text
POST /cluster/level       (admin port, management key)
200 the Node listing, as above, once this Node's Catalog shows the level raised
```

Raises the cluster level to the level due, made on any Node, which passes the change to the Leader: one Catalog version, none on a new Server at version 0. The Leader raises it to the level due as its own Catalog reads it, never above the release it runs; `level_due` in the listing above is the reading of the Node the call is made on. It proposes the change only while its log ends at the entry it read its Catalog at, else reads it again once that entry is applied, within the 30 seconds: so a join or a start record that came in between counts. It is how a cluster whose Nodes set `server.raise_cluster_level: manual` finishes an upgrade, holding the window to go back until then (`docs/operations/configuration.md` section 16, `docs/design/clustering-design.md` section 13.5); with `auto` it raises nothing the Leader would not, or raises it a moment early. With nothing due, the level at this Node's release already, it is answered 200 at once, nothing changed, so the call can be repeated. Refused, 409 `level_refused`, with nothing changed and nothing proposed, while nothing is due because a Node is recorded at a release earlier than this Node's or the Leader's, or with none (a Node of v0.0.2 must not be sent the change): the message names it, `Node <id> runs release 0.0.2, earlier than 0.0.3: the cluster level is not raised to 0.0.3` (or `runs a release not recorded`); upgrade it, or wait for its start to be recorded, and call again. 503 `cluster_unavailable` when no Leader is known or reached, or none commits the change within 30 seconds. A key is checked as for the join. No body is read.

```text
PUT /cluster/replication-heartbeat       (admin port, management key)
{ "replication_heartbeat_ms": 2000 }
200 the Node listing, as above, once this Node's Catalog shows the value
```

Sets the heartbeat of every Shard's Replication group, made on any Node, which passes the change to the Catalog Leader: one Catalog version, none when the value is held already, so the call can be repeated (`thoth-ng-5eyq.61`). Running groups keep their timing: each Node takes the value up at its next restart, safely whatever mix of Nodes runs (`docs/operations/configuration.md` section 16, `replication_heartbeat`; `docs/design/replication-wal-design.md` section 11). 400 `invalid_request` for a value outside 1 to 60000, or a body that is not as above; nothing changes then. 409 `level_refused` while the cluster level is below 0.0.4, the message saying which Node to upgrade or that `POST /cluster/level` lifts it. 503 `cluster_unavailable` when no Leader commits the change within 30 seconds. A key is checked as for the join.

```text
POST /cluster/moves       (admin port, management key)
{ "collection": "<Collection id>", "shard": 1, "destination": "<Node id>", "source": "<Node id>" }
200 the Placement listing, as above, once the Move's source holds it; the Shard lists
    "moving": { "id": 17, "source": "0192f0c2-...", "destination": "0192f0c3-...", "step": "bootstrap" }
```

Starts a Move of the Shard to the Node `destination` (`docs/design/clustering-design.md` section 8); made on any Node, which passes the change to the Leader. One Catalog version adds `destination` to the Shard's Placement, catching up, and lists the Move: its `id` is that version, its `source` the Shard's Primary Replica, its `step` `bootstrap`. The source then holds a retention pin on its Manifest under the Move's id, and goes on taking the Shard's writes, batches and Delete jobs and answering its gets and searches. The destination then copies the Shard from the source, each file checked against its hash, while the source answers as before and nothing waits on the copy; once the copy is whole one Catalog version moves the Move to the step `catch_up`, and the destination opens its Replica, still catching up, so no call is routed to it, and follows the Shard's log, which the source ships it from where the copy ends. Once that Replica holds the log to within a part of the source's end, or as close as it comes when the Shard's writes outrun it, and serves every definition active for the Collection, the source hands over: it stops serving the Shard's writes and gets, ships the rest of its log, one Catalog version makes the destination the Primary Replica under the next Primary term and moves the Move to the step `handed_over`, and another takes the source out of the Placement and ends the Move, after which the source removes its Replica. So a write, a get or a Delete job on the Shard waits only for the hand-over, the time to ship that tail, longer when the Shard's writes outran the destination, and commit one Catalog version: one that meets it waits up to nine tenths of the request deadline (`thoth-ng-yyyx.69`) and is answered from the destination, or 503 `shard_unavailable` with `Retry-After`, nothing appended, a retry with the same Op id being safe; searches answer throughout. The call answers once the source holds the Move; the same Move under way already is answered so, at once, so the call can be repeated. 400 `invalid_request` for a body that is not as above; 404 `not_found` for a Collection that is not active, a Shard it does not have, or a destination this Node's Catalog does not list. 409 `move_refused`, with nothing changed, for a destination that is draining or holds a Replica of the Shard already (its source included), a Shard with no Primary Replica, a Shard with another Move under way, and a destination that does not record the release its source does, unless the Catalog allows Moves between the two, or a source or a destination that records none (the message names both releases; `docs/design/clustering-design.md` section 13.5). A Move whose Nodes' releases come to differ that way before its hand-over, as when one restarts on another release, or one of whose Nodes the Catalog records at another release than the one it runs, waits where it is, at the step `bootstrap` or `catch_up`, its source taking the Shard's writes and neither copying nor shipping its log, nothing held, listed with `waiting` (above), and goes on once they match or the pair is allowed (`thoth-ng-yyyx.137`); the stall timeout does not cancel it, and it can be cancelled meanwhile (below). No call allows a pair in this release: a later one proposes it. 503 `cluster_unavailable` when no Leader commits the change within 30 seconds, and when the source does not hold the Move within nine tenths of the request deadline, the Move started: the same call, made again, answers once it does. A key is checked as for the join.

`source` names the Node whose Replica moves. For a Shard of one Replica it is optional and, given, must be its Primary Replica (409 `move_refused` otherwise); the Move is as above. For a replicated Shard it is required (409 `move_refused` without it), and the Move is a change of the Shard's Replication group's Membership (`docs/design/replication-wal-design.md` section 9, `thoth-ng-5eyq.26.7`): one Catalog version lists the Move, refused 409 `move_refused` for a destination out of the cluster, draining or holding a Data Replica of the Shard, a source holding no Replica of it, and a Shard with another Move, or a Data Replica's replacement, under way. The call answers once the Catalog lists it. A Data Replica's Move lists at the step `bootstrap` until its destination holds no state of the Shard and joins its Placement, then at `catch_up` while its destination is added without a vote and sent a Shard snapshot, then at `handed_over` once it is caught up, after which one Membership change makes the destination a Data Replica in place of the source, the role of Primary Replica handed over first where the source holds it, and the Move ends. Moved to the Node of the Shard's Search-only Replica, that Replica is promoted in place, at `catch_up` at once, with no Shard snapshot sent, and a Search-only Replica is placed anew on another Node once one is free. A Search-only Replica's Move places its destination at once, at `catch_up`, and ends once the destination caught up and the source left the group. Writes, gets and searches are answered throughout, but for the election a hand-over makes. A replicated Shard's Move has no stall timeout and is not held for its Nodes' releases (`thoth-ng-5eyq.26.21`).

```text
DELETE /cluster/moves/{id}       (admin port, management key)
200 the Placement listing, as above, once the Move's source holds the abort; the Shard lists
    "moving": null
```

Cancels the Move `id` before its hand-over (`docs/design/clustering-design.md` section 8); made on any Node, which passes the change to the Leader. One Catalog version takes the destination out of the Shard's Placement and the Move off the Shard; at the step `catch_up` it also raises the Shard's Primary term by two, past the one the source may have taken handing over. The source then serves the Shard's writes and gets as its Primary Replica, again if it had begun to hand over, and releases its pin, and a write sent again with its Op id is deduplicated as before; the destination removes what it copied. The Leader cancels a Move the same way once its destination has copied no file, appended no part of the log, taken no step, not waited, caught up, until it can lead, and not waited for its Nodes' releases for `server.move_stall_timeout`, as when it is lost; but not a Move at the step `catch_up` while its source is down or out of the cluster, whose destination's copy may be the Shard's only one, which this call would remove and the call below promotes (`docs/design/clustering-design.md` section 13.3). 400 `invalid_request` for an `id` that is not a number; 404 `not_found` for a Move this Node's Catalog does not list, as one that ended or was cancelled already. 409 `move_refused`, with nothing changed, for a Move at the step `handed_over`, which only finishes. A replicated Shard's Move is cancelled by one Catalog version that takes its destination out of the Placement and the Move off the Shard; the Shard's Primary Replica then takes the destination out of the Replication group, and its Node removes its state. The Shard's Primary Replica cancels it the same way once its destination drains or leaves the cluster before the hand-over. 503 `cluster_unavailable` when no Leader commits the change within 30 seconds, and when the source does not hold the abort within nine tenths of the request deadline, the Move cancelled. A key is checked as for the join. A Shard can be moved again to the Node whose Move of it was cancelled, as it can be moved back to a Node it left.

```text
POST /cluster/moves/{id}/promote       (admin port, management key)
{ "confirm": true }
200 the Placement listing, as above, once the Move's destination holds the promotion; the Shard
    lists "moving": null, the destination alone in its Placement, its Primary Replica and its
    In-sync set; and
    "held": 1234, "appended_at": "2026-12-04T09:12:44Z", "promoted": true
```

Promotes the copy of the Move `id`, at the step `catch_up`, whose source is lost for good (`docs/design/clustering-design.md` sections 8 and 13.3, where the operator's steps are); made on any Node, which passes the change to the Leader. **It loses writes**: every write the source acknowledged past the last part of its log the destination appended is gone. Without `"confirm": true`, or with no body, nothing changes: the call makes every check below and asks the destination alike, then answers the same refusal, or the Placement as it is with what the promotion would keep, `promoted` `false`; the operator reads it, then confirms. `held` is the Seq the destination holds: every write the source acknowledged through it is kept, every one past it lost. `appended_at` is when the destination last appended a part of the source's log, or ended its copy if it appended none, on the destination's clock, in UTC, to the second: roughly, every write the source acknowledged after it is lost, and those it acknowledged shortly before that the part did not hold yet; `held` is exact, the time a guide. When the destination has appended nothing since it started, as after a restart with the source down, it is when the source committed the last write the destination holds, on the source's clock, as the destination's log keeps it: no later than its append. It is `null` only while the destination holds no write. `promoted` says whether the call made it. One Catalog version makes the destination the Shard's Primary Replica and its In-sync set alone under the Primary term two above, takes the source out of its Placement and ends the Move; the destination then takes the Shard's writes, gets and searches. The source never serves the Shard again: if it returns on its data directory it removes its Replica once its Catalog holds the promotion. The call is refused unless the source is out of the cluster, as one a recovery named lost, or both down as the Leader counts it and not reached: a connection to its cluster address, made for the ask alone, is that process running, and so refuses the call, whether it answers, answers any status, or does not answer within 10 seconds; one that no connection reaches within 10 seconds is lost, and so is one at whose address another Node answers, as a pod recreated at its name on an empty volume. 400 `invalid_request` for an `id` that is not a number, or a body that is not as above; 404 `not_found` for a Move this Node's Catalog does not list, as one that ended, promoted already included. 409 `move_refused`, with nothing changed, for a Move not at the step `catch_up`, one whose source is up or runs, and a replicated Shard's Move, whose Replication group makes its destination a Data Replica; the message says which. 503 `cluster_unavailable`, with nothing changed, when no Leader answers or the destination does not answer the Seq it holds; and, confirmed, when no Leader commits the change within 30 seconds, or the destination does not hold it within nine tenths of the request deadline, the copy promoted: `GET /cluster/placement` tells. A key is checked as for the join.

```text
POST /cluster/collections/{id}/shards/{shard_id}/reset       (admin port, management key)
{ "node": "<the id of a Node of the cluster>", "confirm": true }
200 the Placement listing, as above, once the Node holds the Shard, open and empty; the Shard
    lists that Node alone in its Placement, its Primary Replica and its In-sync set; and
    "lost": ["<the id of each Node its Placement named>"], "node": "<the Node's id>", "reset": true
```

Resets the Shard `shard_id` of the Collection `id`, whose every Replica was on Nodes lost for good (`docs/design/clustering-design.md` sections 13 and 13.4, where the operator's steps are); made on any Node, which passes the change to the Leader. **It loses documents**: the Shard is made again, empty, every document it held gone, for the operator to ingest again from its source. Without `"confirm": true` nothing changes: the call makes every check below, then answers the same refusal, or the Placement as it is with what the reset would make, `reset` `false`; the operator reads it, then confirms. `lost` lists the Nodes the Shard's Placement names, whose copies are lost; `node` is the Node it is placed on. One Catalog version makes `node` the Shard's Placement, Primary Replica and In-sync set alone under the next Primary term; `node` then opens it empty and takes its writes, gets and searches, and the Collection's searches answer again. A lost Node never serves the Shard again: if it returns on its data directory it removes its Replica once its Catalog holds the reset. The call is refused unless every Node the Shard's Placement names is out of the cluster, as one a recovery named lost, or both down as the Leader counts it and not reached, as for the promotion above: a connection to its cluster address, made for the ask alone, is that process running, whether it answers, answers any status, or does not answer within 10 seconds, but for another Node answering there, as a pod recreated at its name on an empty volume, which leaves it lost. A lost Node still in the cluster, which no recovery took out as the voters left are a majority, can be marked draining and removed once each of its Shards is reset, no Placement naming it then. 400 `invalid_request` for an `id` that is not a Collection id, a `shard_id` that is not a number, or a body that is not as above; 404 `not_found` for a Collection that is not active, a Shard it does not have, or a `node` this Node's Catalog does not list, a lost Node included. 409 `reset_refused`, with nothing changed, for a Shard on a Node that is up or runs, a Shard with a Move listed (promote or cancel it first), a replicated Shard as below, and a `node` that is draining or down as the Leader counts it (a Leader just elected counts a Node down until it answers it: call again); the message says which. 409 `reset_refused` too when the Shard was placed elsewhere since the Catalog the checks read, that of the Node the call is made on, which may be behind the cluster's: it may live there, so call again (`thoth-ng-5eyq.106`). While the cluster level is below 0.0.4 this is not checked: compare `GET /cluster/placement` on several Nodes before confirming. 503 `cluster_unavailable`, with nothing changed, when no Leader answers; and, confirmed, when no Leader commits the change within 30 seconds, or `node` does not hold the Shard within nine tenths of the request deadline, the Shard reset: `GET /cluster/placement` tells, the Shard listing `reset`. A Delete job submitted before the reset completes without the Shard, which does not know it, its `resolved` counting none of the Shard's documents; one submitted after runs on it (section 9.4). A key is checked as for the join.

A replicated Shard is reset by the same call (`thoth-ng-5eyq.26.10`): its Replication group starts anew, empty, on `node` alone, under the next Shard incarnation, and then has the other Replicas its Collection asks placed on other Nodes, a Move or a replacement it listed ended. Its Replicas can all be lost with every Node up, so a Node that is up refuses the reset only by what it holds. 409 `reset_refused`, with nothing changed, names the Node: one that holds a Replica that runs; one whose Replica halted, or is not open as its disk failed or it is yet to open, as when a first call answered 503 and is made again (wait for it, or restart that Node, which may clear it, or stop it, and call again), or whose Catalog stays behind the one the call read for 5 seconds; one the Shard names that is up and does not say (stop it, and call again); or one that keeps the state of a Replica placed there no more, unless the group did start since. A Replica whose state is lost does not refuse it. `node` may be a Node that held a Replica of the Shard, one that halted included: the reset removes what it holds. 409 `reset_refused` too when the Collection changed as the call was made: call again. 409 `level_refused` below the cluster level 0.0.4. `lost` lists every Node the Shard named. **Empty the whole data directory of each lost Node before it starts again**, its Catalog and its id with it: it then joins as a new Node, once the lost one is marked draining and removed (`docs/design/clustering-design.md` section 13.4, step 7), or taken out by a recovery. Lost Nodes that return together on theirs, enough of them for a majority of the Data Replicas of before, may take writes until each holds the reset, and those writes go with their Replicas (`thoth-ng-5eyq.26.25`).

```text
POST /cluster/collections/{id}/shards/{shard_id}/recover     (admin port, management key)
{ "lost": ["<the id of a Node lost for good>"], "confirm": true }
200 the Placement listing, as above, once the Replica kept runs; and
    "from": "<the Node's id>", "held": 1234, "last_entry": { "term": 7, "index": 102 },
    "shard_incarnation": 1, "replicas": [ ... ], "lost": ["<each id of the body>"], "recovered": true
```

Recovers the replicated Shard `shard_id` of the Collection `id`, whose Replication group lost a majority of its Data Replicas for good, so takes no write and serves no get (`thoth-ng-5eyq.26.10`; `docs/design/replication-wal-design.md` section 9; the operator's steps are in `docs/design/clustering-design.md` section 13.4); made on any Node, which passes the change to the Leader. **It loses writes**: those only the lost Replicas held are gone. Of the Replicas left, a Data Replica or a Search-only Replica, the one that holds the most is kept: its group starts anew from it alone, under the next Shard incarnation, with every write it holds, one never acknowledged included, and then has the other Replicas its Collection asks placed on other Nodes, a Move or a replacement it listed ended. Without `"confirm": true` nothing changes: the call makes every check below, then answers the same refusal, or the Placement as it is with what the recovery would keep, `recovered` `false`. A confirmed call asks every Node again: what it keeps may differ from what the dry run told, and `from` says it.

`from` is the Node whose Replica is kept; `last_entry` the Primary term and the index of the last entry it holds; `held` the Seq its Shard applied through, `null` where that Replica is not open, as on a Node the Shard is placed on no more; `shard_incarnation` the one its group starts under. `replicas` lists what each Node not in `lost` says of the Shard, but one that holds nothing: `node` with its `shard_incarnation`, `last_entry`, `held` and `halted`, why its Replica halted or `null`; or with `lost`, why its state is lost; or with `unanswered`, why it did not say. A Replica that halted may halt again once its group starts anew. So one is kept only where each Replica left halted, as `halted` on the Node `from` names tells beforehand; with one left that did not, the call, confirmed or not, is refused.

`lost` names the Nodes lost for good that held a Replica of the Shard; it may be empty, as when Replicas lost their state on Nodes that are up. It takes none out of the cluster. **Stop each for good before naming it.** The call takes as lost a Node that the Leader counts down and that no connection from the Node answering the call reaches: one cut off from these two only, while the Shard's other Nodes or its clients reach it still, is not seen as running, and what it acknowledges meanwhile goes. 409 `recovery_refused`, with nothing changed, the message saying which and what to do: a Shard of one copy; a Node of `lost` that is up as the Leader counts it, or reached, as for a reset; a group that goes on by itself, its Primary Replica confirmed by a majority of its Data Replicas, or a majority of them running, which elect one; a Node that the Shard, or its group's Membership, names, that does not say what it holds and is not in `lost`; a Replica that is not open, as its disk failed or it opens still, which may hold more, the one a first call kept included until its group starts, so the call made again after a 503 starts it once; a Replica to keep that halted, where one that did not halt is left: the message names both, how far each goes, and the two ways on, to restart the halted one's Node and call again, which keeps every entry if it does not halt again, or to stop that Node, name it in `lost` and call again, which keeps the other and drops the entries past it; no Replica left, which only the reset above serves again, empty; and a Collection that changed as the call was made: call again. 400 `invalid_request` for an `id` that is not a Collection id, a `shard_id` that is not a number, or a body that is not as above; 404 `not_found` for a Collection that is not active or a Shard it does not have; 409 `level_refused` below the cluster level 0.0.4. 503 `cluster_unavailable`, with nothing changed, when no Leader answers or commits the change; and, confirmed, when the Node of the Replica kept does not run it within nine tenths of the request deadline, the group starting anew all the same: `GET /cluster/placement` tells, the Shard listing its `shard_incarnation` and `started_from`. **Empty the whole data directory of each lost Node before it starts again**, as after a reset. A Delete job that no Replica left knows is `pending` until its retry runs it on the Shard, or, where the Shard had been reset before, `aborted`, and its retry does not run there (section 9.4). A key is checked as for the join.

## 7. Catalog

The catalog is the record of which Collections exist. It is the only mutable metadata the layer owns, and the piece a clustering layer will later replicate, so it is built as a sequence of immutable versions from the start.

**Content.** Per Collection: its Tenant, name, `collection_id` (a UUIDv7, never reused), its state (`active` or `dropping`), its Shards with the hash range each owns (section 9.1) and each one's Placement, Primary Replica, Primary term and In-sync set (section 6.10), its declared fields with their definitions, the names of the fields dropped from it (section 6.8), its field dictionary (each name ever declared to its field id, assigned by the change that declares it; `docs/design/clustering-design.md` section 7.1), and the catalog version that last changed it. Names are unique per Tenant.

**Storage.** Since clustering stage 1a (`docs/design/clustering-design.md` section 5.2, `thoth-ng-yyyx.7`) every change is one entry of the catalog's Raft log, in a cluster of one Node whose only voter is the Server. A change is checked when applied, against the catalog it applies to, and the catalog version is the count of changes applied: from an empty catalog at version 0, the versions are those the catalog files gave before. A Node joining or leaving the cluster, Nodes becoming voters or losing their seat, a vote taken away, a Node marked draining or its mark taken away, and the voter count, are changes too (section 6.10). The data directory holds the Node's id (`node-id`, a UUIDv7 made at its first start), the Raft log (`raft-log`) and its snapshot (`raft-snapshot`), and while a join is under way its mark (`join`), each written whole behind its CRC-32C the way the field dictionary writes its versions: to a temporary file, synced, renamed into place, directory synced, all through the engine's `Fs` seam so the crash-injection filesystem can test it.

A data directory written before then holds `catalog-{version:06}` files, each a complete version: the catalog as JSON behind a line that holds its CRC-32C. It is converted at its first start, once and one way: the newest readable version, or the one before it if the newest does not read, becomes the snapshot the Raft log starts from, then the files are removed. If versions exist and none reads, the Server refuses to start: starting empty over existing Collections would hide them. A cut before the snapshot is durable converts again at the next start; after it, the directory is converted.

A catalog write that fails is final for the process: a failed sync cannot be trusted afterwards. It stops the Raft group, and every later change is refused with `internal` until the Server is restarted. Reads keep working.

The data directory holds the Node's id, the Raft log and its snapshot, `directories/` (the Engine's fjall Database) and `collections/{collection_id}/`, with the Collection's field dictionary in `fields/` and each Shard in `shard-{n}/`.

**Reading.** Requests read an immutable in-memory snapshot of the catalog as applied. A change writes its entry to the log and returns once it is applied. Changes are made one at a time.

**A change is committed by its catalog write**, the write of its entry to the Raft log. Everything else is brought into line afterwards by a reconcile step that is idempotent and also runs at start. Each Node reconciles only what the catalog places on it, at start and after each change it applies, and a create returns once every Node its Shards are placed on has reconciled to it (clustering design section 5.3):

1. For an `active` Collection: write the local copy of its field dictionary from the catalog's (`FieldDictionaryStore::extend`, which assigns no id) and take the declared fields' ids from the catalog. A Collection created before the catalog held field ids first records its local copy's names there, in one change.
2. Open each Shard placed on this Node (opening an empty root creates it) and start its host. A Shard the Engine has marked dropped is not hosted (section 4.1).
3. Bring the Shard's Schema into line with the declaration, in one manifest publication: orphan the fields no longer declared, drop the definitions no longer declared, add the fields and register the definitions the Schema lacks. A Schema already in line is not touched.
4. For a Collection that is hosted already, after an alter: do step 3 on each Shard, open a handle for each vector definition the host lacks, then put a host with the new codec in place over the same Shards.
5. For a `dropping` Collection with a Shard placed on this Node: run the drop task of section 6.8 from wherever it stopped, once per start. Its Shards are not opened.
6. For a Collection the catalog no longer lists, or lists `dropping` without placing a Shard on this Node, that this Node holds files or Shards of, as one whose drop the Leader reported for it while it was lost: close its Shards, remove their keyspaces and delete its files, as the drop task does. Only once the catalog holds every entry this Node's Raft log does: after a start that met no Leader it may lack a Collection this Node holds.

A crash between a catalog write and the end of reconcile is finished by the reconcile at the next start, a field's id included: the catalog holds it, and the reconcile writes it to the local copy. A crash before the catalog write leaves nothing behind.

The engine applies a schema change per Shard; the Catalog activates a definition for the Collection (clustering design section 7.2, `thoth-ng-yyyx.21`). Each Shard is under outside activation: it keeps a replaced definition until reconcile drops it, which it does once the Catalog activates the replacement. Each search names the definitions active in the Catalog it read, and every Shard reads those, so a search reads one definition per field and kind across the Collection. A search that reads a definition the Catalog has not activated is refused as not ready (`index_not_ready`) rather than answered from part of the Collection.

**Fields are declared.** A document field the Collection does not declare is refused. Field ids are therefore assigned only when the catalog changes, never while documents are written. That bounds what a client can consume (65,536 field ids, 4,096 active fields per Collection), keeps a synced file write off the ingest path, and means that in a cluster no document write ever needs a catalog round.

## 8. Document codec

To a `Put`:

- Each member of `fields` becomes one entry of the CBOR payload map under its field id. Null, bool, string, array and object map to their CBOR counterparts; numbers follow the rule of section 5. Nested keys stay strings: only top-level names go through the field dictionary.
- Each member of `vectors` becomes an inline vector, which holds f16 values. The engine's only constructor for one is `InlineVector::f32`: the name says what it takes, 32-bit values, which it rounds to f16. There is no constructor that takes f16 values. A base64 vector is therefore widened from f16 to f32 for that call and rounded back, which loses nothing. A constructor that takes f16 directly would be a small addition to `thoth-format`; it is not planned unless ingest measurements show the conversion matters. The codec checks the dimensions against the field's declaration before anything is appended; the engine checks again (`AppendError::InvalidVector`, SC7), as it does the encoded payload (L9). The engine also refuses a value that is not finite, and a finite one past f16's range.
- A multi-vector field's rows become one inline vector of that many rows, through `InlineVector::f32_rows`. The codec checks each row's dimensions and the row count against the declaration first; the engine checks them again.
- Each value is checked against its field's declared index (the table in section 6.1).
- A name in `fields` that is declared as a vector, or the reverse, is refused.

A `Revision` back to a document is the inverse, through `FieldDictionaryStore::name`, leaving out fields that are no longer declared.

## 9. Routing and several Shards

### 9.1 Primary key to Shard

Each Shard owns a contiguous range of a 64-bit hash space, recorded in the catalog. A document belongs to the Shard whose range holds `BLAKE3(collection_id ‖ pk)`, first 8 bytes read big-endian, hashed over the id's 16 bytes and then the key's. A Collection created with `n` Shards gets `n` equal ranges, for Shards 1 to `n`.

Ranges, not `hash mod n`: a range can later be split in two without moving any other Shard's documents, which is how the storage design describes Shard splits (child Shards, Origin shard lineage). BLAKE3 because the function is permanent once data exists and must not change with a dependency or a platform; it is already in the workspace.

### 9.2 Writes

A single put or delete goes to one Shard and keeps the engine's guarantees unchanged.

A batch is split by Shard, keeping the request's order within each. Then:

- Everything that can be refused deterministically is checked for the whole request before any Shard is touched: undeclared fields, values that do not fit their field, a repeated Primary key, limits, vector shapes, the Op id, and a Shard's part over the engine's 64 MiB of encoded Batch. A request that fails these appends nothing anywhere.
- Each Shard's part is appended as its own Batch under the request's Op id. The parts are appended at the same time. Each is atomic. The request as a whole is not: after an infrastructure failure (a Shard unavailable, a deadline) some Shards may hold their part and others not. A part that is with its writer commits even if the client has gone.
- The response is success only if every part committed. Otherwise it is an error whose body adds `shards`, each Shard's outcome: its `shard`, its `documents`, and either its `first_seq` and `last_seq` or its own `error`, with a code and a message.
- When several parts fail, the gravest failure answers for the request: the highest status, and among equals the longest `Retry-After`. So a part refused under backpressure and another on a failed Shard answer 503, not 429.
- A Shard under backpressure refuses its part and appends nothing. If nothing graver happened the response is 429, and its `shards` show which parts committed.
- A retry with the same Op id converges: Shards that committed return their first acknowledgement, the others append. Routing is deterministic, so each Shard sees the same content again.

With one Shard this is exactly the engine's all-or-nothing Batch.

In a cluster any Node takes a write, a batch or a get, and sends each Shard's part to the Node holding the Shard's Primary Replica, under the Primary term its Catalog gives (`docs/design/clustering-design.md` section 6.1). Nothing above changes: the Op id deduplicates a part retried through another Node as through the same one. A part whose Node is not reached answers that Shard's outcome 503 `shard_unavailable`, and a part refused by the Nodes its Catalog routes it to, routed again until the ingest wait has passed, never past nine tenths of the request deadline, answers 503 `shard_unavailable` with `Retry-After`; a get the same. Refused at a Move's hand-over, it is routed again for as long as the hand-over takes, up to nine tenths of the request deadline (`thoth-ng-yyyx.69`).

### 9.3 Search

The coordinator asks every Shard for the query's clauses, merges, fuses once, then fetches only the winners:

1. `search_clauses` on each Shard, all at once, through one `SearchView` per Shard: for each ranked clause, its best `top_k` as `(DocKey, native score)`, plus that Shard's `Freshness`. This is engine change 2. Each Shard is asked for the full `top_k`, not a share of it: the best `top_k` overall may all sit on one Shard.
2. Merge each clause across Shards by native score: BM25 descending, vector distance ascending, ties by DocKey, cut at `top_k`. DocKeys of different Shards never collide, since a DocKey names its Origin shard.
3. Text alone: its merged list is the result. With a vector clause: `hybrid::rrf` over the merged lists, at `search.rrf_k`, which is already a pure function of ranked lists. A vector clause alone is fused too, as a single list, so its score is an RRF score.
4. `fetch` the hits to return from their Shards: Primary key, the requested fields and the requested vectors. That is the final `top_k`, or one page of it when the request sets `page_size` (section 6.7).

With a rescore (section 6.7), steps 1 to 3 run at the rescore's `window` in place of `top_k`, and its query rides with the clauses, so each Shard checks it before searching. Between steps 3 and 4, each Shard holding part of the fused window rescores that part through the view that ranked it (`Searcher::search_rescore`, all Shards at once), the coordinator merges the scored candidates by MaxSim score, best first, ties by DocKey, and cuts at `top_k`. A MaxSim score is absolute, not a function of rank, so scores of different Shards compare. The candidates are therefore exactly the Collection's fused window, the ones a single Shard holding every document would rescore.

A filter alone has no score to merge by. Steps 2 and 3 become an interleave: the first match of each Shard, then the second of each, up to `top_k`. Each Shard is still asked for `top_k`, so a Shard with few matches does not shorten the answer.

An empty search does the same with a random set in place of the matches: `search_random` on each Shard (engine change 6), then the interleave. The request's seed is random on the first page and travels in the pagination token; Shard `i` draws from the seed plus `i`. The cost is one pass over each Shard's DocKeys.

How a Shard draws its set. Each live document of its pinned Segments ranks by a keyed hash of the seed and its DocKey, and the Shard returns the `top_k` lowest, lowest first. Every live document is equally likely, whatever its Segment. The cost is one pass over the DocKeys of the Shard's Rowsets, and a liveness check only for a key that ranks among the `top_k` lowest so far. The order depends on the seed and on what is live, not on the Segments that hold it: a seal, a merge of Segments or a compaction between two pages leaves it as it was, and a write moves only the documents it adds or kills. Rows drawn by their position in the Segments did not: a merge that dropped Dead rows renumbered the rest, and the pages of one empty search repeated a document and missed another (thoth-ng-yyyx.43).

Why not let each Shard fuse and merge the fused scores: an RRF score is a function of rank alone, so every Shard's first hit ties with every other Shard's first hit. A vector search over three Shards would return roughly the best three or four of each Shard instead of the ten nearest overall.

What remains approximate: BM25's `N`, `df` and `avgdl` are per Shard (INVARIANTS B3). Hash routing makes Shards statistically alike, so the scores are close on large Shards and can visibly differ on small ones. Removing that needs a statistics round before the query; not in v1.

In v1 the coordinator holds each Shard's `SearchView` from step 1 to step 4, so the fetch reads through the same pin as the search. In a cluster the fetch is a second RPC on a newer view, which reads a winner that died in between, replaced or deleted, as it was ranked (`thoth-ng-5eyq.119`). Built for every search (`docs/design/clustering-design.md` section 6.2), the vector clause's rerank a round of its own over the Collection's best candidates and the rescore one over the fused window, each Node reranking or rescoring its part on a new view: each Node holding some of the Collection's Shards gets one call per round, the Coordinator's own Shards keep their pinned views, the answer is the one a single Server holding the same Shards gives, and a Node not reached fails the search with 503 `shard_unavailable`, never a partial result unless the search asks for one (section 6.7).

### 9.4 Delete jobs

One job per Shard, all with the same job id. The Collection-level state is not found if no Shard knows the job (section 6.6), `aborted` if any Shard aborted, or may have lost it at a recovery as below, `completed` when all completed, otherwise `pending`; `resolved` is the sum over the Shards that know the job, and none once aborted; `finished_at` is the latest of the Shards' finish times, for an aborted job too. The list (section 6.6) is the union of what the Shards report, each job with that same Collection-level state. In a cluster the Node that takes the call asks each Shard's Primary Replica, on whichever Node holds it, so every Node answers alike; a Shard on a Node not reached makes the state, the list and a submit answer 503 `shard_unavailable`, as an unavailable Shard does on one Server. A submit asks every Shard for its pending jobs, and for its state of the job, before it appends to any, so a Node not reached from the start refuses it with no Shard holding the job; one lost between the two leaves the job on the Shards before it. A job that only some Shards know, after a submit that failed part-way, is `pending`: the client's retry with the same Op id reaches the rest. But a Shard reset since the submit (section 6.10), made again empty, does not know a job submitted before, and has nothing left of it to delete: it counts as completed, adding nothing to `resolved` or `finished_at`, unless a Shard reset after it knows the job. A submit reaches the reset Shards first, the most recently reset first, then the others, so a job a later reset Shard knows was submitted after the reset, and stopped at the Shard: it is `pending` until the retry, which runs it there. A retry skips a reset Shard that counts as completed by that rule, one rule for both (`delete_jobs::lost_at_reset`): run there, the job would delete the documents ingested again since the reset (`docs/design/clustering-design.md` section 13.4, step 6). A Shard recovered from one Replica since its reset (section 6.10) that does not know a job by that rule does not count as completed: the job may date from before the reset, with nothing left to delete there, or from after it, held only by the Replicas lost at the recovery, its documents there still. Nothing tells the two apart, so the job is `aborted`, one that every Shard had finished before the reset included, `completed` until the recovery, and a retry skips that Shard as well, deleting none of the documents ingested since the reset; the client submits a new job. A Shard recovered but never reset has no such doubt: a job it does not know was lost at the recovery, and is `pending` until the retry runs it there. The Shards are read in the reverse of the order a submit reaches them, the most recently reset last, so a job under submit, or whose submit stopped half way, never reads as lost. Nor does one whose command a Shard holds and has yet to start on: a replicated Shard answers only once it consumed every job record it applied, and one of one copy, whose list leaves such a job out, is asked for it by its id where the list would read it lost, for the 100 finished jobs listed at most. A job no Shard knows is submitted to every Shard. A Shard a retry runs the job on takes its cut at the retry, not at the first submit: documents that match, put between the two, go too. Each Shard's cut is its own, and Shards complete at different times: a search between two completions sees the job applied on some Shards and not others. The storage design accepts this ("do not claim cluster-wide atomicity by default").

## 10. What clients may rely on

| Call | Guarantee |
|------|-----------|
| Put, delete | Acknowledged means in the Committed prefix: durable under the configured commit policy. |
| Batch | Each Shard's part is all-or-nothing. Success means every part committed. After an error, retry with the same Op id. |
| Get | Reflects every acknowledged write of that Primary key. On a Shard of several Data Replicas too: never answered stale. |
| Search | Trails writes by each Shard's Indexing lag. The Ingest throttle holds that lag near `search.freshness_target` (30 s by default) by slowing appends (ADR-0007). `freshness` says exactly what a response covered. In a cluster, any Node answers it as one Server holding the same Shards would, or fails it whole with 503. A Shard of several Data Replicas holds every write acknowledged more than the Freshness bound (`server.search_freshness_bound`, 30 s by default) before its view was taken, unless it is listed in `failover`, which only `allow_stale` allows (section 6.7). |
| Search after a delete or upsert | A Revision killed by a mutation the visibility worker has not consumed can still appear, with its old content. `visibility_seq` in `freshness` says how far that worker has got. A document replaced appears once: as it was until the worker has consumed the write and the Shard has indexed it, then as it is. |
| Paginated search | Pages are slices of one ranking of `top_k`, recomputed for each page. Not a snapshot: a change between pages can repeat or skip a document. |
| Filter-only search | The first matches of each Shard in write order, an equal share from each Shard. Unscored. |
| Empty search | A random set of live documents, close to uniform across the Collection. Not repeatable between calls; its pages slice one set while what is live is unchanged, whatever seals, merges or compactions happen in between. |
| Delete by filter | Asynchronous. Per Shard: exactly the matches live at its Snapshot cut, all-or-nothing visibility. Not atomic across Shards. |
| Create, alter | Committed when the call returns. A new definition serves once its `index_state` is `active`: from the Catalog version that activates it, on every Shard at once. |
| Drop | Asynchronous and irreversible. The Collection is unreachable when the call returns; its space is freed later. |
| A 429 on a write | The refused put, delete or Shard's part of a batch appended nothing, on a replicated Shard too. Retry after the `Retry-After` delay, with the same Op id. |
| A 429 on a search or on a Delete job submit | Nothing was started. Retry after the `Retry-After` delay. |
| A 503 with `Retry-After` on a write or a get | No Replica served the Shard's writes for the ingest wait, or until nine tenths of the request deadline if that came first, or, at a Move's hand-over, until nine tenths of the request deadline; the write appended nothing, but on a replicated Shard, where an earlier try of it may have been proposed and may still commit. Retry after the delay, a write with the same Op id. |
| Retry with the same Op id | Same outcome, nothing appended twice, inside the dedupe retention window. |

A request that times out while its Batch is queued may still commit. That is why a client that cares retries with the same Op id. A write to a replicated Shard is answered 504 too, at nine tenths of the request deadline, when a first try of it may have been proposed, its Primary Replica having changed or its answer having been lost, and the next Primary Replica holds it back until then: a 429 would say that nothing was appended. The same holds for a create, an alter or a drop answered 504: the change may still commit, and a get of the Collection says whether it did.

## 11. Errors

One body shape: `{ "error": { "code": "op_id_conflict", "message": "..." } }`. A failed batch adds `shards`, the per-Shard outcomes (section 9.2). The codes are the contract; the messages are for people and may change.

| Outcome | Status | Code |
|---------|--------|------|
| Body is not valid JSON, a `Content-Encoding` other than `identity`, an unknown member or query parameter, an invalid name or declaration, an undeclared field, a value that does not fit its field, a field sent in `fields` that is a vector or the reverse, a vector of the wrong shape or not finite, rows of a multi-vector field of the wrong dimensions, none or more than `max_vectors`, a Primary key repeated in a batch, a path parameter that is not UTF-8, a bad filter, `top_k` over its limit, a `page_size` of 0, a pagination token that was not issued for the request, a rescore without a clause, a rescore's query rows of the wrong shape, not finite or zero under `cosine`, a rescore `window` below `top_k` or over `text_index.max_top_k`, `SearchError::InvalidQuery`, a voter count other than 1, 3 or 5 (section 6.10) | 400 | `invalid_request` |
| What the engine refuses in a Batch, refused before it is appended where the Server can tell: an Op id that is empty, over 128 bytes or reserved, a Primary key over 512 bytes, more than 16 vectors in a document, a document over the engine's record limit; and `AppendError::Refused`, `InvalidVector`, `ReservedOpId`, `EmptyOpId` | 400 | `refused` |
| A search clause or rescore that names a declared field without the definition it reads; `SearchError::NotIndexed` | 400 | `not_indexed` |
| Missing or wrong key. The answer carries `WWW-Authenticate: Bearer` | 401 | `unauthenticated` |
| A document-and-search key on a call that needs a management key | 403 | `forbidden` |
| Unknown Tenant, or one the key may not act for; unknown or dropping Collection, as a Node that speaks for the Catalog says it (`docs/design/clustering-design.md` section 6.1); missing document; unknown or malformed Delete job id; a path that is no route | 404 | `not_found` |
| A method the path does not serve. The answer carries `Allow` | 405 | `method_not_allowed` |
| `AppendError::OpIdConflict`, a Delete job's Op id used with another filter | 409 | `op_id_conflict` |
| Collection name taken with another declaration; name still dropping; the Tenant's Collection limit reached | 409 | `collection_exists`, `collection_dropping`, `collection_limit` |
| An alter that declares a dropped field's name again; one that adds, changes or removes a vector definition | 409 | `field_dropped`, `vector_fixed` |
| In a cluster, a page of a search with `allow_partial` ranked without other Shards than its token's page was, fewer or more (section 6.7) | 409 | `coverage_changed` |
| A create of a replicated Collection, `data_replicas` above 1 or `search_replicas` above it, while the cluster level is below 0.0.4 (section 6.8) | 409 | `level_refused` |
| A body over its route's limit, more documents in a batch than `max_batch_documents`, a Shard's part of a batch over 64 MiB encoded, `BatchBytesTooLarge` | 413 | `too_large` |
| A write held by the Ingest throttle or an ingest budget for the whole ingest wait, on a replicated Shard those of its Primary Replica's Node and its group, or by the rate its writes are held to while a Data Replica is sent a Shard snapshot; a Delete job submit held by an ingest budget or that rate for it | 429 + `Retry-After` | `backpressure` |
| Request memory budget, search cap or pending-job cap not obtained | 429 + `Retry-After` | `overloaded` |
| `SearchError::IndexNotReady` (a definition some Shard is still building) | 503 + `Retry-After` | `index_not_ready` |
| In a cluster, a write's, a get's or a Delete job's Shard refused by every Node the Catalog routed it to for the ingest wait, or until nine tenths of the request deadline from the request's start if that comes first, or, at a Move's hand-over, until nine tenths of the request deadline (`docs/design/clustering-design.md` sections 6.1 and 8) | 503 + `Retry-After` | `shard_unavailable` |
| In a cluster, a search's Shard of several Data Replicas none of whose Replicas answered it, fresh or, with `allow_stale`, stale, by the end of the search's wait: the time replacing a lost Primary Replica takes, at most nine tenths of the request deadline (section 6.7). `Retry-After` only when a Replica of that Shard last refused it as not eligible, as one not fresh does | 503 (+ `Retry-After`) | `shard_unavailable` |
| A Shard that is not open, `AppendError::Failed`, `LogError::WriterStopped`, `SearchError::Closed`; in a cluster, a write's, a get's, a Delete job's or a search's Shard on a Node not reached (with `allow_partial`, a search's only with no Shard answering, or with a Shard lost after its clauses round and no time left to run it again, section 6.7), or a search's refused by the Nodes the Catalog routed it to for the ingest wait (`docs/design/clustering-design.md` sections 6.1 and 6.2); a search's round, a get or a Delete job's state, list or pending count that another Node takes and does not answer by nine tenths of the request deadline from the request's start, one bound for all its calls, logged with the Node, the op and the wait (a write's call is left to the deadline's 504, logged with the Node, the op, the Collection and the Shard once given up, at the deadline or with its client gone, each of a batch's parts so); a call refused naming a Catalog version this Node does not hold by nine tenths of the request deadline from the request's start, logged with both versions; a write or a Delete job on a Shard whose Move is under way, which its source refuses (`AppendError::NotPrimaryReplica`) | 503 | `shard_unavailable` |
| Admin port, a join refused: the Node holds a Collection or belongs to another cluster, the cluster keys differ, the Node was removed from the cluster, another Node is listed at its cluster address, or the Node runs a release earlier than the cluster level (section 6.10) | 409 | `join_refused` |
| Admin port, a vote not taken: the Node named leads, or the successor votes, is down, is far behind or is unknown, no Node may take the seat, or the call is made on a Node removed from the cluster (section 6.10) | 409 | `seat_refused` |
| Admin port, a Node not removed: it leads, is not draining, a Placement names it, it replaces a Data Replica, it is to be removed as lost and is not, or a Shard needs the copy it holds, the call is made on it or on a Node removed from the cluster, or no Node may take its seat (section 6.10) | 409 | `remove_refused` |
| Admin port, a Move not started: its destination is draining or holds a Replica of the Shard, the Shard has no Primary Replica, another Move of it is under way, or its source and destination do not record the same release or a pair the Catalog allows; `source` not the Primary Replica of a Shard of one Replica, or missing for a replicated Shard, or naming a Node holding no Replica of it; a replicated Shard replacing a Data Replica; a Move not cancelled: it is handed over; a Move's copy not promoted, the call confirmed or only asked: the Move is not at its catch-up, or its source is up as the Leader counts it, or runs: reached at its cluster address, answering as itself or not, or its Shard is replicated (section 6.10) | 409 | `move_refused` |
| Admin port, a Shard not reset, the call confirmed or only asked: a Node its Placement names is up as the Leader counts it, or runs: reached at its cluster address, answering as itself or not; a Move of it is listed; or the Node named is draining or down; or, replicated, a Node holds a Replica of it, or may (section 6.10) | 409 | `reset_refused` |
| Admin port, a join, a vote taken, a draining mark or a removal that the cluster did not answer: the Node named not reached, no Leader, or the voters changing (for a vote taken or a removal, through 30 s of asking again); a voter count, a raise of the cluster level, a create, alter or drop on a Node that knows or reaches no Leader, or that no Leader commits within 30 s, or on a Node removed from the cluster; any call naming a Collection that this Node does not list active, while neither it nor a Node it reaches within a second can say whether it exists, and an alter or a drop of one whatever the others say, on a Node that has yet to catch up since its start or hears no Leader (`docs/design/clustering-design.md` section 6.1); a create of a Collection that exists, an alter that changes nothing and a draining mark set already, where no Leader answers; a write, a search or a Delete job whose fields, or what else is checked with them, would be refused 400, on a Node that has yet to catch up since its start, hears no Leader or has yet to take up an alter of the Collection; a create while every Node is draining; a create committed whose Replicas on another Node are not open at nine tenths of the request deadline (the same create, sent again, returns once they are); a Move started whose source does not hold it at nine tenths of the request deadline; a Move's copy not promoted, the call confirmed or only asked, as no Leader answers or its destination does not answer the Seq it holds, or promoted and its destination not holding it at nine tenths of the request deadline; a Shard not reset, or not recovered, the call confirmed or only asked, as no Leader answers, or reset or recovered and its Node not holding it at nine tenths of the request deadline | 503 | `cluster_unavailable` |
| Admin port, a raise of the cluster level refused: a Node is recorded at a release earlier than the Node the call is made on, or with none (section 6.10) | 409 | `level_refused` |
| Admin port, a Shard not recovered, the call confirmed or only asked: it has one copy, its group goes on by itself, no Replica of it is left, a Node it names does not say what it holds and is not named lost, its Replica on a Node is not open, the Replica to keep halted and one that did not halt is left, a Node named lost is up as the Leader counts it or runs, or its Collection changed as the call was made (section 6.10) | 409 | `recovery_refused` |
| Admin port, a recovery refused: a Leader is reachable, a join is under way, a lost Node that is the Node itself or not in its Catalog, voters left that are a majority, a Node not named lost that does not answer or does not promise, a Node that holds a later Catalog, or a Node named lost that runs: reached at its cluster address, answering or not (section 6.10) | 409 | `recovery_refused` |
| The request deadline passed: a Batch handed to the writer with no outcome yet, or any other call still running; a write to a replicated Shard that may have been proposed once and is held back since, at nine tenths of it | 504 | `deadline` |
| Corruption, filesystem errors, a catalog write that failed. The cause is logged, not sent | 500 | `internal` |

`Retry-After` is in whole seconds. For `backpressure` it is the Ingest throttle's estimate of the delay, rounded up and at least 1, when the throttle held the write, the time until the next write's turn where writes are slowed for a Shard snapshot, and 1 when an ingest budget did. For `overloaded`, `index_not_ready` and a `shard_unavailable` that carries one it is 1.

There is no `unsupported` code. The engine reports `Unsupported` for what it does not implement, and the Server sends none of it; if it ever did, the answer would be `internal`. A rescore is implemented since thoth-ng-nre.7.

The checks run in this order: the key (401), the class of key (403), the Tenant (404), then the call. So a document-and-search key on a management call is answered 403 whatever Tenant the path names.

A `shard_unavailable` answer for a failed Shard is the last thing a failing Server sends: section 4.1 says how it then exits and is restarted.

## 12. Backpressure, limits and concurrency

- **Runtime.** A tokio multi-thread runtime. `append_batch_within` and `submit_delete_job` are async and awaited directly. `get`, search, fetch and the read of a Delete job's state do blocking file reads and run under `spawn_blocking`, as do the catalog write and the reconcile of a create, an alter and a drop. One piece of work stays on a worker thread: a batch's body is decoded there, tens of milliseconds at 16 MiB. That is a known shortcut, to move under `spawn_blocking` if ingest measurements show it starves other requests.
- **Ingest.** The engine already backpressures: a Batch waits on the Ingest throttle, then on the ingest bytes budget, then on the group-commit backlog (L10, L12). The Server turns a long wait into an explicit answer:
  - A write may wait on these for the ingest wait in all, `server.ingest_wait`, 1 s by default, so a brief pause costs the client nothing.
  - A write still waiting after that is refused with 429 `backpressure` and a `Retry-After` header giving the delay in whole seconds: the throttle's own estimate when the throttle held it, otherwise 1. The estimate is the time the throttle needs to admit the Batch at its current rate: a lower bound, not a promise. Nothing was appended, and the Op id is not remembered.
  - Once a Batch is handed to the Shard's writer, the Server waits for its outcome up to the request deadline. Past the deadline the answer is 504 and the outcome is unknown (section 10).
  - A write to a replicated Shard waits the same on its Primary Replica, whichever Node took the request, before it is proposed to the Replication group: for its turn, while writes are slowed for a Shard snapshot to a Data Replica (INVARIANTS.md RS5), on that Replica's Ingest throttle, on its group's budget, then on its Node's ingest bytes (INVARIANTS.md RS2, L10, L12; `thoth-ng-5eyq.129`). If the Primary Replica changes meanwhile, the write goes on to the next one under the same Op id and may wait there for the ingest wait again. One sent again that is committed already, or on its way, waits for none of it.
  - The write is not refused the moment the throttle engages. The throttle is a rate limit and most Batches pass at once while it is on; refusing them all would turn a slowdown into a storm of retries. An ingest wait of 0 gives that behaviour to whoever wants it.
  - This is engine change 7. It covers a put, a delete by Primary key and each Shard's part of a batch. A Delete job's command has its own entry point, bounded on the two budgets but not the throttle (section 6.6).
  - The configuration refuses an ingest wait at or over the request deadline: a held write would then be answered 504 before it could be answered 429.
- **Request deadline.** `server.request_deadline`, 30 s by default, bounds every call on the API port. A call still running then is answered 504 `deadline` and dropped. What it had started may still finish: a Batch with its writer commits, and a catalog change being written commits (section 10). A search dropped this way gives its place in the search cap back at once, while its blocking reads run to their end on their threads.
- **Search.** A search waits for one of the Engine's searching cores (`cpu.max_searching_cores`). Without a cap in front, a burst parks one blocking thread per waiting search per Shard. The Server caps the searches in flight at `server.max_searches_in_flight`, by default `server.searches_per_search_turn` (4) times the Engine's searching cores times the Nodes in the cluster, as the Node's Catalog lists them: 4 times the searching cores on a single Server. A search past the cap is refused at once with 429 `overloaded` and `Retry-After: 1`; it does not queue. A request that is refused for its content is refused before it counts. In a cluster each search round another Node sends takes a place in the receiving Node's cap too; it is never refused for want of one, but takes one while the places held are under twice the cap and otherwise waits, up to the request deadline, so only the Node that takes a search refuses it (`docs/design/clustering-design.md` section 6.2, `thoth-ng-yyyx.136`). That is why the default scales with the Nodes: a spread search holds a place on every Node it reaches, each call about 1/N of its work, and the cluster serves about N times one Node's searches, so at the same CPU a Node of N holds about N times the places of a single Server; a cap sized for one Node would refuse 429 at about 1/N of its CPU (`thoth-ng-yyyx.73`). The cap is read from the Catalog as each place is taken, so it follows Nodes joining and leaving; places held past a lowered cap are kept, and only new ones refused.
- **Request memory.** No engine pool counts a request being read and encoded. The Server has its own budget, `server.request_bytes`, 256 MiB by default, for the bodies of document writes: a put and a batch. A request takes its body's declared length before the body is read, or its route's limit when it declares none. A request the budget cannot hold is refused at once with 429 `overloaded` and `Retry-After: 1`. A batch is decoded one document at a time, so a request holds its body and its encoded Puts and no JSON tree. The budget sits beside `memory.engine_budget_bytes`, not inside it (INVARIANTS C2 is about the engine's pools).
  - The request holds its share until the call has answered, not until its Batches are handed to the engine: the engine does not say when that is. While its Batches commit, its bytes are therefore counted twice, here and in `memory.ingest_bytes`. That is a known shortcut. An operator sizing memory adds the two.
  - The budget must hold the largest request, so the configuration refuses a `request_bytes` under `max_document_bytes` or `max_batch_bytes`.
  - The other calls' bodies are not counted. Each is at most 2 MiB.
- **Limits at the door.** Body size, Primary key and Op id length, document count, `top_k`, filter depth and leaves, Shards per Collection, Collections per Tenant, with the engine's own limits as the ceiling.
- **No compression.** The Server does not decompress request bodies or compress responses. Decompressing a body needs its own guard against a small request that expands into a huge one; ingest over the network is measured first. A request with a `Content-Encoding` other than `identity` is refused with 400 `invalid_request`, whatever its body.

Defaults. Each is a setting under `server:` (section 4.2) unless the table says otherwise:

| Limit | Default | Setting |
|-------|---------|---------|
| Batch request | 16 MiB and 10,000 documents | `max_batch_bytes`, `max_batch_documents` |
| Single document request | 16 MiB | `max_document_bytes` |
| Any other request body | 2 MiB | none: the HTTP library's default |
| Request memory budget | 256 MiB | `request_bytes` |
| Ingest wait before a 429 | 1 s | `ingest_wait` |
| Request deadline | 30 s | `request_deadline` |
| Searches in flight | 4 (`searches_per_search_turn`) times the Engine's searching cores times the Nodes in the cluster | `max_searches_in_flight` |
| Delete jobs pending per Collection | 8 | `max_pending_delete_jobs` |
| `top_k` | 10,000 | the engine's `text_index.max_top_k` |
| Collections per Tenant | 1 | `max_collections_per_tenant` |
| Shards per Collection | 32 | `max_shards_per_collection` |

### 12.1 What a Shard costs

Measured on 2026-11-22 (slice 11, `thoth-ng-mzk2.11`) at `6289138`. The Server ran alone on plexsrv: an i7-8086K with 6 cores and 12 threads, 31 GB, NVMe, `performance` governor, engine defaults. The load generator was the bench's `api` workload, run from another machine on the same gigabit LAN (0.6 ms). Each Shard count got a fresh Server and one Collection of 1M documents from Cohere's Wikipedia set: text, a 1024-dim `inner_product` vector and a filter field. The workload is `thoth-bench/config/api-cohere.yaml`: 500k documents in a closed loop of 8 clients, the other 500k at 2,000 documents a second, then 60 s of searches with 8 clients and 60 s at 50 a second, an even mix of text, vector, hybrid and filtered. The Server was sampled once a second: threads, resident memory, open files and CPU. The scripts are in `thoth-bench/scripts/shard-sweep/`. The raw results, without the Server logs, are in `results-2026-11-22/` beside them, and `summarize.py` rebuilds the table from them.

| Shards | Threads, idle | Resident, idle with 1M docs | Open files, idle | Ingest, closed loop | Searches/s | Search p50 / p99 | Recall@10 |
|-------:|------:|-------:|------:|------------:|----:|-----------------:|------:|
| 1 | 30 | 462 MiB | 100 | 33.9k docs/s | 753 | 11 / 20 ms | 0.993 |
| 2 | 35 | 495 MiB | 177 | 36.3k docs/s | 482 | 17 / 30 ms | 0.995 |
| 4 | 45 | 513 MiB | 344 | 35.0k docs/s | 253 | 31 / 63 ms | 0.998 |
| 8 | 65 | 573 MiB | 576 | 34.5k docs/s | 143 | 53 / 112 ms | 0.999 |
| 16 | 105 | 666 MiB | 1,144 | 34.0k docs/s | 76 | 97 / 210 ms | 0.999 |
| 32 | 185 | 731 MiB | 2,255 | 32.0k docs/s | 7 | 1.1 / 3.0 s | 0.998 |
| 32, fixed | 185 | 837 MiB | 2,282 | 31.6k docs/s | 24 | 310 / 725 ms | 0.9995 |

What it says:

- **The resources a Shard holds are small.** Each Shard adds 5 threads, its log, seal, visibility, compaction and derived-worker threads, on top of 25 for the Server: 12 for the async runtime, 8 rerank readers, the trainer, trim and fjall's own. Its memory is about 0.1 MiB empty and about 9 MiB once it holds data. It adds about 70 open files at this size and almost no CPU at idle: 0.04 cores for 32 Shards. Under ingest and search, peak resident memory went from 506 MiB at 1 Shard to 794 MiB at 16. These figures do not limit the count: a machine like this one could hold hundreds of Shards.
- **On one machine, more Shards buy nothing and cost search.** Ingest stays at about 34k documents a second whatever the count. Every search goes to every Shard, and each Shard does nearly a whole search's work on its smaller share: the CPU was saturated at about 9.5 cores in every run. So search throughput is about 750 a second divided by the Shard count, and the median search takes about 10 ms per Shard. Recall rises slightly, as each Shard scans as much as one large Shard would.
- **32 Shards broke down, from an engine fault since fixed.** During the closed search loop, resident memory climbed from 0.6 to 6 GiB, the threads from 443 to 569, and 12 "slow malloc_trim" warnings were logged, yet the Server used only about 3.8 cores. The cause was the filtered searches, not the count (`thoth-ng-ds2.74`): the bench's filter matches one document in ten, about 3,100 per Shard at 32 Shards, under `vector.exact_filter_max_docs` (4,096), so each Shard compared its matches exactly, and that path read every match's whole block through the block cache: every block of every Shard, per search. It now reads each match's frame alone. The row "32, fixed" is the same sweep at `56bb716` with the fix: 24 searches a second, on the line of the counts below it, peak resident memory 1.0 GiB, no slow trim. A narrower filter or a smaller Collection would have met the fault at any count.

The ceiling is therefore 32, the largest count measured. It bounds what a Collection may ask of one machine; it is not a recommendation. The benefit of more Shards comes with clustering, when they spread over several machines; until then a Collection should keep the default of 1.

## 13. Metrics

`GET /metrics`, on the admin port, renders `Telemetry::snapshot()` in the Prometheus text format, version 0.0.4. The binary installs the engine's `Telemetry` as the global recorder at start, as the bench does, so every existing `thoth_*` series is exported with no change at its call site.

The Server adds its own through the same `metrics` facade, so they land in the same registry. All are built:

| Series | Kind | Meaning |
|--------|------|---------|
| `thoth_api_requests_total{route,status}` | counter | Requests served on the API port. `status` is the numeric code. |
| `thoth_api_request_seconds{route}` | histogram | How long a request took to serve. |
| `thoth_api_request_bytes` | gauge | The request memory budget in use, in bytes (section 12). |
| `thoth_api_searches_in_flight` | gauge | Places held in the search cap: the searches the Server coordinates and, in a cluster, the search rounds other Nodes send it. |
| `thoth_api_max_searches_in_flight` | gauge | The search cap in force: `max_searches_in_flight`, or its default for the Nodes the Catalog lists. Set at the start, at each Catalog change the Node applies and at each place taken. |
| `thoth_api_documents_ingested_total` | counter | Documents acknowledged by the document routes, as `GET /stats` counts them (section 6.9). |
| `thoth_catalog_version` | gauge | The version of the catalog the Server serves. |
| `thoth_collections_dropping` | gauge | Collections in the state `dropping`. |
| `thoth_cluster_voters_down` | gauge | On the Leader, the voters it has had no answer from for 3 seconds (section 6.10); 0 on every other Node, so the cluster's value is the maximum over its Nodes. Counted at each scrape. |
| `thoth_fs_read_bytes_total{kind,group}` | counter | Bytes the Engine read through its `Fs` (`FsFile::read_at`), by file kind and thread group. Logical bytes: page-cache hits count; fjall's PK directory does its own I/O and is not counted. |
| `thoth_fs_reads_total{kind,group}` | counter | Those reads, one per `read_at` call. |
| `thoth_fs_written_bytes_total{kind,group}` | counter | Bytes the Engine appended through its `Fs`, labelled the same. |
| `thoth_retention_pin_age_seconds{shard}`, `thoth_retention_pin_held_back_seqs{shard}` | gauge | The engine's, per Shard, set at each writer tick: the age of the Shard's oldest retention pin, by the Shard's clock, and the Packed Seqs past the lowest pin's Seq, which compaction may not take while it is held; 0 without a pin. A Move's source holds one from the Move's start (`docs/design/clustering-design.md` section 8), so a Move that stopped shows in both. |
| `thoth_api_shard_open{collection,shard}` | gauge | 1 for a Shard that is open and serving. 0 for one that did not open, failed, could not take an alter, or was closed by a drop or a stop (section 4.1). `collection` is the Collection's id; `shard` is the engine's Shard label, Tenant id, Collection id and Shard id. |

The `thoth_fs_*` series come from `CountingFs` (`thoth-engine/src/fs/counting.rs`), which the binary wraps around `RealFs`. `kind` is the file's, by its name when opened: `pack`, `pack_dir` (`.dir`), `log` (the active and sealing logs, and a Pack sealed in place through its writer's handle), `projection`, `vector_projection`, `rowset`, `text_index` (postings and lexicon), `filter_index`, `ivf_lists`, `codebook`, `tombstone_run`, `manifest` (`MANIFEST-*`, `CURRENT`), `text_spill`, `ivf_spill`, `other`. `group` is `search` for a thread inside a search's turn (`cores::Turn`, `cores::in_turn`), a rerank reader working for one (it reads in its caller's group), and the Server's fetch of a search's hits; otherwise the thread's name: `derived`, `compaction`, `log`, `seal`, `visibility`, `trainer`, and `other` for the rest (the tokio threads serving gets and puts, the catalog). Every series is registered at start, zero until read; a read adds to two atomic counters, no registry lookup.

The `route` label is the method and the route template the request matched, as `GET /v1/tenants/{tenant}/collections/{collection}/documents/{pk}`: never the raw path, so the series stay few. A request that matches no route is `unmatched`. A method outside GET, HEAD, POST, PUT, PATCH and DELETE is written `OTHER`, so a client cannot grow the series by inventing methods. A request refused for its key is counted like any other.

The series of a dropped Collection's Shards stay, at 0, until the Server restarts: the `metrics` facade cannot remove a series. An alert on a Shard at 0 should therefore also check that its Collection is still listed.

Rendering lives in `thoth-engine/src/telemetry.rs`, as `MetricsSnapshot::prometheus()`, because the bucket layout is private there:

- Counters and gauges render directly; the series key already holds sorted labels. Label values are escaped, and a character a metric or label name may not hold becomes `_`.
- A histogram has 1,024 log-linear buckets (64 powers of two, 16 steps each). Exported at one `le` per power of two, between its lowest and highest non-empty bucket, plus `+Inf`, `_count` and `_sum`: at most 66 series, usually under 20. Quantiles from `histogram_quantile` are then within a factor of two, coarser than the bench's 1/16. A bucket includes its upper edge, so a power-of-two `le` is exact.
- `_sum` is a running sum that `BoundedHistogram` keeps beside its counts and its max. It is striped over 16 cells, one picked per thread, and added up at the snapshot, so recording stays cheap under contention. Measured on the pattern of the hottest histogram, `thoth_get_seconds`, a record costs no more than before the sum on one thread and less on several, 396 ns down to 225 ns on 8 threads, because the same change stopped writing the max on every sample. One shared sum would have cost several times more.
- Known limits of the rendering: the highest `le` includes samples clamped down to it; a negative sample is counted but not added to `_sum`; the engine's `*_micros_total` and `*_millis_total` counters are not in base units.

## 14. Security

This is the first trust boundary the project has.

- Every listener binds to loopback by default. Exposing any further is an explicit configuration change.
- The cluster port takes one key, the cluster key, the same on every Node, read from `server.cluster_key_file` at start. Every call between Nodes sends it as `Authorization: Bearer <key>`; the listener hashes it and compares it with the hash of its own in constant time, and answers 401 before it reads the body. It travels in clear: the network between Nodes must be trusted, as between the proxy and the Server (TLS between Nodes is later work).
- A static key, sent as `Authorization: Bearer <key>`, required on every route of the API port. The Server keeps a BLAKE3 hash of each configured key, hashes the key a request sends and compares it with every configured hash in constant time. A request with no key or a wrong one is answered 401 with `WWW-Authenticate: Bearer`.
- Two classes of key. A **management key** is required to create, alter or drop a Collection and is accepted on every other call. A **document-and-search key** is accepted on every call except those three, where it is answered 403. The three are told by method and path: `POST .../collections`, and `PATCH` and `DELETE` on `.../collections/{collection}`.
- The line between the two is what a key changes. A document-and-search key changes and removes documents; a management key changes the Collection itself. So a document-and-search key may start a Delete job, the one that deletes every document included (section 6.6). Gating that call would protect nothing: the same key can match every document with an ordinary filter, and can destroy every document's content by overwriting it. Protecting against a leaked key is a job for scoped or read-only keys later, not for gating calls.
- Keys live in two files named in the configuration, `server.management_key_file` and `server.document_key_file`, one key per line. Both settings are required; the document file may be empty. Blank lines are skipped and the space around a key is dropped. A key in both files is a management key. Several keys per file are accepted, so a key can be rotated: add the new one, move the clients, remove the old one. The files are read at start, so each step takes a restart, and a file that cannot be read stops the start.
- The admin port takes no key in v1 and serves only metrics, stats and probes (section 4.1). Since clustering stage 1a it lists the Nodes without a key too, and its cluster operations, the join first, need a management key (section 6.10). Metrics name Tenants, Collections and Shards by id in their labels, so the port must not be reachable from outside the cluster's network.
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
- **Ids are derived, not counted.** Collection ids are UUIDv7. Job ids come from the Op id. A server-generated Op id is a UUIDv7. A pagination token holds its own position and seed. No request depends on a counter held by one process.
- **Field ids change only with the catalog** (section 7), so document writes never wait on cluster metadata.

**What v1 deliberately avoids:** `hash mod n` routing; assigning field ids while documents are written; any response that promises atomicity across Shards; sessions or other per-connection server state.

**What the engine already provides for it:** `ShardIdentity` and the Origin shard in every DocKey; per-Shard Op id deduplication; the Canonical log as the replication stream (storage design); Codebook versions agreed across a Collection's Shards, with a noted seam for the catalog.

**Known work for the clustering layer itself**, recorded so it is not mistaken for done: catalog consensus, placement and leader fencing, log replication, an internal shard service and its protocol, and cross-Shard BM25 statistics. The activation of a schema change across Shards is built (clustering design section 7.2).

## 16. Testing

- **Codec:** property tests that a document round-trips through payload and back, the number rule at the 64-bit edges, that a vector sent as base64 and as an array store the same, one test per row of section 6.1's table, and that the filter grammar round-trips through `encode_filter`.
- **Catalog:** create, alter, drop, reopen; a crash at every write point through the crash-injection filesystem, each followed by a reconcile that reaches the committed state. A drop interrupted at each step leaves nothing behind once reconciled: no file, and no keyspace in the Engine's Database. A conversion of a data directory of catalog files cut at every operation reopens converted, from the newest version, with no catalog file left.
- **Calls:** each against a real Engine in a temp directory, through the router or the coordinator functions, on Collections of one and of several Shards: put then get, a batch across Shards, a retry after a partial batch, delete then get, a Delete job to completion on all Shards, search after the Derivers catch up.
- **Backpressure:** a write held past the ingest wait gets 429 with `Retry-After` and appends nothing, and so does a Delete job submit; one that clears within the wait succeeds; an ingest wait of 0 refuses at once; a request the request memory budget cannot hold gets 429.
- **Search merge:** over the same documents, a Collection of several Shards returns the same vector hits as a Collection of one.
- **Search rounds by key:** the search suite (`search.rs`, `vector_rerank.rs`, `multi_vector.rs`) runs again as `*_by_key` binaries, every Shard's rerank, rescore and fetch by DocKey on a new view, as for a Shard on another Node (clustering design section 6.2); a candidate deleted after the clauses round is dropped by each later round.
- **Search spread over Nodes:** the same suite runs again as `*_spread` binaries, the Server the first of three Nodes in one process and each Collection spread over them, so every round of its searches, the rescore and the pages included, goes between Nodes (clustering design section 6.2, thoth-ng-yyyx.36).
- **Shard ops through the transport:** `THOTH_TEST_SHARD_TRANSPORT=1 cargo test -p thoth-server --tests` runs the whole suite again with every shard op a CBOR message through the in-memory transport (thoth-ng-yyyx.6); each op's messages round-trip and tolerate a field they do not know; a Node out of reach is answered 503 as an unavailable Shard.
- **Writes and gets across Nodes** (`tests/routing.rs`, `coordinator::route` tests): Nodes in one process on one in-memory network. A batch through any Node lands each part on its Shard's Node and lists each Shard's outcome, and any Node gets what another wrote; a put or a batch retried through other Nodes returns its first outcome, counted once; a Node cut off answers 503 for that Shard's part and for a get, and the batch retried through a Node that reaches it converges; a Node whose Catalog lacks the Shard refuses naming its version, and a write it keeps refusing answers 503 once held for the ingest wait; a write routed from a stale Catalog is refused, waits for the version named and lands where it places the Shard. A seeded simulation writes and reads through random Nodes among partitions, lost messages, a restart and a power cut, and a reference model finds no acknowledged write lost.
- **Several processes** (`tests/processes.rs`, `cargo test -p thoth-server --test processes`, a few seconds): Servers started as the real binary, each on a temporary data directory with its key files, its three listeners on loopback ports the system picks, read back from its `the Server listens` log line; stopped with SIGTERM and a clean exit, and killed if the test fails first. Two Servers, one joined to the other, list the same Nodes; over the real transport a call without the cluster key or with another is refused, a message with a field this release does not know is answered, and a Node holding another key is refused the join; a Server restarted on another port, alone or joined to another and not leading, is listed at its new address and serves; a search through a Node whose Codebook thread opened its connection to the Node training the Codebooks, by copying it, answers.
- **Pagination:** on an unchanging Collection, the pages of a search joined together equal the same search without `page_size`, for text, vector and hybrid searches, and the pages of an empty search hold no document twice; a token sent with other parameters is refused.
- **Empty search:** two calls return different sets, every returned document is live, and none is returned twice in one set.
- **Delete jobs:** the count is the documents live and matching at the cut; both ways of deleting every document empty a Collection and keep the documents put afterwards; a job no worker has consumed reads `pending` and is not listed; a submit past the pending cap is refused.
- **Alter:** a text and a filter definition added over documents holding other values reach `active`, and those documents are not matched by them.
- **Keys and lifecycle:** every call needs a key and the three management calls a management key; a call past the request deadline is answered 504; a Shard that cannot open leaves the Server alive and not ready; a failed Shard ends the Server non-zero.
- **HTTP:** the error rows of section 11 through the router, without a socket, with every response checked against the OpenAPI file.
- **Metrics:** the rendered text parses, and a known counter and histogram come out with the right values; the real binary serves `/metrics`.
- **Stats:** the window math against explicit times: empty, up less than a window, full windows, buckets left stale by a gap, the oldest second's share of the 10 s window. Through the routers, a batch, a put and a retry of each with the same Op id count each document once, a delete counts nothing, every rate is positive, and `/metrics` agrees.
- **Failures** (`tests/failures.rs`): a batch of which one Shard's append fails answers 503 with each Shard's outcome and stops the Server; a read the filesystem fails answers 500 `internal`, logging the cause, without failing the Shard; a drop step that fails leaves the Collection `dropping`, its name answering 409 `collection_dropping`, the Server ready, and the next start finishes it; more fields than a Schema holds and more vectors than a record holds are refused. A Delete job pending at a restart runs after it; one the Shards can no longer decode aborts and deletes nothing. The binary exits 2 on bad arguments or configuration.
- **Coverage** is measured with `cargo llvm-cov -p thoth-server`: 98% of lines on 2026-11-20.

Not covered by a test, each for a stated reason:

- A 429 from the Ingest throttle over HTTP. The Server tests reach 429 through the group-commit backlog; the throttle's own path is covered by the engine's tests and by a unit test of the mapping.
- `index_not_ready` over HTTP: it needs a race that a test cannot hold still. The search cap's 429 is reached over HTTP only in a cluster, where `tests/routing.rs` holds a search's round still on the in-memory network.
- How a Delete job known to only some Shards reads is unit-tested, not driven end to end.
- A stop while a drop waits for a call in flight, and the requests a graceful stop drops at the deadline: both need a call held still at the right moment.
- The refusals the Server's own checks come first to: the engine's `NotIndexed` and Batch refusals, a record over 64 MiB, a Shard's part of a batch over the Batch limit (the request limits are 16 MiB), and an alter past 65,536 field names.
- The removal of an empty directory at the end of a drop. The engine's `Fs` seam removes files, not directories, so that one step goes around it and the crash-injection filesystem cannot cut there.

## 17. Implementation slices

Each is a child issue of the epic, filed on 2026-11-19: slice `n` is `thoth-ng-mzk2.n`. Slice 1 blocks slices 2, 7, 8 and 11; slice 2 blocks slices 3, 4, 5, 6 and 9; slice 4 blocks slice 10.

Slices 1 to 10 are built and merged into `feat/api-layer` as of 2026-11-20. Slice 11 is open. Each issue's notes record what its slice chose where this document was silent.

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
11. Benchmark what a Shard costs in threads and memory, and set the Shards-per-Collection ceiling from it: 32 (section 12.1).

Slices 3, 4, 5, 7, 8 and 10 touched `thoth-engine`. Each engine change is additive and was made on `feat/ds2-storage-engine` as its own commit, and reached `feat/api-layer` by merging that branch.

## 18. Open points

The questions of earlier drafts are answered and recorded in section 2. The points that draft 0.10 left to the slices are settled, and each is now described where it belongs:

- **The bounded append** (engine change 7) is designed and built, with the delay the throttle estimates for `Retry-After` (sections 4 and 12).
- **The delete-everything filter.** The engine's filter encoding and its limits accept an empty `and`; a test pins it (section 6.6).
- **Who may delete every document.** A document-and-search key, as for any Delete job (section 2, 2026-11-20).
- **The random set** (engine change 6) is designed and built: how rows are drawn across Segments of different sizes, and what it costs on a Shard with many Dead revisions (section 9.3).
- **A filter definition added over stored values that do not fit.** Backfill skips them, as for a text definition; a test pins it (section 6.8).
- **The cost of a page** at `top_k` 10,000 is known from the code (section 6.7). It is not measured.

What is left:

- **Beyond 32 Shards.** Not measured. Submitting a Delete job to one Shard after the other costs up to 32 commit waits at the ceiling.
- **The ingest wait.** Whether 1 s is the right default is for the ingest benchmark over the network to say.
- **A page's cost, measured.** No cap limits how many pages a client walks at a large `top_k`. A measurement should say whether one is needed.

Known shortcuts in the code, each marked `shortcut:` where it lives and described in the section named:

- The request memory budget is held until the call answers (section 12).
- A batch's body is decoded on a worker thread (section 12).
- The pending-job cap counts only the jobs the manifests hold, and a Delete job is submitted to one Shard after the other (section 6.6).
- A drop left unfinished runs at start before the Server serves (section 6.8).
- A percent-encoded Tenant name is not found (section 5).
- The search's view is an in-process handle (sections 4 and 9.3).
- The last step of a drop, removing an empty directory, goes around the `Fs` seam (section 16).

Ideal states that v1 does not reach, recorded so they are not lost:

- Declaring a dropped field's name again, through an engine change that gives the name a fresh field id.
- A finished Delete job's filter, kept the way its count and finish time are.
- A true snapshot across the pages of a search.
- Vectors returned as base64, as a request option, for bulk export.
- An exactly uniform random set across Shards of unequal size.
- Scoped or read-only keys, as the protection against a leaked key (section 14).
- A dropped Collection's Shard series removed, not left at 0 (section 13).

## 19. Glossary additions

Added to `GLOSSARY.md` on 2026-11-19, under "Serving":

- **Server**: the process that hosts one Engine and listens for clients. The glossary reserves **Engine** for the in-process host and lists "server", "node" and "instance" as words to avoid for it; the Server is a different thing, the process around it. "Node" stays unused until the clustering layer, where it will name a member of a cluster.
- **Catalog**: the versioned record of which Collections exist, their ids, state, Shards and hash ranges, fields and Index definitions. Already referred to in code comments and the storage design.
- **Field** (declared): a named top-level member of a document that the Collection's declaration lists.
- **Coordinator**: the part of a request's handling that is not local to one Shard.

Decisions in section 2 that will deserve an ADR once this document settles: HTTP/JSON as the contract, hash-range routing, declared fields, the catalog as a sequence of versions.

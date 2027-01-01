# thoth architecture

A map of the thoth Server and engine as the code on `main` builds them: the components, what
each one is responsible for, what it owns (threads, files, memory), how they connect, and how a
request or a background job flows through them. It is a map, not a specification: the reasoning
lives in the ADRs and design documents it links to, and the code is the source of truth. If this
page and the code disagree, the code wins.

Related pages: `Hybrid_Search_Engine_Storage_Document_Design_v0_3.md` (the storage design),
`docs/design/api-layer-design.md` (the Server), `docs/adr/` (decisions 0001 to 0015),
`docs/operations/configuration.md` (every option), `docs/performance/workload-sensitivities.md` (what bounds each
workload), `docs/vector-search-primer.md` (IVF and PQ in plain terms) and `INVARIANTS.md` (the
rules each subsystem keeps; grep it by section). Domain terms are used as `GLOSSARY.md` defines
them.

## 1. Overview

thoth is a single-process hybrid search Server. A client stores JSON documents in a Collection
and searches them with BM25 text, nearest-neighbour vectors (IVF lists of PQ codes, reranked
against the raw vectors), filters, or a hybrid of text and vector fused by reciprocal rank
fusion (RRF). Documents are durable once the Canonical log has synced them; everything a search
reads (Segments, their indexes, the Visibility generation) is derived from the log in the
background and published through a per-Shard manifest.

### The crates

| Crate | What it is | Depends on |
|---|---|---|
| `thoth-format` | On-disk formats: log records and frames, Packs, payloads, Projections, Rowsets, index files (postings, bitmaps, docvalues), IVF lists and Codebooks, PQ, tombstone runs, the field dictionary, format limits. Pure encode/decode; no I/O. | nothing in the workspace |
| `thoth-engine` | The storage and search engine as a library: the Engine, Shards, the Canonical log, manifests, derived state, text, filter and vector search, visibility, memory and CPU pools. No network code. | `thoth-format` |
| `thoth-server` | The `thoth-server` binary and its library: HTTP API, admin and cluster listeners, Coordinator, catalog, Shard hosts, document codec. | `thoth-engine`, `thoth-format` |
| `thoth-bench` | Benchmark and gate harness (`thoth-bench`), not part of a running Server. It holds its own copy of the Shard wiring (`ShardRig`, `thoth-bench/src/soak.rs`) and the ANN prototypes of ADR-0011 (`thoth-bench/src/ann/`). | all three |

The dependency direction is one way: `format <- engine <- server <- bench`.

### The whole system

```text
  clients                    Prometheus, probes         other Nodes
     |  HTTP/JSON, Bearer key     |  no key                  |  HTTP/2, CBOR, cluster key
     v                            v                          v
+------------------+     +-------------------+     +---------------------+
| API listener     |     | admin listener    |     | cluster listener    |
| http.rs router   |     | admin.rs router   |     | transport/http2.rs  |
+--------+---------+     +---------+---------+     +----------+----------+
         |                         |  /readyz /stats /metrics  |  Raft messages, joins
         v                         v                           v
+--------------------------------------------------------------+
| Coordinator (coordinator.rs)                                 |
|   catalog snapshot (CatalogStore)   keys, budgets, stats     |
|   hosts: Collection id -> CollectionHost                     |
|            field dictionary + Codec + one ShardHost per Shard|
+------------------------------+-------------------------------+
                               |  shard_ops.rs: append, get, search_clauses,
                               |  rescore, fetch, submit_delete_job, ...
                               v
+--------------------------------------------------------------+
| ShardHost (host.rs), one per open Shard                      |
|   Shard | Searcher | VectorIndex per vector field | Derived- |
|   (log) | (text +  |                              | Worker   |
|         |  filter) |                              |          |
+------------------------------+-------------------------------+
                               |
                               v
+--------------------------------------------------------------+
| Engine (log/engine.rs), one per process                      |
|   fjall Database: every Shard's ops / pk / vis keyspaces     |
|   ingest budgets, caches, compaction and index-build pools,  |
|   indexing and searching cores, rerank readers, trainer      |
+------------------------------+-------------------------------+
                               |  Fs seam (fs/)
                               v
  data_dir/  node-id  raft-log  raft-snapshot  directories/  collections/{id}/fields/
             collections/{id}/shard-{n}/  (log, Packs, manifest, derived, indexes)
```

## 2. The Server

`thoth-server/src/lib.rs` lists the modules: `admin`, `http`, `coordinator`, `codec`, `filter`,
`shard_ops`, `shard_service`, `file_copy`, `transport`, `raft`, `stats`, `host`, `catalog`, `config`. The behaviour of every call is specified in
`docs/design/api-layer-design.md`; `thoth-server/openapi.yaml` is the HTTP contract.

### 2.1 Process, start and stop

- **Binary.** `thoth-server <config.yaml>` (`thoth-server/src/main.rs`). It parses the YAML
  (`config.rs`: an `engine:` section, the engine's `EngineConfig`, and a `server:` section,
  `ServerConfig`), installs JSON line logs (`json_logs`, at the levels `THOTH_LOG` names, INFO
  by default) and the global metrics recorder
  (`Telemetry`), and runs `Server` on a tokio multi-thread runtime.
- **Start** (`Server::bind`, `Server::serve`): bind the listeners, the cluster listener only
  when `server.cluster_key_file` is set, so a bad address fails first, and log the addresses
  bound ("the Server listens"); serve the admin router at once, and the cluster listener with
  the cluster key read; then, on a blocking thread, `Coordinator::open` (or `open_in`, on the
  cluster listener): read the key files, `Engine::open` at `data_dir/directories`,
  `CatalogStore::open`, and reconcile every Collection placed on this Node; `open_in` then
  starts the thread that reconciles after each change the Node applies (`Coordinator::follow`).
  Only then does the API router serve.
  `/livez` passes from the first moment, `/readyz` only once the Coordinator is open, every
  Shard is open, every Replica has read back its Replication WAL, and every Data Replica
  restarted has caught up with its group, waited for 5 minutes at most (`Groups::returning`).
- **Stop.** On SIGTERM the Coordinator records `Stop::Terminated`; readiness fails, the API
  listener stops accepting, requests in flight get up to `server.request_deadline`, then
  `Coordinator::close` drops every host so each Shard's writer drains its queue: the replicated
  Shards' hand-overs, Replica stops and closes are cut at 20 s from the close's start
  (`CLOSE_WITHIN`), each Shard closing once its own Replica let go of it; a Shard of one copy
  drains whole and a Move's pin publish ends, unbounded. Exit 0.
- **A failed Shard.** A shard op that meets a failed writer (`ApiError::ShardFailed`) records
  `Stop::ShardFailed` (`Coordinator::failed`): the Server stops as on SIGTERM and exits non-zero,
  so its supervisor restarts it and the engine's open path recovers the Shard. The Server never
  reopens a Shard in place. In a cluster it is the Node holding the Shard that stops, whichever
  Node the request came through.
- **A Shard that cannot open** at start does not stop the process: it is listed in
  `Coordinator::not_open`, `/readyz` answers 503 naming it, and every API call answers 503
  `shard_unavailable` (`Coordinator::serving`).

### 2.2 Listeners and routers

- **API port** (`server.api_bind`, `http.rs`, `router`): routes under
  `/v1/tenants/{tenant}/collections/...` for Collections, documents (single and batch), Delete
  jobs and search. A handler only parses, calls one Coordinator function and maps the result.
  Middleware, outermost first: `in_request_span` (request id, `thoth_api_requests_total`,
  `thoth_api_request_seconds`), `authorize`, `within_deadline` (504 past
  `server.request_deadline`), `identity_encoding_only`. Document routes add a body limit and
  `within_request_bytes` (section 2.6). `ApiError` maps to one status and code (`status`) and,
  for 429 and some 503s, a `Retry-After` header (`retry_after`).
- **Admin port** (`server.admin_bind`, `admin.rs`): `/livez`, `/readyz`, `/stats` (`ApiStats`,
  `stats.rs`), `/metrics` (the `Telemetry` snapshot as Prometheus text) and `GET
  /cluster/nodes` (the Catalog's Nodes and cluster level, and which the Leader counts down), read-only and
  without a key; `POST /cluster/join` (`Coordinator::join`), `POST
  /cluster/nodes/{id}/unseat` (`Coordinator::unseat`) and `POST /cluster/recover`
  (`Coordinator::recover`, `catalog/recover.rs`: one surviving Node made the only voter), with a
  management key.
- **Cluster port** (`server.cluster_bind`, `transport/http2.rs`, `Http2::router`), bound only
  with a cluster key: `POST /` over HTTP/2 without TLS, a CBOR message to this Node's handler
  (`shard_service::handler`: a shard op, a `ShardOp` message, answered by the Coordinator once
  it is open; anything else to `file_copy::handler`: a chunk of a file the Node offered; and
  anything else to `raft::handler`: Raft messages, refused when sent under an earlier
  recovery's term; joins; a recovery's ask for a promise; and a vote taken away or the Nodes
  down, asked of the Leader) and its
  CBOR answer. 401 unless the call sends
  the cluster key as `Authorization: Bearer <key>`, checked before the body is read (at most
  `MAX_MESSAGE_BYTES`); 503 until the Raft group serves.

### 2.3 Authentication

Keys are read at start from `server.management_key_file` and `server.document_key_file`, one per
line, and kept only as BLAKE3 hashes with their `KeyClass` (`read_keys`, `Coordinator.keys`).
`Coordinator::authenticate` hashes the `Authorization: Bearer <key>` value and compares it with
every configured hash. The cluster listener does the same with the cluster key
(`server.cluster_key_file`, `read_cluster_key`), which the Node's own calls send.

| Key class | Accepted on |
|---|---|
| `KeyClass::Management` | every call; required to create, alter or drop a Collection (`needs_management_key`) |
| `KeyClass::Document` | every call except create, alter and drop |

`Coordinator::may_act_for` is the Tenant resolver: in v1 every key acts for the one Tenant of
`server.tenant`; any other Tenant name is not found.

### 2.4 The Coordinator

`thoth-server/src/coordinator.rs` and `coordinator/` (`alter.rs`, `codebooks.rs`,
`delete_jobs.rs`, `dropping.rs`, `route.rs`, `search.rs`). The part of a request's handling that is not local to one Shard:
look up the Collection, encode, route, fan out, merge. Each call is a plain async function over
plain structs; it never touches a `Shard` directly, only through `shard_ops.rs`.

What `Coordinator` owns:

| Field | What |
|---|---|
| `engine: Engine` | the process's one Engine |
| `catalog: Arc<CatalogStore>` | the catalog and its in-memory snapshot |
| `hosts: Mutex<HashMap<Uuid, Arc<CollectionHost>>>` | the hosted Collections: on a Node of a cluster, over the Shards placed on it |
| `service: Arc<ShardService>` | the shard ops of the hosted Shards, as other Nodes call them |
| `not_open: Mutex<Vec<NotOpen>>` | Shards that are not open, and why (readiness) |
| `changes: Mutex<()>` | held across a catalog change and its reconcile, and across each reconcile: changes are serial |
| `codebooks` | wakes the Codebook thread after each change the Node applies |
| `keys` | key hashes and classes |
| `stop: watch::Sender<Option<Stop>>` | why the Server stops, once it does |
| `searches: Semaphore` | the searches-in-flight cap |
| `stats: Arc<ApiStats>` | uptime, documents ingested, searches answered |

Routing: `Collection::shard_of` hashes `BLAKE3(collection_id ‖ pk)`, reads the first 8 bytes
big-endian and finds the Shard whose `ShardRange` holds it (`catalog.rs`, `shard_ranges`: `n`
equal contiguous ranges). A write's or a get's Shard then goes to the Node holding its Primary
Replica in the Catalog snapshot the request read (`coordinator/route.rs`, `Coordinator::primary`;
a Node alone in its Catalog too, `holds_primary`): a `shard_ops` call when that is this Node,
a `ShardClient` message to its cluster address otherwise, carrying the Shard's Primary term. A
Node holding none of the Collection's Shards encodes with a codec of the Catalog's declaration
(`Coordinator::codec`). The receiving Node's `ShardService` refuses a call for a Shard whose
Primary Replica it does not hold at that Primary term, or whose Replica holds a later Primary
term (`fenced`), with `ApiError::Misrouted(version)`; the caller waits until its Catalog holds
that version and sends once more, then routes again from its newest Catalog after pauses
growing from 10 ms to half a second (`thoth-ng-yyyx.117`) until the ingest wait has passed,
never past nine tenths of the request deadline (`Coordinator::served`, `route_again`),
answering 503 with `Retry-After`; while that Catalog lists the Shard's Move at its catch-up,
whose hand-over refuses the call, until nine tenths of the request deadline from the request's
start (`thoth-ng-yyyx.69`). A Delete job's ops go the same way (`Coordinator::on_primary`), and a search's
rounds are held alike.
A search groups the Collection's Shards by the Node holding an in-sync Replica of each
(`Coordinator::search_route`, this Node first): this Node's are a function call through pinned
views, and each other Node gets one `Search`, `SearchRandom`, `Rerank`, `Rescore` or `Fetch`
message per round naming its Shards and their Primary terms, refused by a Node not holding an
in-sync Replica at that term (clustering design section 6.2). The vector clause's rerank keeps
the Collection's best candidates and sends each Node its part (`Coordinator::rerank_once`); the
fusion runs once, here; the rescore sends each Node its part of the fused window, the same round
by key (`Coordinator::by_key`).

Codebooks (`coordinator/codebooks.rs`, clustering design section 7.3): a Node's thread
`thoth-trainer-codebooks`, started with the reconcile thread (`Coordinator::follow`), looks at
start, after each change the Node applies and every `vector.trainer_interval`. For each vector
definition of a Collection with a Replica here it installs the version the Catalog names
(`Collection::codebooks`) on each Replica below it, from its copy in `data_dir/codebooks/`, or
copied from the Node that trained it, else another placed on the Collection, a source another
follows given up on after about `server.request_deadline` (`file_copy::fetch_within`); and on
the Node that trains the Collection's Codebooks (`Catalog::trainer`: the one holding the
Primary Replica of Shard 1), it asks each Replica what it holds (`ShardRequest::VectorHeld`:
entries, floor, a lost Codebook, a drift; again once the Collection or its own Shard 1
changed, or after a back-off up to 64 looks), and when the first version or a retrain is due,
samples each (`SampleVectors`) and trains (`VectorIndex::train_version`, under one index-build
worker's share taken before the samples are asked), writes and offers the file and commits
`Change::Codebook`.
Each Node removes the files of versions below the one named once its Replicas hold them, and
those of a definition an alter dropped. The
Engine's own `thoth-trainer` thread does not run on a Server, whose vector handles it opens
with `vector.trainer_interval` 0 (`host.rs`): every Collection retrains through the Catalog.

### 2.5 The catalog

`thoth-server/src/catalog.rs`. The versioned record of the Nodes and of which Collections
exist: `Catalog` (`version`, `nodes`, `collections`), each `NodeRecord` with its addresses
(`NodeAddr`), state and whether it votes, each `Collection` with its Tenant, name, UUIDv7 id,
`CollectionState` (`Active` or `Dropping`), `ShardRange`s, declared fields (`FieldDecl`: text
analyzer, filter, vector or multi-vector), dropped field names and the version that last
changed it.

- **Changes:** a `Change` (create, alter, drop, a Node's report that it dropped its Replicas,
  a Move's start, among others) is one entry of the Catalog's Raft log (`raft.rs`), applied by
  `Catalog::apply`, which checks it against the Catalog it applies to
  and answers the version it made or why it is refused. The version is the count of changes
  applied. The membership sets `nodes`: a membership entry that changes them counts, except the
  first, which records the Node that started the cluster; a blank entry does not. A Server is a
  cluster of one Node, its only voter, initialized at its first start (`CatalogStore::open`),
  which elects itself at once.
- **Joining** (`catalog/join.rs`, `CatalogStore::join`): the Node asks the Node named (a
  `raft::Join` through the `Transport`, which refuses it unless the two Nodes hold the same
  cluster key) whether its cluster would add it (not a member already), checks it holds no
  Collection, marks the join in `data_dir/join`, drops
  its own `raft-log` and `raft-snapshot`, marks that done, starts an empty Raft group, and asks
  again to be added: the Node named adds it as a non-voter if it is the Leader, or passes the
  request to the Leader. It returns once the Catalog it applies lists it, and removes the
  mark. A start that finds the mark finishes the join. A converted directory's snapshot is
  never left beneath an unpurged log, so a Node that joins is sent the snapshot, not only the
  log after it.
- **Voters** (`raft.rs`): on the Leader, `seat_voters` seats the voters the applied Catalog
  says (`Catalog::voters`): Nodes promoted in join order up to the voter count, and past it,
  after `CatalogStore::set_voter_count` commits a lower one, the voters that joined most
  recently demoted, the Leader keeping its seat. Liveness is the Leader's openraft progress (`raft::seen`): a Node is
  down after `DOWN_AFTER` (3 s) without acknowledging a heartbeat or append, far behind past
  `FAR_BEHIND` (100) missing entries. `CatalogStore::unseat` sends a `raft::Unseat` to the
  Leader, which picks the successor (`raft::successor`, pure) and replaces the voters in one
  `change_membership_if`, retaining the Node that lost its vote as a non-voter. Any Node asks
  the Leader for the Nodes it counts down (`CatalogStore::down`) for the Node listing; the
  Leader's `thoth_cluster_voters_down` is set at each scrape.
- **The cluster level** (`Catalog::level`, a `Level`: a release's `major.minor.patch`): the
  earliest release every Node runs (`docs/design/clustering-design.md` section 13.5). On the
  Leader, `seat_voters` also proposes `Change::RaiseLevel` once `Catalog::level_due` says every
  Node's recorded release (`NodeAddr::release`) is at or above it, only while its log ends at the
  entry it read its Catalog at (`raft::write_at`), as `raft::join` proposes a join; a Node that starts its
  cluster raises its own at version 0, which makes no version. With
  `server.raise_cluster_level: manual` neither does: an operator raises it with `POST
  /cluster/level` (`CatalogStore::raise_level`), which the Leader makes as its own, at its own
  release (`raft::raise`), and `GET /cluster/nodes` lists `level_due`. Once a level is set,
  `raft::join` refuses a new Node, and a member's record at its start, of an earlier release
  (`Catalog::refuses_release`), and `CatalogStore::open` fails a Node's start with
  `CatalogError::ReleaseRefused` while its Catalog holds a level above its release: the one its
  data directory holds (`raft::held`), before its Raft group runs, then the one it applied once
  caught up; a running Node that applies one stops (`Coordinator::follow`,
  `Stop::ReleaseRefused`). `Catalog::at_least` is the check that comes before anything an
  earlier release cannot read is proposed, set or sent.
- **On disk:** `data_dir/node-id` (the Node's UUIDv7, made at its first start),
  `data_dir/raft-log` (the vote and the log) and `data_dir/raft-snapshot` (the applied Catalog,
  every 100 changes), each written whole behind its CRC-32C to `.tmp`, synced, renamed,
  directory synced, through the engine's `Fs`; and `data_dir/raft-committed`, how far the log is
  committed, written before each batch of entries is applied and synced by nothing, up to which a
  start applies the log again (INVARIANTS RG6). The log write keeps the crash points of the
  catalog files it replaced (`catalog.synced`, `.renamed`, `.dir_synced`). A data directory of
  before (`catalog-{version:06}` files, JSON behind a CRC line) is converted at its first
  start: its newest readable version becomes the first `raft-snapshot`, then the files are
  removed.
- **In memory:** `CatalogStore::snapshot` returns the applied `Arc<Catalog>`;
  `CatalogStore::commit` writes the change to the log and returns once it is applied. Raft's
  tasks run on a runtime of their own (`thoth-catalog`), so a commit blocks its caller as the
  file write did. A failed write stops the Raft group, so every later change fails until
  restart.
- **Reconcile** (`Coordinator::reconcile`, idempotent; clustering design section 5.3): at
  start for every Collection with a Shard the Catalog places on this Node (a Node alone in its
  Catalog too: a single Server's places every Shard on it), and after every change (`reconcile_placed`, under
  `changes`) for each active Collection changed since the Node's reconciled version: within the
  request for a change the Node makes, and on the `thoth-reconcile` thread (`follow`) for each
  batch of entries the Catalog's state machine applies, which it signals
  (`CatalogStore::watch_applied`). The Node then records the version of the Catalog it read as
  its reconciled version (`CatalogStore::report_reconciled`), while every Shard is open, the
  Replicas of a Collection of before waiting for the Catalog to record its field dictionary
  aside: until then they are not opened, and the Node is not ready (`/readyz` names them under
  `waiting`). Its reports to the Catalog (`report_placed`: `Change::IndexesActive`,
  `Change::HeartbeatInUse`, `Change::FieldDictionary`) commit after it, out of `changes`, each made only from a Catalog the Node reconciled to, as
  the Catalog does not check that every Replica a Node holds has a definition Active; each other
  change made under `changes` waits 10 s at most for its commit (`CHANGE_WAIT`), so a create, an
  alter or a drop sent through a Node never waits behind a report its Node has yet to apply
  (`thoth-ng-5eyq.69`); a change a request makes waits for `changes` and for its commit no later
  than nine tenths of the request deadline either, then answers 503 `cluster_unavailable`, so one
  queued behind others made through the same Node is answered within its deadline, nothing
  proposed when `changes` came too late or under 100 ms were left for its commit
  (`Coordinator::changes_by`, `Coordinator::commit_by`, `thoth-ng-5eyq.26.13`). A create asks each other Node placed for it (`CatalogStore::unreconciled`, the cluster
  listener's `Reconciled` message) until nine tenths of the request deadline, then answers 503
  `cluster_unavailable` with the change committed. For an active Collection, write the local
  copy of its field dictionary
  (`FieldDictionaryStore`, `data_dir/collections/{id}/fields/`) from the Catalog's `field_ids`,
  which the change declaring a field assigns (`local_dictionary`; a Collection of before's
  Replicas wait, unopened, for the Catalog to record its local copy, which `record_dictionaries`
  commits among the reports, `Change::FieldDictionary`, asked again while no Catalog Leader
  commits it, and open at the reconcile of that change, `thoth-ng-5eyq.69` and `.79`), take the declared fields'
  ids from the Catalog, open each Shard placed on this Node through `ShardHost::open` and bring
  its Schema into line (`host::align`); a Collection with no Shard here is left alone, and a
  Node that does not hold a Collection of before's local copy never records it. A hosted
  Collection after an alter is realigned (`realign`) and gets a new
  `CollectionHost` with the new codec over the same Shards. Each hosted Shard is then held as
  the Catalog's Moves ask (`Coordinator::hold_moves`, `coordinator/moves.rs`): one a listed
  Move takes from this Node holds the retention pin `move-{id}` and goes on taking writes; one
  the Catalog names the Primary Replica takes writes, but for a Move's source fenced for its
  hand-over; every other pin is released (INVARIANTS MV4). A Move's destination opens
  nothing while the Move is at its bootstrap (`ShardRange::hosted_on`): `bootstraps` claims the
  Move and a `thoth-move` thread copies the Shard (`coordinator/bootstrap.rs`), asking the
  source for an export (`ShardRequest::ExportShard`, answered by the source's Coordinator, which
  holds a snapshot of the keyspaces and offers its Manifest's files), importing the keyspaces and
  the frames streamed from the source (`ShardRequest::ExportPart`) and each file checked, two
  at a time (`Engine::import_shard`, `file_copy::fetch`), then committing
  `Change::MoveBootstrapped`; its reconcile then opens the Replica beside those the Collection
  has here (INVARIANTS MV5). The same thread then follows the source's log
  (`coordinator/catch_up.rs`): it asks for the frames past what its Replica holds
  (`ShardRequest::ShipLog`) and appends them as they are (`Shard::append_shipped`), and the
  source moves the Move's pin to follow what it holds (`Shard::follow_retention_pin`;
  INVARIANTS MV8). Then it hands the Shard over (`coordinator/hand_over.rs`): once the Replica
  holds the log to within a part of the source's end and serves every active definition, the
  source takes the next Primary term as a Secondary Replica (`ShardRequest::HandOver`), the
  destination ships the tail through the Seq it names, takes the next Primary term as the
  Primary Replica and commits `Change::MoveHandedOver`, then
  `Change::MoveRetired`; each reconcile first removes this Node's Replica of every Shard whose
  Placement does not name it, once the Node has caught up with the Catalog since its start
  (`Coordinator::retire`: close, `Engine::remove_shard_keyspaces`,
  delete its directory; INVARIANTS MV6). A `Dropping` Collection's Shards
  are not opened: each Node placed on it runs the drop task (`finish_drop`: close its Shards
  there, `Engine::remove_shard_keyspaces`, delete `collections/{id}/`, commit
  `Change::Dropped`, which takes the Node out of the Placement and, the last, the Collection
  out of the Catalog), resuming wherever it stopped. `drops` claims it once per start: at
  start, in the task the drop call on its Node starts, once it runs, and on the
  `thoth-reconcile` thread, which runs it on a `thoth-drop` thread. The report is sent again
  with a backoff while no Leader commits it; another step that fails gives the claim back.

### 2.6 Shard hosts, the codec and shard ops

- **`ShardHost`** (`host.rs`): one open Shard with what serving needs around it: the `Shard`,
  a `Searcher` (text and filter definitions), one `VectorIndex` per vector field, and a
  `DerivedWorker` running a `Deriver` fed with all their builders. Opening registers the
  declared definitions the Schema lacks (`align`). The worker is declared first, so it is
  dropped before the Shard. The `thoth_api_shard_open` gauge says whether it serves.
- **`CollectionHost`**: the Collection's `FieldDictionaryStore`, its `Codec` and its
  `ShardHost`s, in Shard order. An alter replaces the whole `CollectionHost` value.
- **`Codec`** (`codec.rs`): a JSON document on the wire to the engine's `Put` (a CBOR map keyed
  by field id, ADR-0002, with vectors as inline vectors), and a `Revision` back to JSON. Every
  name must be declared; values must fit their field.
- **`FilterIn`** (`filter.rs`): the JSON filter grammar to the engine's `Filter`.
- **`shard_ops.rs`**: one function per Shard-local operation (`append`, `get`,
  `search_clauses`, `search_random`, `rescore`, `fetch`, `submit_delete_job`,
  `delete_job_state`, `delete_jobs`). This is the seam a cluster turns into RPCs.
- **`shard_service.rs`** and **`transport.rs`**: each shard op as a request and a response
  message, CBOR, that the Coordinator sends to the Node holding the Shards through the `Transport`
  trait (clustering design sections 4 and 6). A Node serves the others' messages on its
  `transport::Network` side. Two implementations: `InMemoryNetwork`, which delays, drops, reorders
  and partitions messages from a seed and refuses a call between Nodes that do not hold the same
  cluster key (`InMemoryNetwork::keyed`); and `transport::http2::Http2`, the cluster listener and
  its client (HTTP/2 without TLS, one pooled connection per Node, `TCP_NODELAY` at both ends, the
  cluster key on every call, every call on the runtime the Server serves on). Half the seeds of the
  cluster simulation run over `Http2`, on connections a test carries in process
  (`thoth-server/tests/cluster_simulation/wire.rs`). A call has no answer as `CallError::Unreachable`, or
  `CallError::Refused` for another key. The shard service goes over the cluster listener: a shard
  op travels as `ShardOp(request)`, a variant no other message there has, so the listener's
  handler (`shard_service::handler`, put around the Catalog's by the network side
  `coordinator::route::ShardOps`) tells it from the others; the Coordinator answers it once open,
  and 503 while it starts or after it stops. A shard op on the Coordinator's own Node stays a
  function call; the test-only `server.shard_ops_through_transport` sends the Server's own through
  the in-memory network, and a Node out of reach is answered as an unavailable Shard (503).
- **`file_copy.rs`**: a file one Node offers under a name (`Offers`, held by its
  `catalog::Cluster`) and another copies (`fetch`), for Codebook files and a Move's files
  (clustering design section 8.2). The copier asks for 4 MiB chunks up to 4 calls at a time,
  over either transport, writes them in order through `Fs` to a `.tmp` and renames it into place
  only once the whole file hashes to the BLAKE3 hash it was given; a Node that answers another
  length than the one given is refused at its first chunk; a call with no answer is sent again
  for the same offset. The Node serves the files it offered and nothing else, at most 4 chunk
  reads at once, beside its Raft group (`file_copy::handler`, wrapped around `raft::handler` in
  `CatalogStore`). INVARIANTS MV3.
- **`raft.rs`**: the Catalog's Raft group on `openraft` (ADR-0016): its log and snapshots
  written whole through `Fs`, its messages and joins as CBOR through the `Transport`, to each
  Node at its cluster address (`NodeAddr::cluster`: `server.cluster_address`, by default the
  address the cluster listener binds; recorded when the Node starts its cluster or joins one,
  and at a start that finds it changed, before the wait for what it missed: the Node sends a
  `Join` of a member at its new addresses to itself, then to the Nodes it knows, and the Leader
  records it with `ChangeMembers::SetNodes`, a Catalog change, refused for a cluster address
  another Node holds; openraft dials each Node at the address its membership holds), and the
  Catalog as its state machine (section 2.5). A message waits for
  its answer as long as openraft's deadline (`RPCOption::soft_ttl`) and as its bytes take at
  4 MiB a second (`transport::deadline`), a join 10 seconds; past
  it the Node is unreachable. Without a cluster key the Node is alone on an in-memory network,
  reached at its id; the Nodes of a test share one through `Coordinator::open_on`, each at its
  id. Its runtime
  (`thoth_replication::Runtime`, which every Shard's Replication group runs on too) draws election timeouts from a seed and wakes tasks in a fixed order, so
  a seeded simulation of three Nodes with cuts and partitions replays (`tests/raft_replay.rs`).

### 2.7 Limits and budgets

Every refusal here is immediate and appends nothing. Options are in `docs/operations/configuration.md`,
section 16.

| Guard | Where | Answer |
|---|---|---|
| Body size per route (`max_document_bytes`, `max_batch_bytes`; 2 MiB elsewhere) | `http.rs`, `DefaultBodyLimit` | 413 `too_large` |
| Request memory budget (`request_bytes`), a semaphore of bytes held from before the body is read until the answer | `within_request_bytes` | 429 `overloaded` |
| Searches in flight (`max_searches_in_flight`, default `searches_per_search_turn` (4) x searching cores x the Catalog's Nodes), with the search rounds other Nodes send | `Coordinator::search_slot`, from `Coordinator::search`; a round other Nodes send waits for a place up to twice the cap, `Coordinator::round_slot` from `Coordinator::serve_shard` | 429 `overloaded` |
| Pending Delete jobs per Collection (`max_pending_delete_jobs`) | `submit_delete_job` | 429 `overloaded` |
| Ingest wait (`ingest_wait`): a write held by the Ingest throttle, the ingest bytes budget or the group-commit backlog for that long | `Shard::append_batch_within` | 429 `backpressure`, `Retry-After` from the throttle |
| Request deadline (`request_deadline`) | `within_deadline` | 504 `deadline` |
| A definition the Catalog has not activated for the Collection | engine `SearchError::IndexNotReady` | 503 `index_not_ready` |

The request memory budget sits beside the engine's budget, not inside it (section 3.14).

### 2.8 Stats and metrics

- `ApiStats` (`stats.rs`) counts documents acknowledged (not deduplicated retries) and searches
  answered, with rates over 10 s, 5 min and 15 min, for `GET /stats`.
- Every `thoth_*` series, the engine's and the Server's (`thoth_api_*`, `thoth_catalog_version`,
  `thoth_collections_dropping`, `thoth_cluster_voters_down`), goes through the `metrics` facade
  into the one global `Telemetry` recorder, rendered by `MetricsSnapshot::prometheus()` (section
  3.17).

## 3. The engine

`thoth-engine/src/lib.rs` exposes `clock`, `config`, `cores`, `derived`, `fields`, `fs`,
`hybrid`, `log`, `manifest`, `schema`, `search`, `telemetry`, `vector` and `visibility`, plus
the crate-private `readers`. Every tuning value comes from `EngineConfig` (`config.rs`), never
from a literal.

### 3.1 Engine and Shard

An **Engine** (`log/engine.rs`) hosts many Shards of any Collections and owns what they share. A
**Shard** (`log/mod.rs`) is one Shard's Canonical log and the state around it. The Server opens
one Engine and opens every Shard through it (`Engine::open_shard`). `Shard::open` also exists
for a Shard with an Engine of its own (tests and the bench); its fjall Database then lives at
`shard/derived/directories/`.

What the Engine owns (`EngineInner`):

| Member | What | Sized by |
|---|---|---|
| `db: fjall::Database` | one Database for every Shard's Operation (`ops`), PK (`pk`) and visibility (`vis`) keyspaces, plus a `dropped` keyspace of removed identities (ADR-0004) | `memory.op_cache_bytes`, `log.op_directory_worker_threads` |
| `ingest`, `backlog: Budget` | the ingest bytes budget and the group-commit backlog every writer reserves from | `memory.ingest_bytes`, `log.group_commit_max_backlog_batches` |
| `caches: Arc<Caches>` | block, `.dir`, frame-table, Projection, lexicon, filter, Codebook, resident-lists and exclusion caches (`log/read.rs`) | one `memory.*` pool each |
| `compaction: CompactionPool` | seals' and compactions' buffers | `memory.compaction_bytes` |
| `index_build: IndexBuildPool` | what every derived worker and the trainer reserve from | `memory.index_build_worker_bytes` x `index_build_workers` |
| `indexing`, `searching: Cores` | counted cores for builds and for searches | `cpu.max_indexing_cores`, `cpu.max_searching_cores` |
| `readers: Readers` | the rerank reader threads | `cpu.rerank_readers` |
| `trainer: Trainer` | the Codebook trainer and its groups (ADR-0015) | `vector.trainer_interval` |
| `backlogged: Backlogged` | the derive rates the Ingest throttles share (ADR-0007) | |
| memtable tracking (`memtables`, `ops_memtables`, `rotating`) | keeps every Shard's memtables within `memory.memtable_bytes` and the op cache; the frozen-memtable valve (`wait_for_room`) | `pk_directory.memtable_queue_depth` |

What a Shard owns (`Shared`, plus the threads in `Shard`): its directory (`Paths`), the read
`View` (a manifest `Pin`, the sealing log if any, the active log handle), the committed Seq and
length, the active log's sparse frame index (`ActiveIndex`), its `OpDirectory`, `PkDirectory`
and `vis` keyspace handles, its `Throttle`, its `ManifestStore`, a cache tag that prefixes its
keys in the Engine's caches, and the threads `thoth-log-{n}`, `thoth-seal-{n}`,
`thoth-compaction-{n}` and `thoth-visibility-{n}` (section 5). Dropping a `Shard` stops its
writer after the queued Batches and joins its threads.

`ShardIdentity` (`tenant_id`, `collection_id`, `shard_id`) is carried in every file header and
names the Shard's keyspaces (`{directory}.{tenant}.{collection:x}.{shard}`). An identity can be
open once per Engine.

### 3.2 The Canonical log and group commit

`thoth-engine/src/log/mod.rs`, `writer.rs`, `active.rs`, `frames.rs`, `prefix_crc.rs`;
`thoth-format/src/record.rs`. INVARIANTS: "Canonical log".

- **Responsibility.** The only synchronous durable write of ingest. A Batch is `BatchStart`,
  its mutations (`Put`, `DeleteById`, or the engine's own `DeleteByFilter`, `DeleteDocKeys`,
  `DeleteJobDone`, `PrimaryTermMarker`), and `BatchCommit`, each a CRC-framed record with a
  Seq. Only whole Batches inside the synced prefix count (the Committed prefix). A Secondary
  Replica refuses client Batches, and its workers append nothing (CL7).
- **Shipping.** `Shard::ship_frames` reads the committed log from a Seq as whole Batches, from
  the block of its Pack that holds that Seq (the `.dir` locates it), its frames as stored and
  unparsed (`Shard::ship_log` decodes them), and refuses where
  compaction dropped records; a retention pin holds compaction below its Seq,
  so the log past it ships (CL9). A Secondary Replica's writer appends them with
  `Shard::append_shipped`, each record at the Seq it carries and each Op id at the commit time
  it carries, without admission (CL10).
- **Writer.** One `Writer` thread per Shard (`thoth-log-{shard_id}`) is the single serialized
  appender. Each wake it takes every queued Batch as one group: append them all to
  `docs/active.log`, `sync_data` once, record outcomes in the Operation directory and PK
  writes in one fjall batch, then acknowledge each with an `Ack` (`first_seq`, `last_seq`).
  Between groups (`maintain`, at least every `log.maintenance_interval`) it rotates the log for
  sealing, sweeps expired Op ids, and flushes the directory memtables of a quiet Shard. It
  never runs manifest GC, which holds the manifest publisher across its syncs and waits out any
  publish's: its seal thread does (section 3.5, thoth-ng-5eyq.74). It still takes the publisher
  for a compaction reservation's publish (CC3), so that waits out a publish or GC in flight
  (thoth-ng-5eyq.84 moves it to the compaction thread). Any filesystem or directory
  error is fatal to the writer: every waiting and later Batch fails until the Shard is reopened.
- **Admission.** `Shard::append_batch` / `append_batch_within` validate and encode the Batch on
  the caller (`prepare`), then wait on the Ingest throttle (section 3.13), the ingest bytes
  budget and the group-commit backlog, in that order, before handing it to the writer.
- **Recovery** on open (`Shard::open_in`): repair the `docs/` directory, scan the active log's
  committed prefix and cut an incomplete trailing Batch, reconcile with the Packs on disk and
  the manifest, re-seal a leftover `sealing.log`, and catch the Operation directory up from the
  log (`ops::catch_up`).
- **Files:** `docs/active.log` (with `active.log.next` while rotating, and `sealing.log` while
  a rotated log waits for its seal).

### 3.3 Sealing and Packs

`log/sealer.rs`, `log/pack.rs`, `log/active.rs` (`rotate`); `thoth-format/src/pack.rs`.
ADR-0008.

- **Rotation.** When the active log reaches `log.seal_size_bytes` or `log.seal_age`, the writer
  renames `active.log` to `sealing.log`, installs a fresh `active.log`, and hands a `SealJob` to
  its seal thread (`thoth-seal-{shard_id}`). The writer keeps committing meanwhile; a log full
  again while a seal runs waits for it (backpressure).
- **Seal in place.** `sealer::run` appends a footer to the rotated log, writes its sparse block
  directory `.dir`, renames the log to `docs/segments/doc-{pack_id:06}.pack`, publishes the Pack
  in the manifest, and moves readers' `View` off the sealing log. No record is rewritten: a
  sealed Pack keeps the log's frame layout.
- **Packs** are immutable and cover disjoint Seq ranges. Canonical compaction (section 3.6)
  writes "blocked" Packs (compressed blocks, `pack.block_codec`) instead.
- **Point reads** (`log/read.rs`): the manifest's Seq ranges pick the Pack, its `.dir` picks a
  block, and one block (or, for `get` and rerank, one frame through the frame table) is read,
  verified and decompressed through the block cache. A DocKey in the active or sealing log is
  found through its `ActiveIndex`.

### 3.4 The PK directory, the Operation directory and Op ids

`log/pk.rs`, `log/ops.rs`, `log/engine.rs`. ADR-0004. INVARIANTS: "PK directory and point
reads".

- **PK directory** (`PkDirectory`, keyspace `pk.*`): Primary key to the DocKey of its Current
  revision; a `DeleteById` removes the key. The writer applies a group's entries before it
  acknowledges, so an acknowledged write is visible to `get` at once: fjall's memtable is the
  Committed tail. `pk_directory_seq` is the Seq covered by flushed tables. It also holds a
  Delete job's resolved keys until its `DeleteJobDone`.
- **Operation directory** (`OpDirectory`, keyspace `ops.*`): Op id to payload hash, outcome
  and commit time, kept for `log.op_id_retention`. A retry with the same Op id and content
  returns the recorded outcome; other content is `OpIdConflict`. The writer sweeps expired
  entries every `log.op_id_sweep_interval`. Engine Batches use Op ids under
  `RESERVED_OP_ID_PREFIX`.
- Both are derived state: rebuilt from the log past their applied Seq on open. The Database is
  opened with `manual_journal_persist`: the log, not fjall's journal, is the authority.
- **Memory.** The Engine keeps the active memtables within `memory.memtable_bytes` (PK and
  visibility) and half of `memory.op_cache_bytes` (Operation) by rotating the largest
  (`note_batch`), and stalls every fjall batch while too many frozen PK memtables queue
  (`wait_for_room`, the write stall).

### 3.5 The manifest, pins and GC

`thoth-engine/src/manifest.rs`. INVARIANTS: "Manifests, pins and GC".

- **Responsibility.** The immutable per-Shard composition that readers pin: Packs
  (`packs`, `active_pack_id`), directory roots, `derived_checkpoints` (`committed_seq`,
  `pk_directory_seq`, `projection_seq`, `index_seq`, `visibility_seq`), Projection chunks,
  Rowsets, Segments with their per-definition index files, Codebooks, the `VisibilityState`
  (the Visibility generation and Delete jobs), the `Schema`, and retention pins.
- **Publication.** `ManifestStore::publish` is the single serialized publisher: it applies a
  `ManifestDelta` to the latest manifest (rebase), writes and syncs `MANIFEST-{id:06}`, then
  stages `CURRENT.tmp` and renames it over `CURRENT`, syncing the directory at each step. Every
  worker (seal, compaction, derived worker, visibility worker, trainer, schema change) publishes
  through it, so none overwrites another's update.
- **Pins.** `Shard::pin` returns a `Pin`: a counted hold on one manifest and every file it
  names. `Staged` guards keep written-but-unpublished files out of GC's reach.
- **GC** (`ManifestStore::gc`, through `Shared::gc`): deletes Packs, manifests and derived files
  that no root reaches. Roots are the committed manifest and its predecessor, pinned manifests
  and staged files. It runs on open, after each compaction run, and on the seal thread
  (`thoth-seal-{shard_id}`) every `manifest.gc_interval`, never on the writer, whose entries
  would otherwise wait out a publish's renames and syncs (thoth-ng-5eyq.74; a compaction
  reservation's publish on the writer still does, thoth-ng-5eyq.84); it frees resident
  lists and index file handles of files no longer named.

### 3.6 Canonical compaction

`log/compaction.rs`. ADR-0005. INVARIANTS: "Canonical compaction".

- **Responsibility.** Rewrite seq-adjacent Packs without their Dead revisions, every DocKey
  unchanged, so no derived file is invalidated. It keeps what replay still needs: DeleteByIds
  unless the merge includes the Shard's oldest Pack, Delete job records always, Puts above the
  drop floor (a pending Delete job's cut, the Segments' coverage). Inputs must lie at or below
  the compaction horizon: the PK directory's durable Seq and the visibility worker's.
- **Projection chunks** compact on the same thread (`Compactor::compact_projections`).
- **Thread and trigger.** `thoth-compaction-{shard_id}`, every `compaction.interval` (0
  disables it): a Pack past `compaction.dead_fraction_trigger` dead (estimated by sampling),
  or `compaction.small_pack_count_trigger` small seq-adjacent Packs. Output Pack ids are
  requested from the writer. Buffers come from the `compaction` pool.
- **Files:** new `docs/segments/doc-{id}.pack` and `.dir`; inputs go at GC.

### 3.7 The derived worker: Projections, Rowsets, Segments

`thoth-engine/src/derived/` (`mod.rs`, `index.rs`, `files.rs`, `warm.rs`). INVARIANTS:
"Projections and the field dictionary", "Rowsets and Segments".

- **Responsibility.** Build everything a search reads from sealed Packs, never from the active
  log. A `Deriver` does one `Step` at a time: build the next sealed range (Projection chunks of
  every field, a Rowset, and a Segment, running every `SegmentIndexBuilder` over it), merge
  Segments size-tiered (`segments.merge_fan_in`, `segments.max_segments_per_shard`), rebuild
  one stale definition on one Segment (a backfill, or IVF lists after a Codebook change), drop
  retired definitions' files, or report `Idle` or `BackedOff`.
- **Shared-rowset rule.** Every definition on a Segment uses that Segment's Rowset ordinals;
  builders run in lockstep (`derived/index.rs`). A merge asks each definition to merge its
  inputs' files and rebuilds from the Packs only those that cannot.
- **Publication.** Files are staged (`.tmp`), synced and renamed (`derived/files.rs`), then
  published in one `ManifestDelta`. A merged Segment's files are read into the page cache
  before its publish (`derived/warm.rs`).
- **Threads.** `DerivedWorker` runs the Deriver on a `thoth-derived` thread: steps back to back
  while there is work, polls every `projection.poll_interval` when idle, waits
  `projection.backoff_interval` after a backoff or failure. Merges and refreshes run on extra
  `thoth-derived` threads beside the steps, and builds fan out per definition. Each step
  reserves a worker's share of the Engine's index-build pool and takes indexing cores.
- **Files:** `derived/projections/f{field:05}-{first}-{last}[-g{gen}].col`,
  `derived/rowsets/rowset-{id:06}.map`, `indexes/d{definition}-s{segment:06}-{name}` (and
  `-b{n}` for a backfill).

### 3.8 The Schema and the field dictionary

`thoth-engine/src/schema.rs`, `fields.rs`.

- **Schema** (in the manifest): a Shard's active fields and Index definitions. A definition's
  state follows from the manifest: `Registered`, `Backfilling`, `Active` (every Segment carries
  it), `Retired`. A replacement on the same field and kind serves only once Active; a dropped
  definition leaves only its id, as a tombstone. Changes go through `Shard::change_schema`
  (`SchemaChange`), which the Server's `align` drives. The Schema is per Shard. A Shard
  under outside activation (`SchemaChange::OutsideActivation`, every Shard the Server
  hosts) retires no replaced definition by itself: the caller drops it, and a `Query` names
  the definitions it reads (`Query::active`). The Server's Catalog activates a definition
  for the Collection once every Node holding a Replica reports it Active on each
  (`Change::IndexesActive`, clustering design section 7.2), and each search names the
  definitions active in the Catalog it read.
- **Field dictionary** (`FieldDictionaryStore`): a Node's local copy of the Collection's
  append-only map from field name to `u16` id (ADR-0002), as `fields-{version:06}.dict` files.
  The Catalog assigns the ids; `extend` takes its names in id order and assigns none. Ids never
  renumber.

### 3.9 Text and filter indexes, and the Searcher

`thoth-engine/src/search/` (`mod.rs`, `build.rs`, `exec.rs`, `read.rs`, `analyzer.rs`,
`codec.rs`); `thoth-format/src/index.rs`, `postings.rs`, `docvalues.rs`. ADR-0003, ADR-0014.
INVARIANTS: "BM25, filters and search".

- **Index definitions.** A text definition (BM25 postings in impact tiers with block-max skip
  entries and a paged lexicon, analyzed by the `Analyzer`: UAX #29 words, lowercase, stop
  words, stemmer) and a filter definition (Roaring equality bitmaps for text and bool values,
  sorted numeric docvalues for ranges). Both build per Segment through `SegmentIndexBuilder`,
  within the build's memory, spilling sorted runs to one `.tmp` file (`build.rs`).
- **Searcher.** One per Shard. `Searcher::search_clauses` runs a `Query` over the Segments one
  `SearchView` pins: filters become per-Segment ordinal bitmaps, the text clause is scored by
  MaxScore over impact tiers, multi-field BM25 with per-field boosts. Liveness is checked as a
  document would enter the top k. Results carry `Freshness` (`indexed_seq`, `committed_seq`,
  `visibility_seq`). A field whose definition is still backfilling, or, when the query
  names the definitions it reads, whose named one is not there or not complete, is
  `IndexNotReady`.
- **SearchView** (`log/view.rs`): one manifest pin plus a fjall snapshot of the PK directory.
  Every clause of one search goes through the same view. The default view excludes what the
  pinned Visibility generation excludes; `Shard::search_view_latest` also checks the PK
  snapshot, and the Server does not use it.
- **Reads** go through the Engine's lexicon and filter caches; postings, bitmaps and docvalue
  blocks by positioned reads, every piece CRC-verified (`read.rs`).

### 3.10 The vector index

`thoth-engine/src/vector/` (`mod.rs`, `build.rs`, `search.rs`, `kmeans.rs`, `trainer.rs`);
`thoth-format/src/ivf.rs`, `coarse.rs`, `pq.rs`. ADR-0009 to ADR-0012, ADR-0015. Background:
`docs/vector-search-primer.md`.

- **`VectorIndex`**: one per vector definition and Shard. As a `SegmentIndexBuilder` it writes
  each Segment's IVF lists of `(ordinal, PQ code)` against the manifest's Codebook
  (`build.rs`); a merge concatenates its inputs' lists.
- **Codebook**: coarse centroids plus 16 PQ centroids per subspace (4-bit codes), and drift
  baselines, written as `indexes/cb-d{definition:06}-v{version:06}.cbk` and listed in the
  manifest. Lists name the version they were built with; a Segment whose lists name an older
  version is stale and the derived worker rebuilds it. From 1,024 lists a vector is assigned
  through centroid groups (ADR-0010, `Coarse::assign`).
- **Trainer** (`Trainer`, `Group`, `trainer.rs`): one Engine thread, `thoth-trainer`, started
  by the first vector definition opened. Every `vector.trainer_interval` it maintains each
  group (one per Collection and definition across the Engine's Shards): install the newest
  version any Shard holds in those behind it, then train (k-means, `kmeans.rs`, from a sample
  across the Shards, within the index-build pool) when none is installed, one was lost, the
  list-count schedule wants more lists for the Shards' entries together, or drift passed
  `vector.drift_retrain_ratio`.
- **Search** (`search.rs`): probe the `vector.nprobe` nearest lists per Segment (more for larger
  k), score PQ codes with one ADC table per query (`Lut`), keep `k x rerank_factor`
  candidates, drop non-current revisions as they would enter a heap, then rerank against the
  raw vectors read from their Packs (ADR-0009: there is no raw-vector Projection). Probing and
  reranking fan out over the rerank readers. A Segment without lists is scanned exactly. A
  search of several Shards reranks once: each Shard returns its candidates unreranked
  (`Searcher::search_clauses_unreranked`), the Coordinator keeps the best `k x rerank_factor`
  of them all by code distance (one Codebook per Collection, ADR-0015) and each Shard reranks
  its part through the same view (`Searcher::search_rerank`, thoth-ng-s2ev.2).
  Under a filter, at most `vector.exact_filter_max_docs` matches are compared exactly;
  otherwise the filter is pushed into probing, widening while short of k.
- **Resident lists** (`ResidentLists`): a Segment's whole lists file, verified once and kept in
  `memory.ann_resident_bytes` if it fits the free room (never evicted for). A short-lived
  `resident-lists` thread loads one file at a time per Engine; a merge loads its output before
  publishing. Files not held are probed list by list from disk (ADR-0011).
- **Multi-vector** definitions (token vectors, ADR-0013) have no Segment files: a MaxSim
  `Rescore` reads their rows from the Packs after fusion.

### 3.11 Hybrid fusion and rescore

`thoth-engine/src/hybrid.rs`; `search/exec.rs`; `thoth-server/src/coordinator/search.rs`.
INVARIANTS: "Hybrid fusion".

- `hybrid::rrf` fuses ranked DocKey lists: each key scores the sum of `1 / (search.rrf_k +
  rank)` over the lists holding it. Every list must come through one `SearchView` per Shard.
- Inside one Shard, `Searcher::search` runs a hybrid query's two clauses at once (this thread
  and a free rerank reader, under one search turn) and fuses them. The Server instead calls
  `search_clauses` on every Shard and fuses once in the Coordinator (`rank`), because RRF
  scores of different Shards do not compare (section 4.3). It runs the Shards' searches as one
  (`Engine::search_each`): one turn, the Shards on its thread and the free rerank readers. With
  several Shards, `search_clauses_pooled` runs their clauses phase by phase, each phase's work
  of every Shard dealt from one pool (thoth-ng-s2ev.4): each Shard's view, filter and clause
  setup; then every Shard's text Segment ranges from one index, largest first, and their
  `(Segment, list)` probe pairs from another, nearest first, each into its own Shard's heap
  (`vector::probe`); then each vector clause's end. A Shard of many Segments is no longer the
  tail of the search, and each Shard's lists are what its own search returns, but for its
  vector candidates: the Shards' heaps share a bound, a distance at least `window x
  rerank_factor` live documents of them all are within, so a Shard offers none farther and
  returns fewer, the best `window x rerank_factor` of them all, which `rerank_once` reranks,
  unchanged (thoth-ng-w3bg).
  With several Shards the vector clause's rerank is a phase of its own, once for the search
  (`rerank_once`, section 3.10), before the merge.
- A rescore (`Rescore::MaxSim`) runs after fusion over the fused window, per Shard through the
  same view (`Searcher::search_rescore`), the Shards again under one turn.

### 3.12 Visibility: deletes, upserts and Delete jobs

`thoth-engine/src/visibility/` (`mod.rs`, `runs.rs`); `thoth-format/src/tombstones.rs`.
ADR-0006. INVARIANTS: "Visibility generations and Delete jobs".

- **Responsibility.** Publish the Visibility generation: which DocKeys a search excludes. A
  `VisibilityWorker` consumes the committed log past `visibility_seq`. Every Put or DeleteById
  kills the key's previous Revision; the worker knows it from its own lagging copy of the PK
  directory, the `vis.*` keyspace. A Revision killed by a DeleteById, or by a Put the Segments
  already cover, joins `direct`; one killed by a Put not yet indexed joins a deferred run that
  counts once the Segments cover the Put, so a key never drops out of search while its new
  Revision is unindexed.
- **Delete jobs.** `visibility::submit_delete_job_within` appends a `DeleteByFilter` command
  (an engine Batch). The worker resolves it at its Snapshot cut: filter indexes for the
  Segments that cover it, Put payloads above them; it appends `DeleteDocKeys` chunks, then
  `DeleteJobDone`, which moves the job's runs into `jobs` in one generation. Job state lives in
  `VisibilityState` (`pending_jobs`, `finished_jobs`, `aborted_jobs`).
- Runs of a set consolidate at `visibility.consolidate_at_runs`.
- **Thread and trigger.** `thoth-visibility-{shard_id}`: steps back to back while there is
  work, polls every `visibility.interval` (0 disables it), and waits `visibility.apply_interval`
  after catching up. Compaction and Delete jobs wait for it.
- **Files:** `visibility/run-{id:06}.tsr` (sorted put_seqs, block-compressed). Readers load
  runs into the Engine's exclusion cache (charged to `memory.query_bytes`).

### 3.13 The Ingest throttle

`thoth-engine/src/log/throttle.rs`. ADR-0007.

- **Responsibility.** Bound the Indexing lag (now minus the commit time of the oldest committed
  Seq the Segments do not cover, visibility has not applied, or a Delete job has not completed)
  by slowing client appends. Above `search.freshness_target`, or near it with a backlog too
  large to clear in time, a Shard's client appends are rate limited to a fraction of the
  Engine's measured derive rate (`Backlogged`), ramping back up once the lag falls below
  `search.freshness_resume`.
- `Shared::report_visibility` moves it on every commit and writer tick. Engine Batches (Delete
  job records) are never throttled.

### 3.14 Memory pools and the budget

`thoth-engine/src/config.rs` (`MemoryConfig`, `Pool`), `telemetry.rs`. INVARIANTS:
"Configuration and memory". Options: `docs/operations/configuration.md`, section 15.

Fifteen pools (`Pool::ALL`), all Engine-wide. Configuration validation refuses a configuration
whose pools sum past `memory.engine_budget_bytes`. Each reports `thoth_pool_bytes{pool}` and
`thoth_pool_budget_bytes{pool}`.

| Pool | Charged by |
|---|---|
| `ingest` | Batches between admission and acknowledgement (`EngineInner.ingest`) |
| `memtable`, `op_cache` | PK and visibility memtables; Operation memtables and fjall's block cache |
| `block_cache`, `block_dir_cache`, `frame_table_cache` | Pack blocks, `.dir` directories, frame tables (`Caches`) |
| `projection_cache`, `lexicon_cache`, `filter_cache` | Projection indexes, lexicon pages and index directories, numeric filter results |
| `ann_cache`, `ann_resident` | Codebooks; resident IVF lists |
| `index_build` | derived worker steps and Codebook training (`IndexBuildPool`) |
| `query` | a search's working memory and the exclusion runs (`Lru::hold`) |
| `compaction` | seal and compaction buffers (`CompactionPool`) |
| `delete_worker` | a static bound, checked at start, on one visibility step's working set; nothing reserves from it at run time, so N Shards may hold N times it (INVARIANTS.md VG3) |

The Server's request memory budget (`server.request_bytes`) is outside these pools. On Linux
with glibc a `thoth-trim` thread calls `malloc_trim` every 10 s while resident memory is above
the engine budget, and pins glibc's mmap and trim thresholds (`start_malloc_trimmer`;
`THOTH_MALLOC_TRIM_*` and `THOTH_M_*` environment overrides for A/B soaks, INVARIANTS.md P6).

### 3.15 CPU pools

`thoth-engine/src/cores.rs`, `readers.rs`. Options: `docs/operations/configuration.md`, section 9.

| Pool | Type | Default size | Used by |
|---|---|---|---|
| Indexing cores | `Cores` (counted, no threads) | 50% of `cpu.cores` | each Deriver step and the build threads it starts |
| Searching cores | `Cores`; a search holds one `Turn`, whatever its Shards (`Engine::search_each`) | 50% of `cpu.cores`, at least 2 | `Searcher` runs (`SearchView::turn`); excess searches wait |
| Rerank readers | `Readers`, threads `thoth-rerank-{i}` | 70% of `cpu.cores` | vector rerank reads, list scoring, text clause shares, the second clause of a hybrid search, a multi-Shard search's Shard searches (`Readers::map`) |

`cpu.cores` of 0 is `std::thread::available_parallelism`. `cpu.background_nice` lowers the
derived, compaction and trainer threads on Linux.

### 3.16 The Fs seam

`thoth-engine/src/fs/` (`mod.rs`, `real.rs`, `fault.rs`). INVARIANTS: "Filesystem".

Engine code reaches the disk only through the `Fs` and `FsFile` traits: create, open, append,
positioned read, rename, remove, list, sync, `will_need` (a `posix_fadvise` hint on Linux).
`RealFs` is the production implementation; `FaultFs` fails, tears or crashes any operation, and
named `crash_point`s let tests stop a protocol between any two steps. The Server's catalog,
field dictionaries and drop task use the same seam; its config and key files are read with
`std::fs`, and fjall does its own I/O under `directories/`. The Server wraps `RealFs` in
`CountingFs` (`fs/counting.rs`), which counts reads and appends by file kind and thread group
into `thoth_fs_read_bytes_total`, `thoth_fs_reads_total` and `thoth_fs_written_bytes_total`
(`docs/design/api-layer-design.md` section 13); the soak keeps its own counting `Fs` and shares the
file kinds.

### 3.17 Telemetry

`thoth-engine/src/telemetry.rs`. Metrics go through the `metrics` facade and traces through
`tracing`. `Telemetry` is the recorder: the Server and bench install it globally, tests scope
it. `MetricsSnapshot` reads it, and `MetricsSnapshot::prometheus()` renders the exposition
format for `GET /metrics`. Shard gauges carry a `shard` label (`ShardIdentity::label`);
Engine-wide gauges, counters and histograms do not.

### 3.18 thoth-format

Every layout is little-endian, fixed-width, CRC-checked, and pinned by byte-exact fixtures in
`thoth-format/tests/golden/`. Decoders read through a bounds-checked cursor (`codec.rs`) and
enforce `limits.rs` on untrusted bytes.

| Module | Format |
|---|---|
| `record.rs`, `scan.rs` | log records and frames; classifying a log's end for recovery |
| `pack.rs`, `header.rs` | Packs, block headers, seal footer, `.dir`; the common `FileHeader` |
| `payload.rs`, `fields.rs`, `doc_key.rs` | CBOR payloads keyed by field id; the field dictionary; `DocKey` (12 B) |
| `projection.rs`, `positioned.rs` | Projection chunks and their positioned row reads |
| `rowset.rs` | Rowset maps (ordinal to DocKey) |
| `index.rs`, `postings.rs`, `docvalues.rs` | text, equality and numeric index files |
| `ivf.rs`, `coarse.rs`, `pq.rs` | Codebooks and IVF lists; coarse assignment; PQ codes and ADC tables |
| `tombstones.rs` | visibility runs |

## 4. Flows

### 4.1 The write path

A batch request, `POST .../documents`:

```text
client
  | POST /v1/tenants/t/collections/c/documents  {"documents": [...]}
  v
http.rs: span, authorize, deadline, body limit, request_bytes budget
  v
Coordinator::put_documents
  | catalog snapshot -> Collection -> CollectionHost
  | Codec::batch: JSON -> Puts (field ids, CBOR, inline vectors); refuse early
  | split by Collection::shard_of; one part per Shard, same Op id
  | tokio::spawn one shard_ops::append per part
  v
Shard::append_batch_within (per Shard, bounded by server.ingest_wait)
  | prepare: encode frames, payload hash, validate
  | wait: Ingest throttle -> ingest bytes budget -> group-commit backlog
  |       (still waiting at ingest_wait: 429 backpressure, nothing appended)
  v
writer thread thoth-log-{n}: one group
  | append frames to docs/active.log
  | sync_data once
  | one fjall batch: Operation directory outcomes + PK directory entries
  | release budgets, Ack {first_seq, last_seq}
  v
Coordinator: one outcome per Shard part -> 200, or an error with "shards"
```

What follows, in the background:

1. **Sealing.** At `log.seal_size_bytes` or `log.seal_age` the writer rotates the log and
   `thoth-seal-{n}` seals it into `docs/segments/doc-{id}.pack` and publishes it. Until then a
   `get` reads the Put from the active or sealing log.
2. **Indexing.** `thoth-derived` sees the newly sealed range on its next poll, builds its
   Projection chunks, Rowset and Segment (text, filter, IVF lists), and publishes them. From
   that manifest on, searches find the Put, once step 3 has consumed it too:
   `Freshness.indexed_seq` then covers it.
3. **Visibility.** `thoth-visibility-{n}` consumes the Batch. If the Put superseded a Revision,
   the old one is excluded once the Segments cover the new one.
4. **Throttle.** `report_visibility` feeds the Indexing lag to the Ingest throttle.

A single put, `PUT .../documents/{pk}`, or delete, `DELETE .../documents/{pk}`, is the same with
one mutation on one Shard (`Coordinator::write`).

### 4.2 The read path: get

`GET .../documents/{pk}`: `Coordinator::get_document` routes to the owning Shard and, under
`spawn_blocking`, calls `Shard::get`: the PK directory (memtable, then tables) gives the DocKey
of the Current revision; the manifest's Seq ranges pick the Pack (or the sealing or active log);
the `.dir` picks the block; the block, or only the Put's frame where the block is not cached
and has a frame table, is read and verified through the block cache. The `Codec` turns the
`Revision` back into JSON. A get reflects every acknowledged write.

### 4.3 The read path: search

`POST .../search`, a hybrid query over a Collection of several Shards:

```text
Coordinator::search
  | check top_k, nprobe, token; build Clauses (field ids, Filter, Rescore)
  | searches.try_acquire()            (none free: 429 overloaded)
  |
  | 1. one spawn_blocking: Engine::search_each
  |      take a search turn (cpu.max_searching_cores), one for every Shard
  |    one Shard: shard_ops::search_clauses; several: shard_ops::search_clauses_pooled
  |      Shard::search_view() per Shard = manifest Pin + PK snapshot + exclusions
  |      Searcher::search_clauses(view, query)  /  search::search_clauses_pooled(parts,
  |                          the search's TextBound)   (inside the turn: takes none)
  |        filter  -> per-Segment ordinal bitmaps    (pooled: each Shard on a thread)
  |        text    -> MaxScore over impact tiers  -+ at once: this thread and a rerank
  |        vector  -> probe lists, PQ ADC, rerank -+ reader; pooled, every Shard's ranges
  |                   from Packs (rerank readers;     and pairs dealt from one index each,
  |                   several Shards: not yet)        on this thread and the free readers
  |      -> ClauseLists {text: (DocKey, bm25), vector: (DocKey, dist), freshness} per Shard
  | 1b. several Shards, vector clause: rerank_once, the Shards under one turn again
  |      the best window x rerank_factor candidates of all Shards by PQ distance;
  |      per Shard, its part: Searcher::search_rerank through its view
  |
  | 2. merge each clause across Shards by native score, cut at the window
  | 3. text only: bm25 list; with a vector clause: hybrid::rrf once
  |    (optional) rescore: Searcher::search_rescore per Shard, through its view,
  |               the Shards under one turn again (Engine::search_each)
  | 4. slice the page; per Shard, spawn_blocking: shard_ops::fetch
  |      SearchView::read_frames(keys) through the same pin; Codec -> JSON
  v
SearchResults {hits, score_kind, incomplete, freshness per Shard, pagination_token}
```

- Each Shard is asked for the full `top_k` (or the rescore window): the best hits may all sit on
  one Shard. With several Shards, their text clauses prune against one shared threshold
  (`TextBound`, thoth-ng-s2ev.3), the highest worst score of any Shard's full heap (less 1e-12
  of it, B4): no text hit below it can be in the merged window.
- A filter alone is unscored: the Shards' first matches are interleaved. The empty search draws
  a random set per Shard from a seed kept in the pagination token (`search_random`).
- Pages are stateless: each page reruns the ranking; its token holds the position and a
  fingerprint of the request.
- A search reads only what the pinned Segments index and the Visibility generation has consumed:
  Seqs past `indexed_seq`, the lower of the two, are not searched, and kills past
  `visibility_seq` still show. So a document replaced shows once throughout.

### 4.4 A Delete job

`POST .../delete-jobs` (or `DELETE .../documents` for all): the Coordinator derives the job id
from the Op id (`job_id_of`), checks the pending-job cap against every Shard's pending jobs, and
on each Shard in turn sends `SubmitDeleteJob` to its Primary Replica (`Coordinator::on_primary`:
this Node's shard service or another Node's), whose `shard_ops::submit_delete_job` appends a
`DeleteByFilter` engine Batch. Each Shard's visibility worker resolves the job at its own
Snapshot cut and publishes it in one generation. `GET .../delete-jobs/{id}` combines the Shards'
states, each read from its Primary Replica (`combine`): aborted if any aborted, completed when
all completed. Completion is per Shard, not atomic across Shards.

### 4.5 Background jobs

| Job | Thread | Trigger | Writes | Publishes |
|---|---|---|---|---|
| Seal | `thoth-seal-{n}` | writer: log at `log.seal_size_bytes` or `log.seal_age` | `doc-{id}.pack`, `.dir` | Pack added, active log moves on |
| Derived build, merge, refresh | `thoth-derived` (+ helpers) | poll every `projection.poll_interval` for sealed ranges, tiers due, stale or missing definitions | Projections, Rowsets, `indexes/` | Segments, Projection chunks, checkpoints |
| Canonical compaction | `thoth-compaction-{n}` | every `compaction.interval`: dead fraction, small Packs, Projection chunks | new Packs, Projection chunks | Pack and chunk swap |
| Visibility | `thoth-visibility-{n}` | committed log past `visibility_seq`; pending Delete jobs; every `visibility.interval` when idle | `visibility/run-*.tsr`; job Batches in the log | Visibility generation, `visibility_seq` |
| Codebook trainer | `thoth-trainer` | every `vector.trainer_interval`; not on a Server's Shards | `indexes/cb-*.cbk` | Codebook in each Shard's manifest |
| Codebooks across Nodes | `thoth-trainer-codebooks` | the Node's start, each change it applies, every `vector.trainer_interval` | `codebooks/{id}/`, `indexes/cb-*.cbk` | the trainer's `Change::Codebook`; the version in each Replica's manifest |
| Resident list load | `resident-lists` | a probe of a Segment whose lists fit the free room | none (memory) | none |
| Manifest GC | `thoth-seal-{n}` | on open, after a compaction run, and every `manifest.gc_interval` | deletes files | none |
| Op id sweep | writer `thoth-log-{n}` | every `log.op_id_sweep_interval` | Operation directory | none |
| Memtable flushes | fjall workers | memtable rotation by the Engine or fjall | fjall tables under `directories/` | `pk_directory_seq` |
| malloc trim | `thoth-trim` | every 10 s (Linux, glibc) | none | none |
| Collection drop, per Node placed | tokio blocking thread, or `thoth-drop` | `DELETE .../collections/{c}` on that Node, the `dropping` state applied, or reconcile at start | removes `collections/{id}/`, keyspaces | the Node's report (`Change::Dropped`) |
| Reconcile after an applied change | `thoth-reconcile` | the Catalog's state machine applied entries | field dictionary, new Shards, a moving Shard's role and retention pin; removes a Replica no longer placed here | the Node's reconciled version |
| A Move, on its destination | `thoth-move` | the reconcile finds a Move to this Node | the Shard's directory and keyspaces (an import); its Replica's role | `Change::MoveBootstrapped`, `Change::MoveHandedOver`, `Change::MoveRetired` |
| Catalog's Raft group | `thoth-catalog` | a change committed; openraft's timers | `raft-log`, `raft-committed`; `raft-snapshot` every 100 changes | the applied Catalog |

## 5. Threads and concurrency

### 5.1 The threads of a running Server

| Thread | How many | Owner | Sized by |
|---|---|---|---|
| tokio workers | one per core (tokio's default) | the runtime in `main.rs` | the machine |
| tokio blocking threads | on demand | `spawn_blocking`: search, fetch, get, create, alter, drop, start | tokio's default cap |
| `thoth-rerank-{i}` | `cpu.rerank_readers` | Engine (`Readers`) | 70% of cores by default |
| `thoth-trainer` | 1, once a vector definition opens, none on a Server | Engine (`Trainer`) | |
| `thoth-trainer-codebooks` | 1 | Coordinator (`coordinator/codebooks.rs`) | |
| `thoth-trim` | 1, Linux glibc only | process | |
| fjall workers | `log.op_directory_worker_threads` | Engine's Database | |
| `resident-lists` | at most 1 at a time | Engine (`Caches.resident_loading`) | |
| `thoth-log-{shard_id}` | 1 per Shard | `Shard` (`Writer`) | |
| `thoth-seal-{shard_id}` | 1 per Shard | `Writer` | |
| `thoth-compaction-{shard_id}` | 1 per Shard, unless `compaction.interval` is 0 | `Shard` | |
| `thoth-visibility-{shard_id}` | 1 per Shard, unless `visibility.interval` is 0 | `Shard` | |
| `thoth-derived` | 1 per Shard, plus merge, refresh and build helpers | `DerivedWorker` | indexing cores, index-build pool |
| k-means threads (unnamed) | scoped, during a training | trainer | |

Shard threads are named by `shard_id` only, so Shard 1 of two Collections both run a
`thoth-log-1`. `docs/design/api-layer-design.md`, section 12.1, measured 5 threads per Shard plus about
25 for the Server.

### 5.2 Synchronisation and publication

| Mechanism | What it protects | Where |
|---|---|---|
| Catalog snapshot (`Arc<Catalog>`, replaced as each change is applied) | requests read one catalog version without locking it | `CatalogStore::snapshot`, `raft::StateMachine` |
| `Coordinator.changes` mutex | create, alter and drop are serial, each with its reconcile | `coordinator.rs` |
| `CollectionHost` swap | an alter replaces the host; calls in flight keep the old `Arc` | `Coordinator.hosts` |
| Writer channel and group commit | one appender per Shard; Batches queue in an `mpsc` channel | `log/writer.rs` |
| Manifest publication | one serialized publisher per Shard; deltas rebase on the latest | `ManifestStore::publish` |
| `Pin` | a reader's files stay on disk until it drops the pin | `manifest.rs` |
| `SearchView` | one pin and one PK snapshot for every clause, rescore and fetch of a search | `log/view.rs` |
| Read `View` (`RwLock`) | `get` and replays see a consistent Packs + sealing log + active log | `log/mod.rs` |
| Budgets (`Budget`) | ingest bytes, backlog, index-build share; waiters queue | `log/metrics.rs`, `derived/mod.rs` |
| Search turn (`Cores::turn`) | at most `cpu.max_searching_cores` searches run at once | `cores.rs` |
| `visibility_turn` | a Shard's visibility steps take turns | `log/mod.rs` |
| Semaphores in the Server | searches in flight, request bytes | `coordinator.rs`, `http.rs` |

## 6. On-disk layout

One Server owns one `server.data_dir`. Engine-written paths inside a Shard directory are listed
in `log/mod.rs` and `manifest.rs`.

```text
data_dir/
  node-id                               the Node's id, a UUIDv7 (CatalogStore::open)
  raft-log, raft-snapshot               the Catalog's Raft log and its snapshot (raft.rs)
  raft-committed                        how far that log is committed, synced by nothing
  join                                  a join under way (CatalogStore::join), until it is done
  directories/                          the Engine's fjall Database (Engine::open):
                                          ops.*, pk.*, vis.* keyspaces per Shard, dropped
  codebooks/{collection_id}/
    {definition}-{version}.cbk          a Codebook's file, trained here or copied (codebooks.rs)
  collections/{collection_id}/
    fields/fields-000003.dict           field dictionary versions (FieldDictionaryStore)
    shard-{n}/
      CURRENT                           names the committed manifest
      move-{r}-{id}                     empty: the Move that copied the Shard here, if one did
      MANIFEST-000217                   manifest versions (ManifestStore)
      docs/
        active.log                      the active Canonical log (Writer)
        active.log.next                 a new active log while rotating
        sealing.log                     a rotated log until its seal publishes
        segments/doc-000123.pack        Packs (seal, compaction)
        segments/doc-000123.dir         their block directories
      derived/
        projections/f00002-....col      Projection chunks (Deriver, compaction)
        rowsets/rowset-000045.map       Rowsets (Deriver)
      indexes/
        d{def}-s000045-{name}           a definition's files on one Segment (builders)
        cb-d{def}-v000003.cbk           Codebooks (trainer, VectorIndex::install)
      visibility/
        run-000012.tsr                  tombstone runs (VisibilityWorker)
```

| Path | Written by | Read by |
|---|---|---|
| `node-id` | `CatalogStore::open` at the first start | `CatalogStore::open` |
| `raft-log`, `raft-committed`, `raft-snapshot` | the Catalog's Raft group (`LogStore`, `StateMachine`); removed by a join | `CatalogStore::open` at start |
| `join` | `CatalogStore::join`, removed once the join is done | `CatalogStore::open` at start, which finishes the join |
| `catalog-*` (before the Raft log) | a Server of before | `CatalogStore::open`, once: it converts them, then removes them |
| `directories/` | the writer's fjall batches, the visibility worker, fjall flushes | `get`, dedupe, `SearchView` |
| `codebooks/{id}/` | the Codebook thread: the trainer's file, or a copy of it; removed once no active Collection is `{id}` | the Codebook thread's installs, every Node's `Offers` of the versions the Catalog names |
| `collections/{id}/fields/` | `FieldDictionaryStore` on create and alter | reconcile, `Codec` |
| `CURRENT`, `MANIFEST-*` | `ManifestStore::publish` | open, every pin |
| `docs/active.log`, `sealing.log` | writer | recovery, `get`, seal |
| `docs/segments/*.pack`, `*.dir` | seal, compaction | `get`, rerank, fetch, Deriver, Delete job resolution |
| `derived/projections/` | Deriver, projection compaction | backfills, Delete job resolution |
| `derived/rowsets/` | Deriver | every search |
| `indexes/` | Deriver's builders, trainer | every search |
| `visibility/` | visibility worker | every search (exclusions) |

Every file is staged (`.tmp`), synced, renamed and its directory synced before a manifest names
it; leftovers are removed on open and by GC. The only cross-process lock is fjall's lock file in
`directories/`.

## 7. Where the design docs differ

Differences between the design documents and `main`; the code is what runs.

**Storage design (`Hybrid_Search_Engine_Storage_Document_Design_v0_3.md`)**

- **Directory layout.** The design's `/data/{tenant_id}/{collection_id}/{shard_id}/` with
  `derived/ops/`, `derived/pk/`, `derived/vectors/`, `docs/dicts/`, `indexes/{index_id}/gen-*`,
  `indexes/codebooks/`, `visibility/base-*.bin`, `visibility/runs/` and `jobs/checkpoints/` is
  not what is built. The code uses `data_dir/collections/{collection_id}/shard-{n}/` (no Tenant
  in the path), one Engine-wide fjall Database in `data_dir/directories/` for every Shard's
  directories (ADR-0004), flat `indexes/` and `visibility/` directories, and no `dicts/`,
  `vectors/` or `jobs/` directory (section 6).
- **No raw-vector Projection.** The design's dense and sparse raw-vector store, and the
  manifest's `vector_projections`, do not exist: rerank and exact scans read raw vectors from
  the Packs (ADR-0009).
- **Vector index.** Only the IVF/PQ index exists. The SPANN/SPFresh-style target (routing
  pages, partitions with delta files) is not built; ADR-0011 integrated the bounded IVF design
  instead. PQ codes are 4-bit, 16 centroids per subspace, not 256 (ADR-0012), and a Codebook is
  one file per version, `indexes/cb-d…-v….cbk`.
- **Sealing.** The design seals by rewriting the log as compressed blocks. The code seals in
  place, appending a footer and `.dir` (ADR-0008); only compaction writes blocked Packs.
- **Committed tail.** The design's separate memory-bounded overlay with spill runs is fjall's
  memtable of the PK directory (ADR-0004).
- **Index lifecycle.** The design's `REGISTERED → BACKFILLING → CATCHING_UP → READY → ACTIVE →
  RETIRED` with `PAUSED` and `FAILED`, and physical `BUILDING → PUBLISHED → RETIRING → GC`,
  are four states in the code: `Registered`, `Backfilling`, `Active`, `Retired`
  (`IndexState`), derived from the manifest.
- **Visibility worker.** The design finds an upsert's predecessor through the PK directory; the
  code's worker keeps its own lagging copy, the `vis` keyspace, and defers a kill until the new
  Revision is indexed. Delete jobs are resolved by each Shard's visibility worker, not by
  separate delete workers.
- **Memory pools.** The design's per-tenant and per-collection subdivision of budgets does not
  exist: every pool is Engine-wide. `memory.delete_worker_bytes` (the `delete_worker` pool) is not
  a run-time pool: it is the bound, checked at start, on one visibility step's working set
  (INVARIANTS.md VG3), counted once in the budget sum although each Shard's visibility worker
  may hold one step's worth.
- **Replication and clustering.** Quorum commit, leader terms and fencing, follower
  reconciliation, relocation and Shard splits are not implemented. Commit is a local
  `sync_data`. The Catalog names one Codebook version per vector definition across Nodes, and
  its trainer retrains it for the whole Collection (`coordinator/codebooks.rs`).
- **Phase-1 scope fence.** Superseded by ADR-0001: the first gate covers the full engine.
- **Search consistency options.** The design's opt-in `latest-exclusions` read exists in the
  engine (`Shard::search_view_latest`) but the Server always uses the default snapshot view; a
  `refresh=true` brute-force search of the unindexed tail does not exist.
- **Identifiers.** The design's `segment_id` names a canonical file; in the code canonical files
  are Packs (`pack_id`) and a Segment is the index unit, as `GLOSSARY.md` defines.

**API layer design (`docs/design/api-layer-design.md`)**

- Section 4.1 says two processes on one data directory are refused by the engine's own open
  checks. No thoth code takes a lock: the refusal is fjall's lock file in `directories/`.
  `Coordinator::open` opens the Engine before the catalog, so a second Server fails there,
  before it reads the catalog or opens a Shard; nothing else guards those files.
- Otherwise the design matches the code read for this page: listeners, lifecycle, keys, the
  catalog and its reconcile, routing, the search's query-then-fetch with one fusion, and the
  limits of section 12. Its section 4 lists the engine changes the Server needed; all are
  present (`search_clauses`, `remove_shard_keyspaces`, `delete_job_submitted`,
  `VisibilityState.finished_jobs`, `search_random`, `append_batch_within`, `search_rescore`).

**Module docs**

- `thoth-engine/src/search/mod.rs` still says a document counts "only while the PK directory
  names its DocKey" and that Visibility generations "replace the check". The default
  `SearchView` checks the Visibility generation's exclusions only; the PK snapshot is consulted
  only by a `search_view_latest` view (`SearchView::is_current_put`).

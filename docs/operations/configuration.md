# thoth configuration reference

Every option of the thoth engine (`EngineConfig`) and of the thoth Server (`ServerConfig`,
`TenantConfig`): what it does, its default, its unit, its limits, and when to change it. The code
is the source of truth: `thoth-engine/src/config.rs` and `thoth-server/src/config.rs`. If this
page and the code disagree, the code wins.

Related pages: `docs/operations/docker.md` (running the image with your own config),
`docs/design/api-layer-design.md` (the Server's behaviour: sections 4.2, 6.9 and 12),
`docs/performance/workload-sensitivities.md` (what each workload is bound by) and
`docs/performance/thoth-bench-options.md` (thoth-bench's own options). Domain terms are used as
`GLOSSARY.md` defines them.

## 1. The config file

`thoth-server` takes one argument, the path of a YAML file:

```bash
thoth-server /etc/thoth/thoth-server.yaml
```

The file has two sections:

- `engine:` is the engine's `EngineConfig` (sections 3 to 15 below). It has no data
  directory of its own: `server.data_dir` is it.
- `server:` holds the Server's own settings (section 16).

Parsing rules:

- **A missing field takes its default**, at every level. `engine: {}`, or no `engine:` at all,
  runs every engine default.
- **An unknown field is an error**, at every level. A typo fails the start; it is never ignored.
- **Durations are humantime strings** with their unit: `250ms`, `10s`, `1m 30s`, `24h`. A bare
  number (`ingest_wait: 1`) is an error.
- **Sizes** (every `*_bytes` field, the engine's and the Server's) are a plain number of bytes
  (`268435456`) or a number with a binary unit as Kubernetes writes them: `256Mi`, `16Ki`, `1Gi`,
  `2Ti`, or with a trailing B (`256MiB`). A fraction is allowed when it comes to whole bytes
  (`1.5Gi`; not `0.1Ki`). Decimal units (`16G`, `16GB`, `500M`) are an error: they would read as
  powers of 1000, about 7% short of what was meant at G. Units are case-sensitive (`16gi` is an
  error). The tables below give the defaults in bytes.
- **No environment variable overrides a value.** The one the Server reads, `THOTH_LOG`, sets
  the log level (below).
- The whole config is validated at start. The first failing check stops the Server with exit
  code 2 and a line such as
  `thoth-server: <path>: invalid config value for log.seal_age: must be below search.freshness_resume: ...`.
  Fix it and start again; only one error is reported per start.

How to see the defaults:

- This page lists every one.
- `thoth-bench/config/default.yaml` lists every engine field at its default with a one-line
  comment each. A test (`thoth-bench/tests/cli.rs`, `the_shipped_default_config_loads`) keeps
  its fields, their order and their values equal to the code.
- At run time, `GET /metrics` on the admin port exports each memory pool's effective budget as
  `thoth_pool_budget_bytes{pool="..."}`.

The thoth-bench configs under `thoth-bench/config/` (for example `gate-4g.yaml`,
`droplet-32g-balanced.yaml`) are engine configs at the top level. To use one in the Server,
indent it under `engine:`.

### A minimal Server config

`server.data_dir`, `server.management_key_file` and `server.document_key_file` are required.
Everything else has a default:

```yaml
server:
  data_dir: /var/lib/thoth/data
  management_key_file: /etc/thoth/keys/management.keys
  document_key_file: /etc/thoth/keys/document.keys
```

This listens on loopback only (`127.0.0.1:8080` for the API, `127.0.0.1:8081` for admin). Both
key files must exist and be readable at start: one key per line, blank lines ignored. The
document key file may be empty.

The Docker image ships `docker/thoth-server.yaml`: `engine: {}`, both listeners on `0.0.0.0`
(a container's loopback is unreachable from the host), and paths inside the container. To change
it, see `docs/operations/docker.md`, "Your own config". Write only the fields you change, so a later retune
of the defaults still reaches you.

### The log level: `THOTH_LOG`

The Server logs JSON lines on stdout at INFO and above. The environment variable `THOTH_LOG`,
the one the Server reads and not a config value, names other levels: comma-separated directives,
each a level (`error`, `warn`, `info`, `debug`, `trace` or `off`) for every target, or
`target=level` for the targets under one Rust module path. The most specific directive wins.
thoth-bench's `THOTH_LOG` takes the same directives.

```bash
THOTH_LOG=debug thoth-server /etc/thoth/thoth-server.yaml
THOTH_LOG=info,thoth_server::shard_service=debug thoth-server ...  # each call to another Node
```

A directive that does not parse stops the start with exit code 2 and a line such as
`thoth-server: THOTH_LOG=thoth_server=loud: error parsing level filter: ...`.

What DEBUG adds for the calls between Nodes: a line for each shard op one Node sends another
when it ends (`a shard op sent to another Node ended`: the Node's cluster address, the op, how
long it took, and whether it was answered, failed, or dropped by its caller first, as at the
request deadline), in the request's span, and a line for each call that fails in the transport,
with why (`a call to another Node failed`). A call fails there, and its request answers 503,
when no connection to the Node is made within 2 seconds, as to the old address of a pod gone,
or when the connection it went on leaves a ping unanswered for 5 seconds, sent once the
connection had read nothing for 2, as from a Node gone without closing it. From then that Node
is gone to this one, which logs it at WARN with its cluster address (`a Node is gone`): each call
to it fails at once, so a request for a Shard of one copy there answers 503 `shard_unavailable`
without a wait, and searches of a replicated Shard go to its other Replicas. The Server keeps
trying the address, and once something answers there or refuses a connection, logs it at INFO
(`a Node gone is back`) and calls the Node again. A search round's call, a get's or a Delete job
read's that has no answer by nine tenths of the request deadline from the request's start is
logged at WARN (`a call to another Node had no answer by nine tenths of the request deadline`),
with the Node, the op and the wait: most likely the Node took it and did not answer. So is a write's call with no answer when the write gives it up, at the
request deadline, with the op, the Collection and the Shard: its outcome is unknown
(`docs/design/clustering-design.md` sections 6.1 and 6.2). DEBUG is verbose: name the targets
you need.

## 2. Reading the tables

- Each engine section is a YAML mapping under `engine:`; for example `log.seal_age` is written
  `engine: { log: { seal_age: 5s } }`.
- "Shard" means each Shard: a per-Shard option applies to every Shard of every Collection.
  "Engine" means once per process, shared by all Shards.
- "Must be > 0" and other limits are checked at start (section 1).
- Options marked **experiment** exist to A/B a change; leave them at the default unless you are
  running that A/B.

## 3. `log`: the Canonical log

Group commit, sealing and retry dedupe, per Shard.

| Option | Default | What it does |
|---|---|---|
| `seal_size_bytes` | `268435456` (256 MiB) | Seal the active log into a Pack once it reaches this size... |
| `seal_age` | `5s` | ...or this age, whichever comes first. Segments build only from sealed Packs, so the Indexing lag cannot fall below it. |
| `group_commit_max_backlog_batches` | `1024` | Batches waiting for the next group fsync before ingest is backpressured. |
| `op_id_retention` | `24h` | How long an Op id is remembered for retry dedupe. |
| `op_id_sweep_interval` | `60s` | How often expired Op ids are swept from the Operation directory. |
| `op_id_sweep_batch_entries` | `4096` | Expired Op ids deleted per sweep batch; a larger backlog continues on later writer ticks. |
| `op_directory_catch_up_batches` | `1024` | Replayed Batches recorded per Operation directory write while catching up on open. |
| `maintenance_interval` | `100ms` | How often an idle writer wakes to check the seal age and the sweep interval. |
| `op_directory_worker_threads` | `2` | Flush and compaction threads of the fjall database holding every Shard's Operation and PK directories (Engine-wide). |

- `seal_size_bytes` must be > 0 and at least `pack.block_target_max_bytes`.
- `seal_age` must be > 0 and below `search.freshness_resume`; otherwise a throttled Shard could
  never resume.
- `maintenance_interval` must be > 0 and at most `seal_age`.
- All the others must be > 0.
- `op_id_retention` is how long a client may retry a write with the same Op id and still get it
  deduplicated. Raise it if clients retry after longer outages; each remembered Op id costs room
  in the Operation directory.
- `op_directory_worker_threads`: from 2, fjall keeps its first thread for flushes, so a flush
  never queues behind fjall's own merges (thoth-ng-lwy). That thread re-queues merge requests
  while another merges, a busy loop of up to one core during merges. Keep it at 2 or more.
- A smaller `seal_size_bytes` or `seal_age` gives more, smaller Packs (more compaction work); a
  larger `seal_age` raises the floor of the Indexing lag.

## 4. `pack`: Pack blocks

| Option | Default | What it does |
|---|---|---|
| `block_target_min_bytes` | `65536` (64 KiB) | Smallest target size of a Pack block, uncompressed. |
| `block_target_max_bytes` | `262144` (256 KiB) | Largest target size of a Pack block, uncompressed. Also the format's ceiling. |
| `block_codec` | `lz4` | Codec of the blocks compaction writes: `none`, `lz4` or `zstd`. A block is stored raw when the codec does not shrink it. A seal compresses nothing: it keeps the log's frames in place (ADR-0008). |
| `zstd_level` | `3` | zstd level, used only when `block_codec` is `zstd`. |
| `max_open_packs` | `8192` | Pack read handles point reads keep open, over every Shard of the Engine: the read path's file-descriptor budget. |

- `block_target_min_bytes` must be > 0 and at most `block_target_max_bytes`.
- `block_target_max_bytes` must be at most 262144, the format limit. A record larger than a
  block is one raw frame that readers stream.
- `zstd_level` must be in the range the linked zstd library accepts
  (`zstd::compression_level_range()`).
- `max_open_packs` must be > 0. The read path holds up to twice this many descriptors (index
  files have their own LRU of this size), so at the default the process needs soft and hard
  open-file limits of at least 20,000 (thoth-ng-7f43). Lower it if you cannot raise
  `ulimit -n`; raise it (and the limit) if a large data set reopens Packs often.
- `block_codec` and `zstd_level` change only the blocks written from now on; the codec id is in
  each Pack's header.

## 5. `pk_directory`: the PK directory

The PK directory's memtable is its committed tail (ADR-0004).

| Option | Default | What it does |
|---|---|---|
| `memtable_queue_depth` | `2` | Frozen memtables allowed to queue for flush before writes stall. |
| `stall_poll_interval` | `1ms` | How often a stalled writer checks whether a flush made room. |

- Both must be > 0.
- `memtable_queue_depth` also sizes the memtable pool: `memory.memtable_bytes` x
  (2 + `memtable_queue_depth`). Raising it by one adds one `memtable_bytes` to the pool sum
  (section 17).

## 6. `manifest`

| Option | Default | What it does |
|---|---|---|
| `gc_interval` | `30s` | How often unreferenced Packs and manifests are deleted, besides on open. Must be > 0. |

## 7. `compaction`: Canonical compaction

Triggers for rewriting Packs and Projection chunks (ADR-0005), per Shard.

| Option | Default | What it does |
|---|---|---|
| `dead_fraction_trigger` | `0.5` | Compact a Pack once this fraction of its Revisions is dead, and a Projection chunk once this fraction of its rows is. |
| `small_pack_count_trigger` | `8` | ...or once this many small, seq-adjacent Packs exist. |
| `small_pack_max_bytes` | `67108864` (64 MiB) | A Pack at or below this size counts as small. |
| `interval` | `10s` | How often the background compaction worker checks the triggers. `0s` disables the worker. |
| `dead_sample_puts` | `256` | Puts a dead-fraction estimate checks against the PK directory, read from blocks spread across the Pack. |
| `failed_input_skip_runs` | `8` | Runs a trigger skips Packs whose compaction failed or backed off, so other candidates get their turn. |
| `merge_projection_chunks` | `true` | **Experiment.** Merge runs of small seq-adjacent Projection chunks of one Segment. Chunks past the dead-fraction trigger are rewritten either way. |

- `dead_fraction_trigger` must be in (0, 1]. Lower compacts sooner: less dead data on disk and
  in reads, more rewriting.
- `small_pack_count_trigger` must be at least 2.
- `small_pack_max_bytes` must be > 0 and at most `log.seal_size_bytes`.
- `dead_sample_puts` must be > 0.
- `interval: 0s` leaves compaction to the caller (`Shard::compact`). The Server does not call
  it, so in the Server this stops compaction: for embedders and tests only.
- `merge_projection_chunks` was added for the thoth-ng-165 A/B. Off, about 2x more Projection
  files remain, and about one Projection's worth of rewriting per data set is saved.

## 8. `segments`: index Segments and their Rowsets

| Option | Default | What it does |
|---|---|---|
| `merge_fan_in` | `8` | Size-tiered merge: this many Segments of a tier merge into one. |
| `max_rowset_doc_keys` | `67108864` (64 Mi) | Puts per Rowset. No merge exceeds it, and a Pack over it builds several Segments, split at Batch ends (a single Batch larger than it gets a Segment of its own). |
| `max_segments_per_shard` | `64` | Over this many Segments per Shard, the smallest run of any tiers merges when no run of one tier can, so query fan-out comes back under it. |
| `refresh_every_steps` | `4` | While builds or merges are pending, every this-many-th step rebuilds a stale Index definition instead, so a Codebook change is not starved by sustained ingest. |
| `quiet_merge_after` | `30s` | Once a Shard has had nothing to build and nothing unsealed this long, its trailing tier-0 Segments merge into one tier-1 Segment, however few. `0s` is off. |

- `merge_fan_in` must be at least 2.
- `max_rowset_doc_keys` must be in 1 to 67108864 (the format limit).
- `max_segments_per_shard` must be at least `merge_fan_in`. When no two adjacent Segments fit
  `max_rowset_doc_keys`, a warning is logged and the Shard stays over it.
- `refresh_every_steps` must be > 0. A step building several Packs counts each. Stale vector
  lists are rebuilt first at once unless the last rebuild failed, because ANN searches scan a
  Segment without current lists exactly.
- Every search visits every Segment, so fewer, larger Segments favour search; a larger
  `merge_fan_in` merges less often but with more inputs.
- Size-tiered merges leave each Shard up to `merge_fan_in` - 1 Segments per tier, so a
  Collection of several Shards keeps several such tails (thoth-ng-egu3: 4M documents settled to
  8 Segments on 1 Shard, 20 on 4). `quiet_merge_after` merges the tier-0 tail once ingest has
  stopped; any write to the Shard restarts the wait, so steady ingest never triggers it. Only
  tier 0 merges, so a burst after a pause rewrites its own few Packs, not the Shard.

## 9. `cpu`: cores for indexing and searching

The Engine's CPU split between building indexes and serving searches. Every cap here is
Engine-wide, shared by all Shards.

| Option | Default | What it does |
|---|---|---|
| `cores` | `0` | Cores the caps below derive from. `0` is the cores the process may use (`std::thread::available_parallelism`). |
| `max_indexing_cores` | `0` | Threads every Shard's derived worker builds Segments on, together. `0` is 50% of `cores`, at least 1. |
| `max_searching_cores` | `0` | Searches the Engine runs at once; more wait their turn. `0` is 50% of `cores`, at least 2. |
| `rerank_readers` | `0` | Rerank reader threads the Engine starts, shared by every search. `0` is 70% of `cores`, at least 1. |
| `background_nice` | `0` | **Experiment.** Nice value (0 to 19) of the background build threads. `0` leaves them at the process's priority. |

- **Derived values.** The shares round down, then take at least 1, and the searching cores at
  least 2: on 4 cores the caps are 2 indexing, 2 searching and 2 rerank readers; on 12 cores 6,
  6 and 8; on 16 cores 8, 8 and 11; on 32 cores 16, 16 and 22. A non-zero value is used as is.
  The indexing 50% came from the thoth-ng-i2l A/B at 3M.
- **Why searching is 50%, at least 2** (thoth-ng-bpwv, 2026-12-08). It was 30%, at least 1,
  from the thoth-ng-i2l/8kw A/B at 3M, whose 2 searcher threads never queued for a turn. On 4
  cores that is one search at a time, which held a Node to about 2.1-2.6 of its cores. There 2
  turns answered 3.9x the searches at a moderate load during ingest, p99 down from 60 s to 3 s,
  and raised the search-only ceiling 40-54%; on 12 cores 6 turns answered 58% more searches
  during ingest. Ingest stayed within run-to-run noise. The cost: when ingest and searches both
  saturate a Node, it answers more searches and ingests a little less.
- **`cores: 0` follows the container.** On Linux `available_parallelism` honours the CPU
  affinity and the cgroup CPU quota, so `docker run --cpus 4` gives 4. Set `cores` when the
  process should size itself to less than it can see, for example beside another service.
- **Indexing.** Each lagging Pack builds on its own thread, and each definition on its own
  thread beside it, within `max_indexing_cores`. A Shard's derived worker always has its own
  thread too. Codebook training sizes itself for up to `max_indexing_cores` + 1 threads.
- **Searching.** A search waits for one of `max_searching_cores` turns
  (`thoth_cores_in_use{work="searching"}` shows them in use), one turn whatever its Shards:
  the Server runs a Collection's Shard searches inside it, on the search's thread and the free
  rerank readers, so a search of N Shards no longer waits for N turns (thoth-ng-eili), and
  deals their clause work from one pool rather than a Shard at a time (thoth-ng-s2ev.4). With
  the indexing 50% the default overcommits `cores` on purpose, beside the Shards' own threads:
  it is a share, not a bound. The Server's search cap derives from this value (section 16).
- **`rerank_readers`** read a vector search's candidates, score its probed lists and run a text
  clause's shares, a hybrid search runs one of its two clauses on them, and a search of several
  Shards deals them every Shard's work: each Shard's setup, then all its Shards' text ranges
  from one index and their probed lists from another. They take no search
  turn and sleep when idle, so more of them cost only oversubscription beside ingest. On 12
  threads, 8 readers instead of 3 cut vector p50 by 17-27% at 10M and 28% at 20M under ingest,
  at the same CPU per search (thoth-ng-1n3k, thoth-ng-o1qu).
- **`background_nice`** applies to each Shard's derived worker (and every merge, refresh,
  build, analysis and placing thread it starts), compaction thread and the Codebook trainer. On
  a saturated host searches, rerank readers and log threads then preempt them; with idle cores
  it changes nothing. Linux only. Must be 0 to 19. Leave it at 0: the A/B on plexsrv (10M
  documents, read-heavy soak) found that nice 10 cost 35% of ingest and 2.6x the indexing lag,
  for no search-latency gain at equal index size (thoth-ng-o1qu.3, closed 2026-11-24).

## 10. `projection`: the derived worker

The derived worker builds Projections, Rowsets and Segments from sealed Packs, per Shard.

| Option | Default | What it does |
|---|---|---|
| `chunk_bytes` | `16777216` (16 MiB) | A Projection chunk is written once its columns hold this many bytes. |
| `poll_interval` | `100ms` | How often an idle worker looks for new sealed Packs and due merges. |
| `backoff_interval` | `1s` | How long a worker waits when the index-build pool has no room, or after a failure. |
| `read_granule_bytes` | `4096` (4 KiB) | Granule of the field Projection files written from now on: each stores a CRC32C of every this many bytes of its columns, and a positioned row read fetches and checks whole granules. |

- `chunk_bytes` must be > 0, and twice it must fit `memory.index_build_worker_bytes`, because
  encoding copies the columns.
- `poll_interval` and `backoff_interval` must be > 0.
- `read_granule_bytes` must be > 0. Readers use each file's own granule, so changing it never
  affects files already written. A larger granule reads more bytes per row fetched; a smaller
  one stores more checksums.

## 11. `visibility`: deletes, upserts and Delete jobs

The visibility worker applies deletes and upserts' predecessors to search, per Shard.

| Option | Default | What it does |
|---|---|---|
| `consolidate_at_runs` | `8` | Consolidate Tombstone runs into the base once this many accumulate. |
| `step_records` | `10000` | Committed records one visibility step consumes at most: bounds its working set. |
| `delete_chunk_keys` | `10000` | DocKeys per `DeleteDocKeys` chunk a Delete job appends. |
| `run_block_keys` | `1024` | Put seqs per block of a Tombstone run. |
| `interval` | `20ms` | How often the background visibility worker polls when idle, and waits after a failure. `0s` disables the worker. |
| `index_wait` | `30s` | How long a Delete job whose filter the indexes answer waits for the Segments to cover more of its Seqs before resolving the rest from the payloads. `0s` reads them at once. |
| `apply_interval` | `250ms` | After an apply step that caught up with the log, how much more the worker lets gather before the next step. `0s` steps at once. |

- `consolidate_at_runs` must be at least 2. `step_records` and `delete_chunk_keys` must be > 0.
  `run_block_keys` must be in 1 to 65536.
- `step_records` and `delete_chunk_keys` together must fit `memory.delete_worker_bytes`: the
  check is (`step_records` + `delete_chunk_keys`) x 576 bytes (a 512-byte Primary key plus 64).
  At the defaults that is 11,520,000 bytes (about 11 MiB) of the 32 MiB pool.
- A chunk of `delete_chunk_keys` keys must fit one maximal batch, as a replicated Shard proposes
  each chunk whole to its Replication group: `delete_chunk_keys` x 576 bytes, plus 64 KiB for
  the batch's other frames, must be at most 64 MiB, so `delete_chunk_keys` at most 116,394.
- `interval: 0s` is for embedders and tests (the caller then runs `VisibilityWorker`). Without
  a worker, Snapshot search never excludes a delete or an upsert's predecessor, Delete jobs
  never resolve and compaction never drops anything. Do not use it in the Server.
- `index_wait`: with a lagging derived worker, a Delete job costs a wait rather than a read of
  every unindexed Put. Lower it to resolve Delete jobs sooner at the cost of those reads.
- `apply_interval`: a delete or an upsert's predecessor can stay visible to Snapshot search up
  to this much longer, and a new document or Revision can show that much later: a document
  replaced shows once throughout, so the new Revision waits for the old one to go. Larger
  values let each step's flushes serve more records (on macOS each is a full flush that holds up
  the log's commits). A quiet log with a Delete job pending does not wait.

## 12. `vector`: the IVF/PQ vector index

The IVF/PQ index (ADR-0012), its Codebooks (ADR-0015) and how searches probe it (ADR-0011).

| Option | Default | What it does |
|---|---|---|
| `ivf_list_count` | `256` | The fewest coarse lists a Codebook is trained with. |
| `max_ivf_lists` | `2048` | The most lists a Codebook is trained with, whatever the Collection's size. |
| `nprobe` | `128` | Lists probed per query at `top_k` up to 10, doubling per decade of `top_k` above (2x at 100, 4x at 1,000), capped at the Codebook's lists. |
| `max_nprobe` | `512` | The widest probe any search starts with, scaled from `nprobe` or given by the request. |
| `rerank_factor` | `32` | Candidates reranked against raw vectors, as a multiple of `top_k`: per search, whatever its Shards. |
| `rerank_cache_fraction` | `0.0625` (1/16) | A rerank (or MaxSim rescore) caches the frames it reads in the block cache only when its candidates' rows are at most this fraction of `memory.block_cache_bytes`. |
| `training_sample_vectors` | `32768` | Vectors sampled from the Packs to train a Codebook. |
| `kmeans_iterations` | `10` | Lloyd iterations of k-means when training a Codebook (fewer once assignments settle). |
| `exact_filter_max_docs` | `4096` | A filtered vector search compares the raw vectors of every match exactly when the filter matches at most this many DocKeys in a Shard, instead of probing lists. |
| `trainer_interval` | `1s` | How often the Engine's Codebook trainer checks each Collection's vector definitions. `0s` disables it. |
| `drift_retrain_ratio` | `1.3` | Retrain once new vectors' mean squared error exceeds the installed Codebook's held-out baseline by this ratio. |
| `drift_min_vectors` | `32768` | New vectors a drift ratio rests on. |

- **List-count schedule.** A Codebook gets the largest power of two at most the square root of
  the Rowset entries of the Collection's Shards in the Engine together (each Shard probes the
  same lists, ADR-0015), clamped to `ivf_list_count..=max_ivf_lists`. At the defaults: 256
  lists below 256Ki entries, 512 from there, 1,024 at 1Mi, 2,048 from 4Mi.
- `ivf_list_count` must be > 0 and at most 65536; `max_ivf_lists` must be in
  `ivf_list_count` to 65536. 2,048 lists at 10M recalled as 4,096 per code scanned, with the
  lower p99 (ADR-0011).
- `nprobe` must be > 0 and at most `ivf_list_count`. 128 of 2,048 lists with rerank 32 recalled
  0.983 at p99 17 ms on the real set at 10M, against 0.959 at 64 and 16 (thoth-ng-1yy). Raise
  it for recall, lower it for latency.
- `max_nprobe` must be in `nprobe` to 65536. The Server refuses (400) a request whose
  `vector.nprobe` is outside 1 to `max_nprobe`. The Codebook's lists also cap it, and a filter
  may widen past it. 512 is the `top_k` 1,000 width: at 10M, 512 took 14 ms for a `top_k` 10
  search and 162 ms p99 with 12 at once; 1,024 took 25 ms and 281 ms (thoth-ng-iji2).
- `rerank_factor` must be > 0. PQ distances are coarse: at `nprobe` 128 on the real set at 10M,
  16 recalled 0.970 and 32 recalled 0.983 (thoth-ng-1yy). A search of several Shards keeps the
  best `top_k x rerank_factor` of all its Shards' candidates and reranks only those, each in
  its Shard: reranked per Shard, 4 Shards read 1.9 MB of frames per search at 10M against
  153 KB on 1 (thoth-ng-s2ev.2).
- `rerank_cache_fraction` must be finite and at least 0. The rows are estimated as the
  candidate count times a row's bytes. A larger rerank reads as an exact scan does, cached
  nowhere. At the default, a rerank of 1024-dim rows caches up to 6,144 candidates (`top_k` 192
  at rerank 32); without the bound, a `top_k` 1,000 search read about 80 MB into the cache per
  search and flushed what text searches, gets and small reranks rely on (thoth-ng-8x1c). `0`
  caches none; above 1, every rerank is cached as before.
- `training_sample_vectors` must be at least `ivf_list_count`. Each sample takes `dims + 8`
  bytes of the training's index-build worker share: 32768 x 1032 bytes is about 32 MiB at 1024
  dims, inside the 80 MiB share. Raise `memory.index_build_worker_bytes` with it. 8 to 16 per
  list recalled as well as 32 (thoth-ng-7oh); the default is 16 per list at 2,048 lists.
- `kmeans_iterations` must be > 0.
- `exact_filter_max_docs`: the exact path reads one Put's frame per match, on the rerank
  readers, cached nowhere. Raising it makes more filtered searches exact and read more.
- `trainer_interval`: each check converges the Shards' Codebook versions, then trains and
  installs one shared version when none is installed, one was lost, the list-count schedule
  wants more lists, or new vectors drifted. `0s` leaves training to the caller
  (`VectorIndex::maintain`, or `train` and `install`): for embedders and tests; in the Server
  no Codebook would ever be trained. In the Server, the Node that trains a Collection's
  Codebooks looks this often, and asks each Replica what it holds again after this interval
  when the last ask found something new, twice as long for each ask in a row that found the
  same, up to 64 times it: an idle Collection costs one call per Replica and vector definition
  every 64 intervals (clustering design section 7.3).
- `drift_retrain_ratio` must be above 1. The error is measured to the vector's list centroid or
  to its decoded code. Lower retrains sooner, at the cost of more training.
- `drift_min_vectors` must be > 0. No ratio is reported below it, and the estimate halves its
  sums once it holds twice as many, so it follows the latest vectors.

## 13. `search`

| Option | Default | What it does |
|---|---|---|
| `rrf_k` | `60` | Reciprocal rank fusion constant for hybrid queries. |
| `freshness_target` | `30s` | A Shard whose Indexing lag passes it has its appends rate limited to its derive rate: the Ingest throttle (ADR-0007)... |
| `freshness_resume` | `10s` | ...until the lag falls below this. |

- `rrf_k` must be > 0. A larger value flattens the weight of the top ranks in a hybrid fusion.
- `freshness_target` must be > 0; `freshness_resume` must be > 0 and below `freshness_target`;
  and `log.seal_age` must be below `freshness_resume`.
- `freshness_target` bounds how stale search may get under ingest. The owner lowered it from
  120 s to 30 s on 2026-11-10: at 120 s, ingest could burst past it and the lag reached about
  500 s (thoth-ng-q6s). Raising it lets ingest run faster for longer before the throttle, at the
  cost of staler search. A throttled write waits up to `server.ingest_wait`, then gets 429
  (section 16), to a replicated Shard as to one of a single copy. There the Primary Replica's own
  lag decides: the other Replicas index at their own pace, and one that falls too far behind is
  left out of searches instead.

## 14. `text_index`: BM25 text and filter indexes

The text and filter indexes (ADR-0003, ADR-0014): their file layout and query-time limits.

| Option | Default | What it does |
|---|---|---|
| `bm25_k1` | `1.2` | BM25 term-frequency saturation. |
| `bm25_b` | `0.75` | BM25 length normalization. |
| `postings_block_docs` | `128` | Postings per block: the unit of block-max WAND skipping and of a postings read. |
| `lexicon_page_bytes` | `16384` (16 KiB) | A lexicon page closes once its encoded keys and entries reach this size; pages are what the lexicon cache holds. |
| `numeric_block_entries` | `1024` | Entries per numeric docvalue block: the unit of a range read. |
| `max_top_k` | `10000` | Largest `top_k` a query may ask for. |
| `max_filter_depth` | `64` | Deepest filter tree a query (or a Delete job) may send: bounds evaluation's recursion. |
| `max_filter_leaves` | `1024` | Most leaves (`Eq`, `In`, `Range`) in one query's (or Delete job's) filter. |
| `vector_candidate_expansion` | `4` | A hybrid query's vector clause widens to at most this many times `top_k` candidates when exclusions or the filter leave fewer than `top_k`. |

- `bm25_k1` must be finite and at least 0; `bm25_b` must be in [0, 1].
- `postings_block_docs` and `numeric_block_entries` must be in 1 to 65536. `lexicon_page_bytes`,
  `max_top_k`, `max_filter_depth`, `max_filter_leaves` and `vector_candidate_expansion` must be
  > 0.
- `postings_block_docs`, `lexicon_page_bytes` and `numeric_block_entries` shape the files
  written; the code does not say whether existing files are affected by a change.
- `max_top_k`, `max_filter_depth` and `max_filter_leaves` are request limits: the Server
  refuses a search past `max_top_k` with 400, and the engine refuses a filter past the other two.
  A rescore window must also be at most `max_top_k`.

## 15. `memory`: the memory budget and its pools

Hard RAM budgets per pool. Their sum must fit `engine_budget_bytes`. Unless noted, a pool is
one per Engine, shared by all Shards.

| Option | Default | What it does |
|---|---|---|
| `engine_budget_bytes` | `1610612736` (1.5 GiB) | The ceiling the pools' sum is checked against at start. |
| `ingest_bytes` | `83886080` (80 MiB) | Ingest and Batch compression buffers, including the group-commit backlog. |
| `memtable_bytes` | `33554432` (32 MiB) | One PK directory memtable's heap. Pool: x (2 + `pk_directory.memtable_queue_depth`). |
| `op_cache_bytes` | `8388608` (8 MiB) | Operation directories, all Shards together: half fjall's block cache, half their active memtables. Pool: x 2. |
| `block_cache_bytes` | `201326592` (192 MiB) | Canonical block cache. |
| `block_dir_cache_bytes` | `83886080` (80 MiB) | Pack block directory cache. About 1.5 B per Put: about 55M Puts' Packs. |
| `frame_table_cache_bytes` | `16777216` (16 MiB) | Each Pack's decoded frame table, admitted only into free room. A hit saves a rerank the table read. About 12 B per Put. |
| `projection_cache_bytes` | `16777216` (16 MiB) | Verified Projection indexes for positioned row reads. |
| `lexicon_cache_bytes` | `67108864` (64 MiB) | BM25 lexicon pages and filter dictionary blocks. |
| `filter_cache_bytes` | `16777216` (16 MiB) | Numeric filters' matches per Segment and predicate, kept only for evaluations that read many blocks. |
| `ann_cache_bytes` | `100663296` (96 MiB) | ANN routing, Codebooks and candidate buffers. A Codebook at 2,048 lists x 1024 dims is about 9 MiB. |
| `ann_resident_bytes` | `301989888` (288 MiB) | Resident lists: PQ codes and Ordinals of whole Segments' list files, admitted only into free room. A probe of a resident Segment reads no list from disk. |
| `index_build_worker_bytes` | `83886080` (80 MiB) | Working memory of one index builder, Backfill or Codebook training. |
| `index_build_workers` | `3` | Index-build worker shares. Pool: `index_build_worker_bytes` x this. |
| `delete_worker_bytes` | `33554432` (32 MiB) | The bound on one visibility step's working set (its records and a Delete job chunk's keys), checked at start. Not reserved at run time: each Shard's visibility worker holds up to this, so N Shards up to N times it, while the budget counts it once. |
| `query_bytes` | `67108864` (64 MiB) | Query candidates and filter operations, plus cached exclusion sets. |
| `compaction_bytes` | `83886080` (80 MiB) | Canonical, visibility and index compaction buffers. |

Constraints:

- Every field must be > 0.
- **The pools must sum to at most `engine_budget_bytes`.** The sum counts `memtable_bytes` x
  (2 + `memtable_queue_depth`), `op_cache_bytes` x 2 and `index_build_worker_bytes` x
  `index_build_workers`; every other pool once. At the defaults the pools sum to 1,408 MiB:
  80 + 128 + 16 + 192 + 80 + 16 + 16 + 64 + 16 + 96 + 288 + 240 + 32 + 64 + 80. The 128 MiB
  left is headroom for what glibc keeps between trims.
- `ingest_bytes` must hold one maximal Batch: at least `67108864` (64 MiB).
- `block_cache_bytes` and `index_build_worker_bytes` must hold one block read: at least
  `524288` (512 KiB, twice the largest block target).
- `compaction_bytes` must hold the Pack builder's buffers plus one block read: with `lz4` at the
  default block size that is 1,074,810 bytes (about 1 MiB).
- **The index-build pool must hold one worker share plus one oversized record**:
  `index_build_worker_bytes` x `index_build_workers` >= `index_build_worker_bytes` +
  67,174,412 bytes (one 64 MiB record's frame with its header). At 80 MiB a share this needs at
  least 2 workers; otherwise a build waiting for such a record would wait forever.
- `projection.chunk_bytes` x 2 must fit `index_build_worker_bytes`, and the visibility working
  set must fit `delete_worker_bytes` (sections 10 and 11).

What each pool does when it is full:

- The caches (`block_cache`, `block_dir_cache`, `projection_cache`, `lexicon_cache`,
  `filter_cache`, `ann_cache`) evict least-recently-used entries. A miss reads from disk.
- `frame_table_cache` and `ann_resident` admit an entry only into free room: nothing is
  evicted for a newcomer, and what does not fit is read from disk each time it is needed.
- `ingest_bytes` backpressures writes: a Batch waits for room (in the Server, up to
  `server.ingest_wait`, then 429). All the Shards of a Node share it, the replicated ones too: a
  write to one holds its bytes until its Replication WAL holds it, and each Replica takes them again
  while it applies it. Applying may go past the budget by 1 MiB, or by one Batch larger than that.
- `index_build`: a build that finds no room waits `projection.backoff_interval` and tries
  again, so a small pool slows indexing and can raise the Indexing lag.
- `query_bytes`: a hold the pool has no room for is charged nothing and counted in
  `thoth_pool_query_over_budget_total`; the search is not refused.

When to change them:

- The default 1.5 GiB budget suits a small machine or a container. On a larger machine raise
  `engine_budget_bytes` and give the extra to the pools your workload reads from. The bench's
  `thoth-bench/config/gate-4g.yaml`, `gate-16g.yaml` and `droplet-32g-balanced.yaml` are
  worked examples (each comment says what the extra went to).
- `ann_resident_bytes`: about 84 B per entry with 1024-dim vectors (a 4-byte Ordinal and 160
  4-bit PQ codes), dead Revisions included: about 7.9 GiB per 100M documents holds every list
  (ADR-0011). The default holds about 3.6M entries. Size it to the vector data you want served
  without list reads.
- `block_dir_cache_bytes` (about 1.5 B per Put) and `frame_table_cache_bytes` (about 12 B per
  Put) scale with the documents stored.
- `index_build_workers`: 3 lets a rebuild or the trainer hold one share without halving the
  builds (owner, 2026-11-09, thoth-ng-j6d).
- The Server's `server.request_bytes` (256 MiB by default) sits beside this budget, not in it.
  Add both when sizing the host or the container's memory limit.

## 16. `server`: the Server

The Server's own settings (`docs/design/api-layer-design.md`, sections 4.2 and 12).

| Option | Default | What it does |
|---|---|---|
| `data_dir` | none: **required** | The one data directory the process owns. |
| `api_bind` | `127.0.0.1:8080` | Address of the API listener. |
| `api_address` | the address `api_bind` binds | Where clients reach this Node's API, `host:port`, as the cluster records it and `GET /cluster/nodes` lists it (`docs/design/api-layer-design.md` section 6.10). Recorded as `cluster_address` is. In Kubernetes, each pod's stable name (`docs/operations/kubernetes.md`). |
| `admin_bind` | `127.0.0.1:8081` | Address of the admin listener (`/livez`, `/readyz`, `/stats`, `/metrics`). |
| `tenant.name` | `default` | The one Tenant v1 serves: the `{tenant}` in every API path. |
| `tenant.id` | `1` | That Tenant's id, stored with its Collections in the Catalog. |
| `max_collections_per_tenant` | `1` | Active Collections the Tenant may hold; one more create is answered 409 `collection_limit`. |
| `max_shards_per_collection` | `32` | Most Shards a Collection may ask for. |
| `max_document_bytes` | `16777216` (16 MiB) | Largest body of a single-document request. |
| `max_batch_bytes` | `16777216` (16 MiB) | Largest body of a batch request. |
| `max_batch_documents` | `10000` | Most documents in a batch request. |
| `management_key_file` | none: **required** | The management keys, one per line, read at start. A management key may create, alter and drop Collections and is accepted on every call. |
| `document_key_file` | none: **required** | The document-and-search keys, one per line, read at start. May be empty. Accepted on every call except creating, altering and dropping a Collection. |
| `cluster_key_file` | none | The cluster key, the file's one line, the same file on every Node, read at start; every call between Nodes carries it. Without it the Server is a cluster of one that no Node reaches: it binds no cluster listener, joins no cluster and lets no Node join its own (`docs/design/clustering-design.md` section 4). |
| `cluster_bind` | `127.0.0.1:8082` | Address of the cluster listener, bound only with a cluster key. |
| `cluster_address` | the address `cluster_bind` binds | Where the other Nodes reach this one, `host:port`, as the cluster records it; a host name is resolved when a connection is made. Required when `cluster_bind` binds every interface. A Node started with another one is recorded at it through the Leader (section 13 there, Joining). In Kubernetes, each pod's stable name (`docs/operations/kubernetes.md`). |
| `raise_cluster_level` | `auto` | Who raises the cluster level, the earliest release every Node runs (`docs/design/clustering-design.md` section 13.5): `auto`, the Leader, by itself, once every Node is recorded at the new release; `manual`, only an operator, with `POST /cluster/level` (`docs/design/api-layer-design.md` section 6.10), and a new Server then starts with no level and does not wait for one. Until the level is raised the Nodes can go back to the earlier release: `manual` holds that window open through an upgrade. What a release adds that an earlier one cannot read waits for its level: replicated Collections (`data_replicas` above 1) and `PUT /cluster/replication-heartbeat` are refused, 409 `level_refused`, until the level is 0.0.4. Until then too, as in earlier releases, one of two alters of a Collection sent at once through two Nodes may undo the other, and a reset confirmed on a Node whose Catalog is behind may remove a live copy of the Shard: compare `GET /cluster/placement` on several Nodes first. **Set the same value on every Node**: any Node may lead, and one of `auto` that leads raises the level. |
| `request_deadline` | `30s` | A call still running past it is answered 504; a write's outcome is then unknown. |
| `ingest_wait` | `1s` | How long a write may wait on the Ingest throttle and the ingest budgets before it is refused with 429 `backpressure`. `0s` refuses it the moment one of them holds it. A write to a replicated Shard waits on its Primary Replica's Node, and waits again, as long at most, if the Primary Replica changes meanwhile. |
| `request_bytes` | `268435456` (256 MiB) | Budget for the bodies of document writes being read, encoded and appended. A request it cannot hold is refused at once with 429 `overloaded`. |
| `max_pending_delete_jobs` | `8` | Delete jobs pending per Collection; one more submit is answered 429. |
| `max_searches_in_flight` | `0` | Searches in flight, in a cluster with the search rounds other Nodes send; one more search sent to this Node is refused at once with 429 `overloaded`. A round another Node sends is never refused for want of a place: it takes one while under twice the cap, and otherwise waits for one, up to `request_deadline`. A search waiting between its rounds for a replicated Shard's Replica to answer it, whatever they refused for, holds no place while it waits, and takes one again for each round it runs again, refused 429 then if none is free, or answered 503 as past its wait if that wait is over; so a long wait against a small cap can still refuse some searches 429; how many wait at once is `max_searches_waiting`'s. `0` is `searches_per_search_turn` x the Engine's searching cores x the Nodes in the cluster, as this Node's Catalog lists them (1 on a single Server); it follows the cluster as Nodes join and leave. Reported as `thoth_api_max_searches_in_flight`. |
| `searches_per_search_turn` | `4` | Places in the default search cap per Engine search turn (`cpu.max_searching_cores`) and per Node. Read only when `max_searches_in_flight` is `0`. |
| `max_searches_waiting` | `1024` | Searches this Node coordinates that may wait at once for a replicated Shard's Replica to answer them, as while the Shard fails over (the wait `replication_heartbeat` describes, 12 s at the defaults). A search's place is held from its first pause until it is answered, the rounds it runs again meanwhile included, and its request stays in memory all that time; in a pause it holds no place under `max_searches_in_flight`. A search that would pause while every place is held is refused at once with 429 `overloaded` and `Retry-After`. `0` refuses every search that would pause. Collections of one copy never pause so. |
| `move_stall_timeout` | `10m` | A Move whose destination reads nothing from its source, takes no step and does not wait, caught up, until it can lead for this long is cancelled by the Leader (`docs/design/clustering-design.md` section 8). Its time does not run for a Move at its catch-up while the source is down or out of the cluster: the destination's copy may be the Shard's only one (section 13.3 there). It must outlast the source's export of the largest Shard, which reads every file before the first is copied. |
| `move_bytes_per_second` | `64Mi` | The bytes a Move's destination reads from its source each second, its copy's and its catch-up's alike, so that the source's searches and writes keep near their usual latency while a Shard moves (`docs/design/clustering-design.md` section 8). `0` reads as fast as both Nodes go. A catch-up whose source is written faster than this goes on unpaced, so the pace never keeps a Move from catching up. Each Move has its own: Moves from one source add up. |
| `search_freshness_bound` | `30s` | A Replica of a replicated Shard (`data_replicas` above 1) answers a search that does not ask `allow_stale` only under a Confirmation it asked its Primary Replica for no longer ago than this, less `search_clock_margin`, on its own clock, and that its Segments and Visibility generation cover (`docs/design/replication-wal-design.md` section 6). So an unflagged answer misses no write acknowledged more than this before the search was sent. A Replica past it refuses the search and another is asked; once none may answer, the request's policy decides: wait, leave the Shard out (`allow_partial`) or answer it stale, flagged `failover` (`allow_stale`). Not `search.freshness_target`, which bounds a Replica's Indexing lag. |
| `search_probe_interval` | `1s` | How often each Replica of a replicated Shard asks its Primary Replica for a Confirmation (a probe): every Replica, searched lately or not, each Shard on its own, as a Replica not probed holds no Confirmation to answer the next search under. A probe rides the group's next heartbeat. |
| `search_clock_margin` | `100ms` | Taken off `search_freshness_bound`: how much the clock a Replica ages its Confirmations on may run slow over the bound, as NTP slews it. |
| `replication_heartbeat` | `1s` | The heartbeat interval of every Shard's Replication group, on a Collection created with `data_replicas` above 1 (`docs/design/replication-wal-design.md` section 11), **for a new cluster only**: the Node that starts a cluster records it in the Catalog, and from then on every Node builds its groups from the Catalog's value, whatever its own file says (a Node whose file disagrees logs it once, as its first group starts); an operator changes it with `PUT /cluster/replication-heartbeat` (below). A Data Replica that hears nothing from its Primary Replica for seven to eight times it (openraft's lease, four times it, then an election timeout of three to four times it) starts an election, so it sets how long writes and gets wait after a Primary Replica's Node is lost; a Primary Replica that hears no majority for twelve times it steps down. A search of a Shard none of whose Replicas answers it, for a lost majority or any other refusal (a Codebook or a Schema not installed yet, a Search-only Replica installing a Shard snapshot, the Nodes holding its Replicas restarting), waits for one that does twice its longest election timeout, heartbeat and probe interval, of this Node's timing and every other's in use (ten times it and two probe intervals, 12 s at the defaults, while every Node runs one value), at most nine tenths of `request_deadline`, then is answered 503, with `Retry-After` only when a Replica last refused it as not eligible, as one not fresh does. The Catalog's own Raft keeps its settings. Collections of one copy have no Replication group and ignore it. |
| `replication_log_bytes` | `0` | The disk budget, in bytes, of this Node's Replication WALs: what every replicated Shard (`data_replicas` above 1) here keeps of its group's recent writes, together, so that a Replica that was away catches up from them (`docs/design/replication-wal-design.md` section 9). `0` is a tenth of the disk that holds `data_dir`. Whatever is set, never more than half of what that disk has free plus what they take. Over it, the largest are cut to one level and the others keep all they have; a Replica that lacks more than its Shard's log is sent a whole Shard snapshot instead. |

Constraints:

- `data_dir`, `management_key_file` and `document_key_file` must be set, and both key files
  must be readable at start.
- `tenant.name` must be 1 to 63 lowercase letters, digits, `-` or `_`.
- `max_shards_per_collection` must be > 0.
- `searches_per_search_turn` must be > 0.
- `max_batch_documents` must be at most 10000, the engine's limit of a Batch.
- `request_deadline` must be > 0, and `ingest_wait` must be shorter than it (otherwise a held
  write would be answered 504 before it could get its 429).
- `move_stall_timeout` must be > 0.
- `request_bytes` must be at least the larger of `max_document_bytes` and `max_batch_bytes`.
- `cluster_address` is required when `cluster_bind` binds every interface (`0.0.0.0`), and must
  be `host:port` with a port above 0, as must `api_address` when set. A cluster key file that is
  set must hold a key.
- `raise_cluster_level` must be `auto` or `manual`.
- `replication_heartbeat` must be 1ms to 60s.
- `replication_log_bytes` must be `0` or at least 8 MiB, what each Shard keeps whatever the budget.
- `search_probe_interval` must be > 0, and `search_freshness_bound` longer than
  `search_probe_interval` and `search_clock_margin` together (otherwise a Confirmation expires
  before the next is asked for).

When to change them:

- **`api_bind`, `admin_bind`**: loopback by default; exposing either is an explicit change. In
  Docker both are `0.0.0.0` and `-p` decides what the host exposes (`docs/operations/docker.md`). The admin
  port has no key, but its routes only read.
- **`max_shards_per_collection`**: 32 is the largest count measured, not a recommendation. On
  one machine more Shards cost search throughput and buy no ingest (`docs/design/api-layer-design.md`,
  section 12.1).
- **`max_searches_in_flight`**: on a single Server the default is 4 x
  `cpu.max_searching_cores`, as derived in section 9 (8 on 4 cores, 24 on 12, 32 on 16): one search
  holds one turn however many Shards its Collection has, so the cap counts searches, not Shard
  searches. In a cluster of N Nodes the default is N times that (thoth-ng-yyyx.73): a search
  spread over the Nodes holds a place on every Node it reaches, each call about 1/N of its
  work, and the cluster serves about N times one Node's searches, so at the same CPU a Node
  holds about N times the places of a single Server, and a cap sized for one Node would refuse
  429 at about 1/N of its CPU, whatever the cores per Node. Each Node reads its Catalog's Node
  count as it takes each place: when a Node leaves, the places already held are kept and only
  new ones are refused until the count is under the new cap. Past the cap a search does not
  queue, so clients see 429 rather than growing latency. In a cluster only the Node a search is
  sent to refuses it: the rounds of searches other Nodes admitted take the places from the cap to
  twice the cap, then wait for one, so a Node may hold up to twice this many (thoth-ng-yyyx.136). Raise it if a bursty client gets 429s
  while the CPU has room; lower it to keep tail latency down. A value set here is the cap
  whatever the Nodes. `docs/operations/docker.md` shows 64 as an example.
- **`searches_per_search_turn`**: the 4 of the default above, the places a Node gives each of
  its search turns; it scales the default cap on a single Server and on every Node of a
  cluster alike. It exists because the right number may depend on the cores per Node: a
  measurement may show that more than 4 places per turn keep the CPU busy without 429s. Change
  it rather than set `max_searches_in_flight`, which then stops following the Nodes.
- **`request_deadline`**: raise it for large batch writes or deep searches on a slow host.
- **`ingest_wait`**: the default absorbs a brief pause without the client seeing it. `0s` makes
  every throttled write fail fast. The 429 carries a `Retry-After`.
- **`move_bytes_per_second`**: a Move's copy takes about the Shard's files over this, and its
  catch-up the log written meanwhile over this less the Shard's write rate. At 10M documents
  (29 GB of files) the default copies in about 7 minutes, where unpaced the copy took 1.6
  minutes and doubled the source's search p99 (`docs/design/clustering-design.md` section 8). Lower it
  if the source's searches slow during a Move; raise it, or set `0`, when a Move must end fast,
  as when emptying a Node. The export's hash, which reads every file of the Shard once before
  the copy, is not paced.
- **`replication_heartbeat`**: a trade between failover time and idle cost. Measured on one
  host with 500 Shards a Node (`docs/performance/replication-measures.md` section 9), writes
  resumed after a Primary Replica's Node was killed in 7.5 s at `1s`, 14.9 s at `2s` and 36.9 s
  at `5s`, while a Data Replica's Node took 56 %, 51 % and 48 % of a core at idle. At `5s` a
  failover outlasts the 30 s Freshness bound, so complete searches are refused for part of it.
  Raise it to `2s` only if a Node holding many Shards needs the CPU. **The value lives in the
  Catalog**, not in this file: the file sets it for a cluster this Node starts, and is read
  again only while the Catalog records none, as in a cluster started before release 0.0.4, or
  below that cluster level (`raise_cluster_level: manual`), where each Node runs its own file's
  value as before. To change it on a running cluster, call `PUT /cluster/replication-heartbeat`
  with `{"replication_heartbeat_ms": 2000}` on any Node's admin port, with a management key
  (`docs/design/api-layer-design.md` section 6.10), then restart the Nodes one after another:
  openraft fixes a group's timing as it starts, so each Node takes the new value up at its next
  restart. Each Node commits the timing it means to run in the Catalog before its first group
  starts, and the Catalog accepts it only if it is safe with every other Node's: until every
  Node runs a timing the new value fits, a Node that restarts runs the shorter of the old and
  new values as its heartbeat and the longer for its election timeouts, lease and step-down
  margin, so no Replica times out between its Primary Replica's heartbeats whatever mix of
  Nodes runs, even after two changes in a row; once every other Node runs such a timing, the
  next Node to restart runs the new value alone. **So one rolling restart is not enough to run
  the new value everywhere**: after it the Node restarted last runs the new value alone and the
  others the pair, until their next restart. Lowering the heartbeat, from 5 s to 1 s for
  example, gives the faster failover only after a second rolling restart; raising it saves its
  CPU only then too. A Node no Catalog Leader answers within 10 s as its first Replica opens
  runs its committed timing widened by the one it proposed until its next restart, and its
  Replicas wait no longer; one that committed none yet, as a Node that joins, waits for a
  Catalog Leader before its first group starts. Its creates, drops and alters do not wait for
  either, and `/readyz` answers 503 meanwhile, naming the timing under `waiting`. A Node lost and never removed keeps every Node that restarts on the
  pair: remove it
  (`DELETE /cluster/nodes/{id}`). `GET /cluster/nodes` lists the Catalog's value,
  `replication_heartbeat_ms`, and each Node's timing in use, `heartbeat_in_use`: its
  `heartbeat_ms`, and the `election_ms` its election timeouts are three to four times.
- **`replication_log_bytes`**: how long a Node may be away before its Shards need whole Shard
  snapshots: about the budget over the bytes written to this Node's Shards a second, and never
  more than the last 100,000 writes of each Shard. Raise it if short restarts end in Shard
  snapshots and the disk has room. Set it by hand where the file system shows more than this Node
  may use: a quota, a container's storage limit, a disk shared with other processes. The Node
  reads only what the file system reports. If that does not read, it logs so and uses the value
  set, or 10 GiB. Each Shard keeps 8 MiB whatever the budget, so 1,000 Shards may take 8 GiB.
  In memory each write kept takes some 130 bytes, and a Node keeps 4,000,000 at most, 520 MB,
  and up to 40 MB more for those not indexed yet. A start takes up to 256 MiB more while it reads
  the logs: each Shard's last segment, up to 64 MiB, and what its last checkpoint did not cover.
  The process may also stay larger than what it uses, as the allocator keeps freed memory: a test
  of the logs alone showed it, and it was not seen in a Server.
  Logs over the budget for a minute, as 8 MiB of each Shard are more than it, are warned of once.
  `GET /metrics` gives `thoth_replication_log_bytes`, what they take, and
  `thoth_replication_log_budget_bytes`, the budget in force, both once a second.
  A Shard's log must keep every write since a Shard snapshot it sends was captured. So that one to a
  Data Replica fits the Shard's share of the budget, the Shard's writes are slowed while it lasts,
  where they would outrun it: to a tenth of their rate at the least, and for an hour in all at most
  for each Node it goes to, refilled by 6 minutes an hour. A Search-only Replica's slows none.
  - `writes are slowed so that the Shard snapshots this Node sends Node ... fit`: clients may be
    answered 429 until `writes are no longer slowed`, a minute after the last one waited.
    `thoth_replication_shards_slowed` counts the Shards whose writes waited in the last second.
    Nothing need be done: the Node named gets its copies back. To shorten it, raise the budget, or
    find why that Node is slow to take them.
  - `too little is left of the hour`: writes to that Node's Shards run at full speed again, and the
    transfers that do not fit are given up. That Node stays slow, or its Shards are written faster
    than it takes them: find why, in its disk or the network, or replace it.
  A Shard snapshot that would take the log past the share all the same is given up, so its Shard
  stays one Replica short: the Node warns, once a minute at most, `Shard snapshot not installed`
  with the Shard, the Node it was for, the bytes left to send and the speed, counts it in
  `thoth_replication_snapshots_given_up_total`, and sends another after a longer wait each time, 10
  minutes at most. If it repeats, the budget is less than what the Shard is written while a
  transfer lasts: raise it, have clients write less until the Replica is whole, or find why the
  transfer is slow, in the network or on that Node's disk.
- **`search_freshness_bound`, `search_probe_interval`, `search_clock_margin`**: measured on one
  host of 4 Nodes (`docs/performance/replication-measures.md` sections 9 and 10). Under 50
  writes a second the Confirmation a search was answered under was 3.0 s old p50 and 5.8 s p99:
  it follows the Visibility lag (2.6 s p50, the same as on a Collection of one copy), not the
  probe interval, as a probe's Confirmation came 9 ms p50 and 39 ms p99 after its asking. After
  the Primary Replica's Node was killed it reached 12.6 s p99, and writes failed over in 7.5 s
  at a 1 s heartbeat, both inside the 30 s bound, so no search was held or flagged. Lower the
  bound and searches are refused by default, and flagged with `allow_stale`, whenever indexing
  or a failover falls behind it: keep it well above the p99 Visibility lag and the failover,
  about 7.5 heartbeats. At a 5 s heartbeat the failover, 37 s, outlasts 30 s: complete searches
  were held 12 to 14 s and `allow_stale` ones flagged; raise the bound past the failover if you
  raise the heartbeat. The probe interval trades idle cost for Confirmation age: at 500 Shards a
  Node, probing every 5 s rather than 1 s saved a Data Replica's Node 3 to 4 points of a core
  and the host 606 KB/s of loopback, but would add up to 4 s to a Confirmation's age, and 8 s
  to a search's wait for a failover (20 s rather than 12 s). The clock margin covers a
  clock slewed at NTP's most, 0.05 %, which loses 15 ms over 30 s: scale it with the bound, and
  raise it where a clock may run slower.
- **`max_searches_waiting`**: bounds the memory of searches waiting out a failover. At the
  default wait (12 s), 1024 lets about 85 searches a second by the default policy wait on Shards
  none of whose Replicas answers before one is refused; past that clients see 429 rather than a
  Node's memory growing with their rate. A search allowing stale results waits only once every
  Replica has refused even a stale answer. Raise it if clients would rather wait out a failover
  than retry; lower it on a small host.
- **`request_bytes`**: a request holds its share until it is answered, so while its Batches
  commit its bytes count here and in `memory.ingest_bytes`. Lower it on a small host; raise it
  for many concurrent large batch writes.
- **`max_document_bytes`, `max_batch_bytes`, `max_batch_documents`**: request size limits; a
  larger body is refused with 413. Other requests' bodies are capped at 2 MiB, not
  configurable.
- **`raise_cluster_level`**: set `manual` on every Node before an upgrade you may want to undo
  without restoring volumes, as from v0.0.2 to 0.0.3, whose first raise v0.0.2 cannot read:
  even a single Server raises the level at its first start on the new release. v0.0.2 refuses
  the setting as an unknown field, and exits: set it in the change that sets the new release,
  and take it out in the one that sets v0.0.2 back. Once the new release is checked on every
  Node, and `GET /cluster/nodes` lists `level_due`, finish with `POST /cluster/level`; then set
  `auto` back, or keep `manual` and make the call after each upgrade. Stage 2's features wait
  for the raise (`docs/operations/kubernetes.md`, Going back after an upgrade).
- **`tenant`**: v1 serves one Tenant. Each Collection records the Tenant id it was created
  with; what changing `tenant.id` on an existing `data_dir` does is not documented in the code.

## 17. Interactions

**The memory budget and its pools.** `engine_budget_bytes` does nothing at run time: it is the
ceiling the pools' sum is checked against at start. Raising one pool without raising the budget
(or lowering another pool) fails the start with
`invalid config value for memory.engine_budget_bytes: pools need N bytes, more than the budget`.
Some pools are multiplied before the sum:

- `memtable_bytes` x (2 + `pk_directory.memtable_queue_depth`): raising the queue depth by one
  costs one more `memtable_bytes`.
- `op_cache_bytes` x 2.
- `index_build_worker_bytes` x `index_build_workers`.

Process memory is more than the budget: add the Server's `request_bytes`, the allocator's
retained memory (the default leaves 128 MiB of headroom for it) and thread stacks.

**Floors tied to other options.**

- `projection.chunk_bytes` x 2 <= `index_build_worker_bytes`.
- `training_sample_vectors` x (`dims` + 8) must fit one index-build share at training time (not
  checked at start: the dims are a Collection's).
- (`visibility.step_records` + `visibility.delete_chunk_keys`) x 576 <= `delete_worker_bytes`.
- `compaction_bytes` >= the Pack builder's buffers for `pack.block_target_max_bytes` and
  `pack.block_codec`, plus one block read.

**The CPU shares and the Server's search cap.** `cpu.cores` feeds `max_indexing_cores` (50%),
`max_searching_cores` (50%, at least 2) and `rerank_readers` (70%) when those are 0, and
`server.max_searches_in_flight` (when 0) is `server.searches_per_search_turn` (4) x the
searching cores x the Nodes in the cluster. So with every one at 0, setting `cpu.cores: 8` gives
4 indexing cores, 4 searching cores, 5 rerank readers and a Server cap of 16 searches, 48 on
each Node of a cluster of 3. Setting `max_searching_cores` directly also moves the Server cap;
setting `rerank_readers` does not.

**Time ordering.** `log.maintenance_interval` <= `log.seal_age` < `search.freshness_resume` <
`search.freshness_target`. Raising `seal_age` past 10 s needs `freshness_resume` (and maybe
`freshness_target`) raised first. On the Server side, `ingest_wait` < `request_deadline`.

**Size ordering.** `pack.block_target_min_bytes` <= `pack.block_target_max_bytes` <=
`log.seal_size_bytes`, and `compaction.small_pack_max_bytes` <= `log.seal_size_bytes`.

**Vector widths.** `vector.nprobe` <= `vector.ivf_list_count` <= `vector.max_ivf_lists`, and
`nprobe` <= `max_nprobe`; all at most 65536. `training_sample_vectors` >= `ivf_list_count`.
The Server accepts a request's `vector.nprobe` up to `max_nprobe`.

**Request limits.** `server.max_batch_documents` <= 10000. `server.request_bytes` >=
`max_document_bytes` and `max_batch_bytes`. A search's `top_k` is limited by the engine's
`text_index.max_top_k`, checked by the Server.

**Switches that turn work off.** `compaction.interval: 0s`, `visibility.interval: 0s` and
`vector.trainer_interval: 0s` disable a background worker and leave its work to the caller. The
Server never does that work itself, so in the Server they stop compaction, deletes and Codebook
training. They exist for embedders and tests.

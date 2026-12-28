# thoth-bench options

Every option of the `thoth-bench` crate: the `thoth-bench` binary and its workloads, the
`search-load` and `op-load` binaries, the examples, the environment variables and the scripts. Every default
below is the code's (`Default` impls and the argument parsers, 2026-11-25).

This is a reference. For procedures and results, read:

- `thoth-bench/README.md`: what each workload does, what it checks, and its CSV columns.
- `docs/performance/benchmark-msmarco-api.md`: the runbook for the `api` workload and `search-load`
  against a Server on its own machine (sections 4, 5, 7 and 11).
- `docs/operations/configuration.md`: every engine and Server option.
- `docs/performance/workload-sensitivities.md`: which settings move which numbers.

Contents:

1. [Quick start](#quick-start)
2. [The thoth-bench binary](#the-thoth-bench-binary)
3. [Workloads and their YAML](#workloads-and-their-yaml): `ingest-get`, `soak`, `api`
4. [The engine config (`--config`)](#the-engine-config---config)
5. [Shipped configs](#shipped-configs)
6. [The search-load binary](#the-search-load-binary)
7. [The op-load binary](#the-op-load-binary)
8. [Examples](#examples)
9. [Environment variables](#environment-variables)
10. [Scripts](#scripts)

## Quick start

Build once:

```bash
cargo build --release -p thoth-bench
```

**Fill a remote Server, ingest only** (the `api` workload; the Server runs on its own machine
and already allows `shards` Shards a Collection). Write `ingest-only.yaml`:

```yaml
dataset_dir: /abs/path/to/msmarco-api-set   # base.fbin, queries.fbin, corpus.jsonl, queries.jsonl
docs: 1000000
dims: 1024
shards: 1
ingest:
  closed: { clients: 8, docs: 500000 }
  open: { rate: 20, duration: 5m, max_in_flight: 64 }   # 20 Batches/s x 100 docs: 250 s
search:
  mix: { text: 1, vector: 1, hybrid: 1, filtered: 1 }
  closed: { clients: 8, duration: 0s }                   # 0s: this phase is skipped
  open: { rate: 50, duration: 0s, max_in_flight: 64 }    # at 0s, rate and max_in_flight may be 0
server:
  url: http://thoth-host:8080
  key_file: /abs/path/to/management.keys
  tenant: default
```

```bash
./target/release/thoth-bench --config thoth-bench/config/default.yaml \
  --workload api --workload-config ingest-only.yaml --report ingest.json
```

`--config` is read and validated but unused when `server.url` is set. The `bench` Collection
must not exist yet.

**Search load on the filled Collection** (8 users, one hybrid search a second each, 60 s after
a 10 s warmup):

```bash
./target/release/search-load --url http://thoth-host:8080 --key-file /abs/path/to/management.keys \
  --set /abs/path/to/msmarco-api-set --mode hybrid --users 8 --duration 60s --warmup 10s \
  --json load-hybrid-8.json
```

**A soak on one machine** (the engine in-process, 1M generated documents, the default mix):

```bash
./target/release/thoth-bench --config thoth-bench/config/default.yaml \
  --workload soak --workload-config thoth-bench/config/soak-balanced.yaml \
  --data-dir /path/to/empty/dir --csv soak.csv --plot soak.svg
```

## The thoth-bench binary

`thoth-bench/src/main.rs`. Four ways to run it:

```text
thoth-bench --config <engine.yaml> [--ticks N] [--interval-ms MS]
thoth-bench --config <engine.yaml> --workload ingest-get --data-dir <dir> [--workload-config <workload.yaml>] [--csv <out.csv>]
thoth-bench --config <engine.yaml> --workload soak --data-dir <dir> [--workload-config <workload.yaml>] [--csv <out.csv> [--plot <out.svg>]]
thoth-bench --config <engine.yaml> --workload api --workload-config <workload.yaml> [--data-dir <dir>] [--report <out.json>]
thoth-bench --help
```

| Flag | Default | Meaning |
|---|---|---|
| `--config <file>` | required | The engine config (`EngineConfig`), YAML. Read, parsed and validated on every run, whatever the workload. |
| `--workload <name>` | none | `ingest-get`, `soak` or `api`. Without it the binary only prints metrics snapshots (below). |
| `--workload-config <file>` | the workload's defaults | The workload's YAML. For `api` it is needed in practice: `dataset_dir` has no default. |
| `--data-dir <dir>` | none | Where the engine (or the in-process Server) writes. Required by `ingest-get` and `soak`. For `api`, required only when the workload has no `server.url`. Use an empty directory. |
| `--csv <file>` | stdout | `ingest-get` and `soak`: one row per tick. |
| `--plot <file>` | none | `soak`: an SVG of the CSV's columns against `docs_acked`, drawn after the run. Needs `--csv`. |
| `--report <file>` | none | `api`: the full report as JSON. Needs `--workload api`. |
| `--ticks <N>` | `1` | Without `--workload`: snapshots to print. |
| `--interval-ms <MS>` | `1000` | Without `--workload`: the pause between snapshots. |

- Every flag takes a value, except `--help` (or `-h`), which prints the usage to stdout and
  exits 0. A flag the parser does not know, a missing value or a number that does not parse is
  a usage error, and the error prints the usage.
- Without `--workload`, each tick prints `# tick N` and a snapshot of the engine's metrics to
  stdout, the pool budgets of `--config` included (`thoth_pool_budget_bytes{pool=...}`). Use it
  to check that a config loads and what its pools come to.
- The summary and the gate lines go to stderr. `ingest-get` and `soak` write the CSV to stdout
  when `--csv` is absent.
- `THOTH_LOG` sets the log filter (see [Environment variables](#environment-variables)). The
  default is `info`, and `warn` for `api`, whose in-process Server would log every request. A
  value that does not parse is named in a warning on stderr, and the default applies.

Exit codes:

| Code | When |
|---|---|
| `0` | The run passed, or `--help`. |
| `1` | The run failed: `--config` or `--workload-config` unreadable or invalid, the data directory unusable, a gate criterion failed (`ingest-get`, `soak`), or an `api` failure (transport error, an answer other than 200 or 429, recall under `min_recall_at_10`). |
| `2` | A bad command line: unknown flag, missing value, bad number, missing `--config`, unknown workload, `--workload ingest-get` or `soak` without `--data-dir`, `--report` without `--workload api`, `--plot` without `--csv`, or a flag the invocation would not use (below). |

A flag the invocation would not use is refused (exit 2, the message says why), so a command
line never seems to do more than it does:

- `--workload-config`, `--data-dir` or `--csv` without `--workload` ("needs --workload").
- `--ticks` or `--interval-ms` with a `--workload` ("is only used without --workload").
- `--csv` with `--workload api` ("is not used by the api workload": the api writes `--report`).
- `--plot` with `--workload ingest-get` or `api` (the SVG is drawn only by `soak`).

One flag is still accepted and ignored, as the parser cannot tell: `--data-dir` with
`--workload api` when the workload sets `server.url` (the workload file is read after the
command line).

## Workloads and their YAML

All three workload configs share these rules:

- Every field is optional unless marked required. An omitted field takes the default in the
  tables. An empty or absent `--workload-config` gives every default.
- Unknown fields are errors, at every level.
- Durations are humantime strings: `500ms`, `30s`, `10m`, `1h`.
- `payload_bytes` and `rss_slack_bytes` take bytes or a binary unit (`1Ki`, `64Mi`), as the engine
  config does (`docs/operations/configuration.md`, section 1).
- A config that fails validation stops the run before it starts, with exit 1.

### ingest-get

One Shard, writers and point readers, no search. `IngestGetConfig` in
`thoth-bench/src/ingest_get.rs`. What it checks: `thoth-bench/README.md`, "ingest-get".

| Field | Default | Meaning |
|---|---|---|
| `docs` | `1000000` | Documents to ingest. |
| `batch_docs` | `100` | Documents per Batch. |
| `payload_bytes` | `1000` | Bytes of each payload's blob field; the CBOR payload is a few bytes more. |
| `vector_dims` | `1024` | Dimensions of each document's f32 vector. |
| `ingest_threads` | `8` | Writers. |
| `get_threads` | `4` | Readers that `get` random acknowledged Primary keys. 0: none. |
| `rewrite_every` | `4` | After this many new Batches, a writer rewrites one of its earlier Batches (new version, delete or revival per document). 0: insert only. |
| `seed` | `42` | Seed of every generated payload and vector. |
| `tick_interval` | `1s` | One CSV row per tick. |

- `docs`, `batch_docs`, `vector_dims`, `ingest_threads` and `tick_interval` must be above 0.
- `payload_bytes` may be 0: the payload still holds the document's Primary key and version,
  so every read is still checked.
- The gate fails (exit 1) on any miss, stale read, resurrected delete or mismatch, a PK
  directory write stall above 0 s, or a pool above its budget at any tick.

### soak

`shards` Shards of one Engine, with writers, readers and searchers, every read and hit checked,
and pass criteria on memory, latency and recall. `SoakConfig` in `thoth-bench/src/soak.rs`.
What it checks and its CSV: `thoth-bench/README.md`, "soak".

| Field | Default | Meaning |
|---|---|---|
| `docs` | `1000000` | Documents to ingest, over every Shard. |
| `batch_docs` | `100` | Documents per Batch. Batch `b` goes to Shard `b % shards`. |
| `payload_bytes` | `1000` | Bytes of each document's generated Zipfian text. Unused with `real.text`. |
| `vector_dims` | `1024` | Dimensions of each vector. With `real`, must equal the files' dims. |
| `vector_latent_dims` | `16` | Dimensions of the space generated vectors are drawn in before the map into `vector_dims`. Also used for `multi_vector` rows. |
| `vocab_size` | `50000` | Words of the generated text's vocabulary. Unused with `real.text`. |
| `zipf_s` | `1.0` | Zipf exponent of the generated text. Unused with `real.text`. |
| `shards` | `1` | Shards of the one Engine. |
| `ingest_threads` | `8` | Writers. |
| `get_threads` | `4` | Readers. 0: none (the get p99 criterion then has no samples). |
| `search_threads` | `2` | Searchers, cycling BM25, ANN, hybrid and a filter check. 0: none. |
| `rewrite_every` | `4` | After this many new Batches, a writer rewrites one of its earlier Batches. 0: never. |
| `delete_every` | `50` | After this many new Batches, a writer deletes one of its earlier Batches with a Delete job (`cohort == b`). 0: never. |
| `search_top_k` | `10` | `top_k` of the searchers' BM25, ANN and hybrid searches. |
| `large_search_threads` | `0` | Extra threads that run only vector searches of `large_search_top_k`, judged by no criterion (CSV columns `large_searches`, `large_search_p99_s`). 0: none. |
| `large_search_top_k` | `1000` | `top_k` of those searches. |
| `slow_search_s` | `0.2` | A search slower than this, in seconds, logs where its time went (`soak slow search:` lines, and a summary at the end). 0: never. |
| `final_search_checks` | `1000` | Filter checks after the run, on Batches drawn at random. |
| `seed` | `42` | Seed of every generated document, query and choice. |
| `tick_interval` | `1s` | One CSV row and one judged sample per tick. |
| `settle_timeout` | `120s` | How long Delete jobs, then the indexes, may take to catch up after ingest. The recall waits within it too. |
| `linger` | `0s` | After ingest, readers and searchers go on for at most this long (CSV `lingering` 1, judged by no criterion) until the index-build pool has held nothing for `linger_quiet`. 0s: no linger. |
| `linger_quiet` | `60s` | See `linger`. |
| `criteria` | see below | Limits of the pass criteria. |
| `real` | none | Real embeddings (and text) instead of generated ones. See below. |
| `multi_vector` | none | Token vectors on every document. See below. |

- `docs`, `batch_docs`, `shards`, `ingest_threads`, `vector_dims`, `vector_latent_dims`,
  `vocab_size`, `search_top_k`, `large_search_top_k` and `tick_interval` must be above 0. They
  are checked even when `real` makes them unused.
- If the Delete jobs, the indexes or the recall's wait have not caught up within
  `settle_timeout`, the run fails.
- Every Shard must have trained its Codebook by the end, or the gate fails ("Shards without a
  Codebook"). A Shard trains at `vector.training_sample_vectors` vectors, or at half its share
  if that is fewer (engine config, below).

`criteria` (`Criteria`; every field optional):

| Field | Default | Meaning |
|---|---|---|
| `rss_slack_bytes` | `0` | Engine resident memory may exceed `memory.engine_budget_bytes` by this much. |
| `max_slope_fraction` | `0.05` | Over the second half of the run, each reservation pool may grow by this fraction of its budget, and memory no pool accounts for by this fraction of the engine budget. |
| `max_get_p99_growth` | `2.0` | The median per-tick get p99 over the last quarter of the documents may be this many times that over the second quarter. |
| `get_p99_floor_s` | `0.001` | A second-quarter get p99 below this counts as this, so sub-millisecond growth passes. |
| `max_search_text_p99_s` | `0.3` | Most p99 of the text searches over the last quarter of the documents, in seconds. |
| `max_search_vector_p99_s` | `0.3` | The same for vector searches. |
| `max_search_hybrid_p99_s` | `0.3` | The same for hybrid searches. |
| `min_recall_at_10` | `0.95` | Least ANN recall@10 after the run (100 queries, against exact neighbours). |

The zero-tolerance criteria (get misses, stale and resurrected gets, mismatches, search misses,
stale and phantom hits, Shards without a Codebook, a PK directory stall, a pool over its
budget) have no setting.

`real` (`RealConfig`; the layout `scripts/fetch-cohere-wiki.py` and `scripts/msmarco-api-set.py`
write):

| Field | Default | Meaning |
|---|---|---|
| `dir` | required | Holds `base.fbin` and `queries.fbin`; with `text`, also `corpus.jsonl` and `queries.jsonl`. |
| `text` | `false` | Document text from `corpus.jsonl` (line `i`: title, newline, text) and text queries from `queries.jsonl`'s titles. `false`: generated text. |

- `base.fbin` needs at least `docs` rows and `queries.fbin` at least 100, both of
  `vector_dims` dims. Otherwise the run stops before it starts. The error names
  `vector_dims` (for the `api` workload, which opens a set the same way, it names `dims`).
- A `corpus.jsonl` line over 1 MiB, or fewer than `docs` lines, is an error before the run.

`multi_vector` (`MultiVectorConfig`; all three fields required when the section is given):

| Field | Default | Meaning |
|---|---|---|
| `min_rows` | required | Least token vectors per version. |
| `max_rows` | required | Most token vectors per version; also the definition's `max_vectors`. |
| `dims` | required | Dimensions of each token vector. |

- `dims` must be above 0 and `0 < min_rows <= max_rows`.
- Before the run, each Shard is sent one Put of the wrong shape (`dims + 1`); ingest must refuse
  it, or the run stops.

### api

A thoth Server driven over HTTP: create the Collection `bench`, ingest closed loop then open
loop, wait until searchable, search closed loop then open loop, then measure vector recall@10.
`ApiConfig` in `thoth-bench/src/api.rs`. The phases and the report:
`thoth-bench/README.md`, "api", and `docs/performance/benchmark-msmarco-api.md`, sections 4 to 6.

Top level:

| Field | Default | Meaning |
|---|---|---|
| `dataset_dir` | required | Holds `base.fbin` and `queries.fbin`. With `corpus.jsonl` and `queries.jsonl` too, the documents' text and the text queries are theirs; otherwise both are generated. May hold truth files for the recall: `gt-ip-k10-<N>M.ibin`, or `gt-ip-k10-<count>.ibin` for a count that is not whole millions. |
| `docs` | `1000000` | Documents to ingest, closed loop then open loop. Document `i` is `base.fbin` row `i`, Primary key `doc-i`. |
| `dims` | `1024` | Vector dimensions: the Collection's `embedding` field. Must equal the files'. |
| `shards` | `1` | Shards of the `bench` Collection. |
| `cohorts` | `10` | Document `i`'s `cohort` field is `i % cohorts`, so a filtered search matches one document in `cohorts`. |
| `batch_docs` | `100` | Documents per ingest request (one Batch). Top level, not under `ingest`. |
| `vector_form` | `base64` | How vectors are sent: `base64` (little-endian f16, base64) or `array` (a JSON array of numbers). |
| `top_k` | `10` | `top_k` of the loops' searches. The recall searches always use 10. |
| `seed` | `42` | Seed of the generated text and of which search each request is. |
| `server` | see below | The Server to drive. |
| `ingest` | see below | The ingest loops. |
| `search` | see below | The search mix and loops. |
| `searchable_timeout` | `10m` | How long, after ingest, every Shard may take to index what it committed. Polled every 100 ms. |
| `min_recall_at_10` | `0.9` | Least vector recall@10, judged when it is measured. |
| `recall_nprobes` | `[]` | `vector.nprobe` values, e.g. `[32, 64, 128, 256, 512]`. When the recall is measured, it runs again at each, every recall search probing that many lists (thoth-ng-aywd.1). Empty: only the default-width pass. |
| `existing` | `false` | The Collection `bench` exists at `server.url` and holds rows `0..docs`, stored by an earlier run: no create and no ingest, only the wait until searchable, the searches and the recall. `spread-bar` measures one ingest on one Node, then again once Moves spread its Shards (thoth-ng-yyyx.66.1). Needs `server.url`. |
| `data_replicas` | `1` | The `bench` Collection's `data_replicas`: above 1, each Shard runs a Replication group of that many Data Replicas, each on a Node of its own, so the Server at `server.url` must be one Node of a cluster of at least that many. Sent only above 1, so a Collection of one copy is declared as before. The create is sent again while it answers 503 (each Shard's group not yet led), for 2 minutes (thoth-ng-5eyq.15). |
| `search_replicas` | none | The `bench` Collection's `search_replicas`: the Replicas of each Shard, Data Replicas included; above `data_replicas`, the rest are Search-only Replicas. At least `data_replicas`. Sent only when set. |

`server` (`Target`; every field optional):

| Field | Default | Meaning |
|---|---|---|
| `url` | none | `http://host:port` of the Server's API listener. Absent: the bench starts a Server in-process over `--data-dir`. |
| `key_file` | none | A management key of that Server on its first line. Required with `url`. |
| `tenant` | `default` | The tenant the Collection is created under. |

`ingest` (`IngestConfig`). Give the whole section or none of it: once `ingest` is present,
`closed` and `open` and all their fields are required.

| Field | Default | Meaning |
|---|---|---|
| `closed.clients` | `8` | Closed-loop clients, each sending its next Batch when its last is answered. |
| `closed.docs` | `500000` | Documents the closed loop ingests (rows `0..closed.docs`). The open loop has the rest of `docs`, none if it equals `docs`. |
| `open.rate` | `10.0` | Batches per second the open loop sends: `rate × batch_docs` documents a second. |
| `open.duration` | `600s` | How long the open loop runs. It also ends once every document is sent. |
| `open.max_in_flight` | `64` | A Batch due while this many are in flight is dropped (counted) and sent later in the loop. |

`search` (`SearchConfig`). Give the whole section or none of it: `mix`, `closed` and `open` and
all their fields are required once `search` is present.

| Field | Default | Meaning |
|---|---|---|
| `mix.text` | `1` | Weight of text searches (a query's title, or 1 to 3 generated words). |
| `mix.vector` | `1` | Weight of vector searches (`queries.fbin` rows). |
| `mix.hybrid` | `1` | Weight of hybrid searches (title and vector of the same query). |
| `mix.filtered` | `1` | Weight of vector searches under `cohort == x % cohorts`. |
| `closed.clients` | `8` | Closed-loop search clients. |
| `closed.duration` | `60s` | How long the closed loop runs. `0s`: skipped. |
| `open.rate` | `50.0` | Searches per second the open loop sends. |
| `open.duration` | `60s` | How long the open loop runs. `0s`: skipped. |
| `open.max_in_flight` | `64` | A search due while this many are in flight is dropped and counted. |

Validation (the first that fails is reported):

- `dataset_dir` is required.
- `docs`, `dims`, `shards`, `cohorts`, `batch_docs`, `top_k`, `ingest.closed.clients` and
  `search.closed.clients` must be above 0.
- `ingest.closed.docs` must be above 0 and at most `docs`. At `docs` the ingest is wholly
  closed loop: the open loop has nothing to send and its loop reports 0 requests.
- An open loop needs `rate` and `max_in_flight` above 0 (and `rate` finite), unless its
  `duration` is `0s`: it then never sends, and both may be 0.
- `search.mix` needs at least one weight above 0.
- `server.url` needs `server.key_file`.
- `recall_nprobes` values must each be 1 to 512 (the Server's default `vector.max_nprobe`; a
  Server with a lower max refuses the search, and the run fails).

Gotchas:

- The open-loop ingest stops at `open.duration` whether or not every document was sent. The
  run does not fail then, but says so: a warning on stderr when the ingest ends, and a last
  summary line, `api: warning: stored N of M documents: the open loop's duration ended first;
  recall is judged on the stored documents, or not measured`. The report's `docs` is what was
  stored and `docs_requested` the workload's `docs`. Give it at least
  `(docs - closed.docs) / (rate × batch_docs)` seconds, and a `rate` under the closed loop's
  throughput.
- A search phase with `duration: 0s` sends nothing. With both at `0s` the run only ingests;
  the wait until searchable and the recall still run.
- The recall is measured when at most 100,000 documents were stored (exact neighbours of the
  first 100 queries), or when `dataset_dir` holds the truth for exactly the documents stored
  (every query of it): `gt-ip-k10-<N>M.ibin` at a multiple of 1,000,000, else
  `gt-ip-k10-<count>.ibin`, e.g. `gt-ip-k10-9966682.ibin` for the full MS MARCO API set
  (thoth-ng-aywd.2). Otherwise it is not measured and not judged.
- `recall_at_10` is always the Server's default width. With `recall_nprobes`, the report adds
  `recall_at_10_by_nprobe` (`{"32": 0.91, ...}`, over the same queries and truth) and the
  summary one line per value. Only `recall_at_10` is judged against `min_recall_at_10`. Each
  value adds another pass of `recall_queries` searches in a row (3,903 on the MS MARCO set,
  about half a minute at the default width; more at a wider probe).
- The bench creates `bench` and needs the answer 201. If `bench` exists (or is still being
  dropped), the Server answers 409 and the run fails. Drop it between runs
  (`docs/performance/benchmark-msmarco-api.md`, section 8).
- With `server.url`, the remote Server's own config applies. Its `max_shards_per_collection`
  must be at least `shards`, and `batch_docs` documents must fit its `max_batch_documents` and
  `max_batch_bytes` (`docs/operations/configuration.md`). A 429 on ingest is retried with the same Op id
  after `Retry-After`; on search it is counted and not retried. Any other refusal fails the run.
- Without `server.url`, the in-process Server uses `--config` as its engine config, the Server
  defaults otherwise, loopback on free ports, `max_shards_per_collection` = `shards`, and key
  files it writes into `--data-dir`. Client and Server then share the machine: for smoke runs
  only.
- The HTTP client has no timeout of its own: the Server's `request_deadline` bounds a request.

## The engine config (`--config`)

`--config` is an `EngineConfig` YAML, the same format as the `engine:` section of a Server's
config. `thoth-bench/config/default.yaml` lists every field at its default with a comment.
Every field is optional and unknown fields are errors. The config is validated on load: an
invalid value exits 1 and names the field (e.g. `search.rrf_k`). Every engine option is
documented in `docs/operations/configuration.md`; this section only says which ones a benchmark depends on
most.

| Setting | Why it matters for a benchmark |
|---|---|
| `memory.engine_budget_bytes` and every pool under `memory` | `ingest-get` and `soak` fail if a pool ever exceeds its budget; `soak` also caps resident memory at the engine budget plus `criteria.rss_slack_bytes`. The pools must sum to at most the engine budget. The `gate-*` and `droplet-*` configs are sized budgets. |
| `memory.block_cache_bytes`, `lexicon_cache_bytes`, `query_bytes` | Search latency once the data outgrows them. |
| `memory.ann_resident_bytes`, `frame_table_cache_bytes`, `block_dir_cache_bytes` | Sized per Put count (comments in `gate-16g.yaml`): too small and vector searches and gets read from disk. |
| `cpu.cores`, `cpu.max_searching_cores`, `cpu.max_indexing_cores`, `cpu.rerank_readers` | How many searches run at once and how fast indexes build. A Server's search limit (`max_searches_in_flight`, 429 above it) defaults from `max_searching_cores`. |
| `vector.nprobe`, `vector.max_nprobe`, `vector.rerank_factor` | Recall@10 against latency: `soak` judges recall at 0.95 and `api` at 0.9 by default. |
| `vector.training_sample_vectors` | A Shard trains its Codebook once it holds this many vectors (or half its share, if fewer). Until then its ANN searches run exactly; `soak` fails if a Shard never trains. |
| `log.seal_age`, `search.freshness_target`, `search.freshness_resume` | The floor of the indexing lag, and the ingest throttle (ADR-0007) that caps ingest throughput when indexing falls behind. |
| `memory.index_build_workers`, `memory.index_build_worker_bytes` | How many index builds and merges run at once. |
| `pack.max_open_packs` | File descriptors held for point reads. |

- With `--workload api` and `server.url` set, `--config` is read and validated but unused: what
  counts is the remote Server's config.
- With no `--workload`, `thoth-bench --config <file>` prints the pools' budgets, a quick check
  of a config.

## Shipped configs

In `thoth-bench/config/`. Engine configs go to `--config`; workload configs to
`--workload-config`. An engine config that sets only `memory` takes `default.yaml`'s values for
the rest.

| File | Kind | What it is for |
|---|---|---|
| `default.yaml` | engine | Every `EngineConfig` field at its default (1.5 GiB engine budget), commented. The base for every run. |
| `gate-512m.yaml` | engine | 512 MiB budget. Informational: suits a few thousand documents. |
| `gate-4g.yaml` | engine | 4 GiB budget. |
| `gate-16g.yaml` | engine | 16 GiB budget, sized for 100M documents (the owner's RAM limit per 100M). |
| `droplet-32g-balanced.yaml` | engine | 32 GiB budget for the 128 GiB droplet, balanced profile (`baseline.sh` PROFILE balanced). |
| `droplet-32g-read.yaml` | engine | The same, read-heavy: twice the query and filter pools, `cpu.max_searching_cores: 8`. |
| `droplet-32g-write.yaml` | engine | The same, write-heavy: larger memtables, ingest and compaction pools, 6 index-build workers. |
| `soak-1m.yaml` | engine | Soaks at about 1M documents per Shard. Sets `vector.nprobe: 128`, now the default: overrides nothing. |
| `gate-soak.yaml` | soak workload | The full gate: 100M documents, `settle_timeout: 1h`. |
| `soak-balanced.yaml` | soak workload | The default mix (8 writers, 4 readers, 2 searchers), for `droplet-32g-balanced.yaml`. |
| `soak-read-heavy.yaml` | soak workload | 12 readers and 6 searchers, for `droplet-32g-read.yaml`. |
| `soak-write-heavy.yaml` | soak workload | 12 writers, twice the rewrites and Delete jobs, light reads, for `droplet-32g-write.yaml`. |
| `soak-cohere.yaml` | soak workload | 10M documents on Cohere's Wikipedia embeddings and text (`real`). Edit `real.dir`. |
| `soak-large-searches.yaml` | soak workload | Extra settings for `soak-profile.sh`: one thread of top_k-1000 vector searches. |
| `soak-no-reads.yaml` | soak workload | Extra settings for `soak-profile.sh`: no gets or searches during ingest. Not a gate run. |
| `api-cohere.yaml` | api workload | 1M documents on Cohere's Wikipedia set, in-process Server (no `server`). Edit `dataset_dir`. |
| `api-msmarco.yaml` | api workload | 1M documents on MS MARCO v2 with mxbai embeddings, against a remote Server. Edit `dataset_dir`, `server.url` and `server.key_file`. |

## The search-load binary

`thoth-bench/src/bin/search-load.rs` and `thoth-bench/src/search_load.rs`. It only searches:
`--users` users search a running Server's Collection for `--duration`, and it prints a summary
of the latency they saw. It reads no engine config. One concurrency level per run; a sweep is a
shell loop (`docs/performance/benchmark-msmarco-api.md`, section 11).

```text
search-load --url <http://host:port> --key-file <file> --set <dir> --mode bm25|vector|hybrid
  --users <N> --duration <e.g. 60s> [--cycle 1s] [--warmup 0s] [--tenant default]
  [--collection bench] [--top-k 10] [--nprobe <N>] [--seed 42] [--json <out.json>]
search-load --help
```

| Flag | Default | Meaning |
|---|---|---|
| `--url` | required | The Server's API listener. Must start with `http://`. |
| `--key-file` | required | A management key on its first line. |
| `--set` | required | The set the Collection was filled from: `queries.fbin` and `base.fbin`, and for `bm25` and `hybrid` also `queries.jsonl` and `corpus.jsonl`. |
| `--mode` | required | `bm25`: the text clause only (`queries.jsonl` titles). `vector`: the vector clause only, field `embedding` (`queries.fbin` rows, sent as base64 f16). `hybrid`: both in one request, fused by the Server. |
| `--users` | required | Concurrent users. Above 0. |
| `--duration` | required | The timed period, humantime (`60s`, `2m`). Above 0. |
| `--cycle` | `1s` | A user sends at most one search per cycle, timed from each search's first send. `0s`: no pause, the next search as soon as the last is answered. |
| `--warmup` | `0s` | The same load before the timed period, not counted. |
| `--tenant` | `default` | The Collection's tenant. |
| `--collection` | `bench` | The Collection to search. |
| `--top-k` | `10` | `top_k` of every search. Above 0. |
| `--nprobe` | none | `vector.nprobe` of every search with a vector clause (`vector`, `hybrid`): the IVF lists each Shard probes, 1 to the Server's `vector.max_nprobe` (512 by default; above it the first search is refused, exit 1). Absent: the Server's default width. Ignored by `bm25`. Recorded in the summary and the JSON (`nprobe`, `null` when absent or `bm25`). |
| `--seed` | `42` | Seed of the query picks. |
| `--json` | none | Also write the summary as JSON to this file. |

How it paces and counts:

- Each user picks a query uniformly at random (seeded) from `queries.fbin`'s rows, sends it,
  waits for the answer, then waits for the rest of the cycle from the send. At `--cycle 1s`, a
  search answered in 200 ms is followed 800 ms later; one answered in over 1 s is followed at
  once.
- Users are staggered over the first cycle: user `i` starts `i / users` of a cycle after the
  start (the start of the warmup, if any). The searches then arrive at a steady `users` per
  cycle. With `--cycle 0s` every user starts at once.
- Warmup searches are not counted. A search first sent during the warmup counts nowhere, even
  if answered after it.
- A 429 is waited out (its `Retry-After`, 1 s if absent) and the same search resent until it is
  answered otherwise. It counts as one request, timed from its first send, waits included.
- Any other status, a transport error, an unreadable 200, or a send unanswered within 60 s
  (fixed) is an unsuccessful request, counted by why and not resent. The run goes on.
- At the deadline no search starts. Those in flight finish and count. One whose `Retry-After`
  wait would end past the deadline stops there, unsuccessful (`deadline`).
- Hits carry their fields (the API's default), as a client's do.

Before the timed period, one search (query 0) must be answered 200. A wrong key, Collection or
dimension count fails there with the Server's message.

The summary goes to stdout; `--json` writes the same fields as numbers. Its fields are in
`docs/performance/benchmark-msmarco-api.md`, section 11.

Exit codes:

| Code | When |
|---|---|
| `0` | The run finished, whatever share of its requests succeeded; or `--help`. |
| `1` | The run failed: the set or key file unreadable, the first search not answered 200, or the `--json` file not written. |
| `2` | A bad command line: unknown flag, missing value, missing required flag, bad number or duration, unknown `--mode`, `--url` not `http://`, or `--users`, `--top-k`, `--nprobe` or `--duration` at 0. |

- Every flag takes a value, except `--help` (or `-h`), which prints the usage to stdout and
  exits 0.
- `queries.fbin` needs at least 100 rows, and `base.fbin` must have the same dims (the set is
  opened as the `api` workload opens it).
- At hundreds of users, raise `ulimit -n` above the user count on both hosts: the client holds
  one connection per search in flight.
- The number of searches the Server holds at once is its `server.max_searches_in_flight`
  (`docs/operations/configuration.md`): past it, the 429 waits dominate p90 and p99. Read `answers_429`
  before reading p99 as search time.

## The op-load binary

`thoth-bench/src/bin/op-load.rs` and `thoth-bench/src/op_load.rs` (thoth-ng-5eyq.15). One kind
of request against a running Server's Collection: `write` (new documents, `--batch-docs` each,
Primary keys `w<run>-<n>`, or `<--pk-prefix><row>` to write the documents gets will ask for, the
set's rows from `--first-row`), `get` (`doc-<x>`, `x` drawn below `--docs`: the documents the
`api` workload stored) or `search` (a `--mode` query of the set, with `allow_stale` if
`--allow-stale`). `--users` closed-loop clients, or `--rate` requests a second
open loop (at most `--max-in-flight`, the rest dropped and counted). It runs for `--duration`,
until `--requests` were sent, or until `--stop-file` exists. Several `--url`s, comma-separated,
are sent to in turn. Nothing is resent: every answer is counted by its status, so a run across a
failure shows when each kind stopped and came back.

```text
op-load --url <http://host:port[,...]> --key-file <file> --set <dir> --kind write|get|search
  --duration <e.g. 60s> (--users <N> [--cycle 0s] | --rate <per second> [--max-in-flight 1024])
  [--requests <N>] [--batch-docs 1] [--first-row 0] [--pk-prefix <e.g. doc->]
  [--docs <N>, required by get]
  [--mode vector|bm25|hybrid] [--allow-stale] [--top-k 10] [--tenant default]
  [--collection bench] [--seed 42] [--timeline <out.jsonl>] [--json <out.json>]
  [--stop-file <file>]
```

The summary (stdout, and `--json`) gives the successful requests a second, their latency (p50,
p90, p99, p99.9, max, from the send), the answers by status, the documents and request bytes a
write stored (`body_bytes`, for bytes written per ingested byte), and for searches the Shard
parts answered fresh and stale and the Confirmation age at view selection. With `--timeline`,
each request appends one JSON line once answered: `k` (kind), `t0` and `t1` (sent and answered,
Unix seconds), `st` (status, `transport error` or `timeout`), `u` (the URL's index), for a write
`seq` (`[shard, first_seq, last_seq]` each), for a search `f` (`[shard, replica, committed_seq,
indexed_seq, visibility_seq, confirmation_age_ms]` each) and `fo` (the stale ones: `[shard,
replica, confirmation_age_ms, applied_seq, indexed_seq, visibility_seq]`), and `as` for a search
sent with `allow_stale`. A replica is named by the last 8 hex digits of its Node's id.
`scripts/repl-measures/analyze.py` reads them. Exit 1 when no request was answered 200.

## Examples

The examples are measurement harnesses kept beside the bench. Run them with
`cargo run --release -p thoth-bench --example <name> -- <args>`. None of them has a `--help`,
and arguments are positional. A missing or malformed argument panics. An environment variable
that does not parse panics, with the variable's name (`ann`, `ann_sweep`) or with `unwrap`.

An on/off environment switch is on only when its value is `1`; unset, empty, `0` or any other
value is off (see [Environment variables](#environment-variables)).

Where an example reads a real vector set, the set's directory holds the layout that
`scripts/fetch-cohere-wiki.py` or `scripts/msmarco-api-set.py` writes:

- `base.fbin` and `queries.fbin`: `u32 rows`, `u32 dims`, then f32 rows, all little-endian.
- `gt-ip-k10-<N>M.ibin` or `gt-ip-k10-<count>.ibin`, optionally: the exact top 10 of each
  query over the first N rows, written by `vector_truth`.

### ann

The ADR-0011 comparison harness. It runs an IVF index through the `AnnIndex` seam at each size
and prints one CSV row per size and filter. It then prints the decision rule's table projected
to 100M, judging each size at the narrowest breadth that reaches recall 0.97.

`cargo run --release -p thoth-bench --example ann -- <sizes,..> [queries]`

| Argument | Default | Meaning |
|---|---|---|
| `sizes` | required | Comma-separated document counts, one build each. |
| `queries` | `1000` | Queries per size. |

| Variable | Default | Meaning |
|---|---|---|
| `FBIN` | unset (the soak's generated vectors) | Directory of a real set (`base.fbin`, `queries.fbin`). |
| `LATENT` | `16` | Latent dimensions of the generated vectors (1024 dims). Ignored with `FBIN`. |
| `INDEX` | `ivf` | `ivf`: a flat IVF (256 lists, nprobe 24, rerank 12, 1 searcher, the engine's PQ). `c`: ADR-0011's C (lists by schedule, nprobe 64, 6 searchers). |
| `MAX_LISTS` | `2048` | List cap of `INDEX=c`. |
| `NPROBE` | the index's (24 or 64) | Breadth, or a comma-separated sweep, e.g. `32,64`. |
| `RERANK` | the index's (`12`) | Rerank factor. |
| `SEARCHERS` | the index's (`1` for `ivf`, `6` for `c`) | Threads that score one query's lists. |
| `ORDER` | `random` | Insert order: `random` or `drift`. |
| `CHURN` | `0` | `1`: the soak's churn (about 27 %). |
| `FILTERS` | `0` | Comma-separated filter selectivities in percent of documents. `0` is unfiltered. |
| `BUILD_FRACTION` | `1.0` | Share of the op log built at once. The rest is inserted one by one. |
| `SERIAL` | `0` | `1`: queries run one at a time. |
| `RELIST` | `0` | `1`: C's retrains assign decoded codes. |
| `BUDGET_MB` | unset (all lists resident) | Resident list budget in MiB. The rest is read from a file. |
| `LOAD` | `0` | `1`: replays the v9h background load during the unit-cost measurements and the queries. |
| `LOAD_READS` | `11369` | Device reads per second of the load. |
| `LOAD_GETS` | `34000` | Engine gets per second of the load. |
| `LOAD_WRITE_MBS` | `122` | fsync'd MB/s of the load. |
| `LOAD_CORES` | `1.75` | Indexing CPU cores of the load. |
| `LOAD_DOCS` | `100000` | Documents in the gets' Shard. |
| `LOAD_DIR` | the system temp dir | Where the load's files go (`ann-load-<pid>`). |
| `READ_WIDTH` | `16` | 4 KiB reads issued together per measured round trip (p99 of 5,000 rounds). |
| `READ_MS` | the measured p99 | Fixes the cost of one round trip, in ms. |
| `PACKS` | unset | A directory. When set, rerank reads raw vectors cold from real Packs written under `<PACKS>/ann-<docs>-<pid>`, and the round-trip unit becomes the Pack read p99. Enables `FRAME_TABLES_MB`, `FRAME_TABLES_WARM`, `MAX_OPEN_PACKS` and `BLOCK_DIR_MB` (see [Environment variables](#environment-variables)). |

### ann_sweep

The engine's ANN recall@10 and latency against nprobe and rerank factor, on a data dir that a
soak on real vectors left behind (`real:`, one Shard). It also shows where recall is lost: list
balance, the probe's recall ceiling per nprobe, and filtered rows (thoth-ng-1yy, t06, 1nh).
Compaction is off for the timings.

`cargo run --release -p thoth-bench --example ann_sweep -- <data dir> <engine.yaml> <fbin dir>`

| Argument | Default | Meaning |
|---|---|---|
| `data dir` | required | The soak's data dir (`directories/`, `shard-1/`). |
| `engine.yaml` | required | Engine config. Each sweep setting overrides its `vector.nprobe` and `vector.rerank_factor`, with `max_nprobe` lifted. |
| `fbin dir` | required | The real set: `base.fbin`, `queries.fbin`, and `gt-ip-k10-<DOCS/1M>M.ibin` if present, as a cross-check. |

| Variable | Default | Meaning |
|---|---|---|
| `DOCS` | `10000000` | Documents `0..DOCS` the soak ingested (Primary key `doc-%010d`). Must match the soak. |
| `QUERIES` | `1000` | First rows of `queries.fbin` used. |
| `TIE` | `0.001` | Relative tolerance on the 10th true distance, for the near-tie recall column. |
| `FILTERS` | `0` | Comma-separated filter percentages on the soak's `cohort` (`doc / 100`). `0` is the plain search. |
| `FILTER_KIND` | `ranges` | `one`: one contiguous Range per filter instead of 100 spread ranges. |
| `FILTER_ONLY` | `0` | `1`: filtered rows run without a vector clause. The truth is skipped, so recall is meaningless. |
| `WARM` | `256:64` | `nprobe:rerank,..` warm-up passes before the sweep. Empty: none. |
| `SETTINGS` | `32:16,64:16,96:16,128:16,192:16,256:16,64:32,96:32,128:32,192:32,256:32,64:64,128:64,256:64` | `nprobe:rerank_factor` settings swept. |

### ivf_place

What placing a vector costs in a Segment build, split into its list (`Codebook::assign`) and its
PQ code (`quantize`), per nlist, on the soak's vectors (1024 dims from 16 latent), with
the engine's PQ (`PQ_SUBQUANTIZERS`, 160 subspaces) trained on `16 × nlist` rows. It also times `assign_batch` and checks that it
gives the same lists.

`cargo run --release -p thoth-bench --example ivf_place -- <N> <nlist,..> [threads,..]`

| Argument | Default | Meaning |
|---|---|---|
| `N` | required | Vectors placed. |
| `nlist,..` | required | List counts. |
| `threads,..` | `1` and every core | Thread counts to time. |

No environment variables.

### ivf_recall

IVF/SQ8 recall@10 and codes scanned per query, by N, nlist and nprobe, in memory, on the soak's
vectors or a real set (thoth-ng-0n2). The ground truth is the exact top 10, and is timed.
Without `nlist,..`, only the truth runs. Rerank takes `k × 4` candidates. The nprobe sweep is
the powers of two and the halfway steps between them, up to `min(nlist, 1024)`.

`cargo run --release -p thoth-bench --example ivf_recall -- <latent_dims> <N> [nlist,..] [rows_per_list] [train_threads]`

| Argument | Default | Meaning |
|---|---|---|
| `latent_dims` | required | Latent dimensions of the generated vectors. Ignored with `FBIN`. |
| `N` | required | Vectors. |
| `nlist,..` | none (truth only) | List counts. |
| `rows_per_list` | `32` | Training rows per list (`training_sample_vectors / nlist`). |
| `train_threads` | every core | k-means threads. |

| Variable | Default | Meaning |
|---|---|---|
| `FBIN` | unset | Real set directory: the first N rows of `base.fbin`, every row of `queries.fbin`, and `gt-ip-k10-<N/1M>M.ibin` as the truth when it exists. |
| `F16` | unset | `1`: vectors are rounded to f16 as a Put stores them. The truth stays f32. |
| `NO_RECALL` | unset | `1`: skips the recall rows, leaving the training and assignment costs. |
| `PQ` | unset | `m,..`: compares SQ8 with PQ of each `m` (`pq,` rows, rerank factors 4, 8, 12, 16, 32). |
| `NPROBE` | `16,24,32` | nprobe values of the `PQ` rows. |
| `SERIAL` | unset | `1`: `PQ` searches time one query at a time and skip the SQ8 rows. |

### kmeans_phases

Where Codebook training time goes, per nlist, on the soak's vectors: the coarse k-means, then
one round split into grouping, assigning and updating, then `assign_batch`, then PQ training
(the engine's `PQ_SUBQUANTIZERS`, 160 subspaces, 10 iterations).

`cargo run --release -p thoth-bench --example kmeans_phases -- <nlist,..> [threads] [rows]`

| Argument | Default | Meaning |
|---|---|---|
| `nlist,..` | required | List counts. |
| `threads` | `7` | Training threads: the trainer's count on 12 cores. |
| `rows` | `32768` | Sample rows. |

No environment variables.

### lexicon_page

What a lexicon cache miss costs past its read: decoding one 16 KiB lexicon page, and a lookup in
a decoded page, over the soak's vocabulary and over random words. One `RESULT` line per
vocabulary.

`cargo run --release -p thoth-bench --example lexicon_page`

No arguments and no environment variables.

### pack_ratio

What lz4 and zstd level 3 save on Pack blocks. Put frames are cut as `PackBuilder` cuts them
(64 KiB min, 256 KiB max). It also compresses each frame alone, and the payloads and the rest of
the frame apart.

```text
cargo run --release -p thoth-bench --example pack_ratio -- soak <N>
cargo run --release -p thoth-bench --example pack_ratio -- cohere <base.fbin> <TEXTS> <N>
```

| Argument | Default | Meaning |
|---|---|---|
| mode | required | `soak`: the soak's documents. Any other word (`cohere`): a real set. |
| `N` | required | Documents. |
| `base.fbin` | required (`cohere`) | The path of the `base.fbin` file itself, not its directory. |
| `TEXTS` | required (`cohere`) | One `u32 len` (little-endian) plus UTF-8 text per document, prepared from `corpus.jsonl` beforehand. |

No environment variables.

### payload_zstd

What a zstd `payload_encoding` would cost and save. Each Put's CBOR payload is compressed alone,
then 64 KiB blocks for comparison, at levels 1 and 3. Prints ratio, MB/s and µs per unit.

```text
cargo run --release -p thoth-bench --example payload_zstd -- soak <N>
cargo run --release -p thoth-bench --example payload_zstd -- lines <N> < texts.txt
```

| Argument | Default | Meaning |
|---|---|---|
| mode | required | `soak`: the soak's payloads (1000 B of Zipfian text). Any other word (`lines`): one text per stdin line. |
| `N` | required | Payloads. |

No environment variables.

### relevance

The first stages of nre.10's relevance-against-corpus-size measurement: BM25, single-vector mxbai
(IVF) and their hybrid (RRF) over nested MS MARCO v2 corpora. One Shard ingests size by size. At
each size it waits until builds publish and the Codebook is installed, then runs every judged
query of dev, DL21 and DL22. It writes TREC runs
`<out-dir>/runs/{bm25,vector,hybrid}.<N>.<set>.trec` and prints `PARAMS` and `QUALITY` lines.

`cargo run --release -p thoth-bench --example relevance -- <engine.yaml> <corpus-dir> <msmarco-v2-dir> <mxbai-dir> <data-dir> <out-dir> <sizes>`

| Argument | Default | Meaning |
|---|---|---|
| `engine.yaml` | required | Engine config. Its vector parameters are the ones measured. |
| `corpus-dir` | required | `scripts/nre10-corpus.py` output: `corpus.tsv`, `corpus.f16`, `corpus.json`. |
| `msmarco-v2-dir` | required | Qrels: `passv2_dev_qrels.tsv`, `2021.qrels.pass.final.txt`, `2022.qrels.pass.withDupes.txt`. |
| `mxbai-dir` | required | `scripts/msmarco-v2-mxbai.py` output: `queries_{dev,2021,2022}.{tsv,f16}`. |
| `data-dir` | required | Must not hold `shard-1/` for a full run; must hold the Shard a full run left, for `SWEEP`. |
| `out-dir` | required | Where `runs/` is written. |
| `sizes` | required | Ascending, e.g. `250000,1000000,4000000,max`. `max` is `corpus.json`'s. |

| Variable | Default | Meaning |
|---|---|---|
| `SWEEP` | unset | `nprobe:rerank_factor,..`: reopens the Shard in `data-dir` (`sizes` names its one size) and runs only the vector arm per setting, into `vector-np<nprobe>-rf<rerank>.<N>.<set>.trec`. |
| `TOP_K` | `1000` | Hits per query. |
| `THREADS` | every core | Searching threads. `1` times one query at a time. |

### rerank_io

Pack bytes and reads per ANN search, and their latency, on a Shard of the soak's documents
(thoth-ng-es5). `build` ingests and indexes once. `search` reopens the Shard with a cold block
cache and runs fresh queries twice, cold then warm. Each pass prints resident memory and heap,
and on Linux glibc the free bytes and arenas.

```text
cargo run --release -p thoth-bench --example rerank_io -- build <DIR> <DOCS>
cargo run --release -p thoth-bench --example rerank_io -- search <DIR> <QUERIES> [DELAY_US]
```

| Argument | Default | Meaning |
|---|---|---|
| mode | required | `build`. Any other word is `search`. |
| `DIR` | required | The Shard's directory (`db/`, `shard/`). |
| `DOCS` / `QUERIES` | required | Documents to build, or queries per searcher. |
| `DELAY_US` | `0` | Sleep added to every Pack read of a searching thread, standing in for a device miss. |

| Variable | Default | Meaning |
|---|---|---|
| `READERS` | engine default | Overrides `cpu.rerank_readers`. |
| `CORES` | engine default | Overrides `cpu.cores`. |
| `K` | `10` | `top_k` (`search`). |
| `SEARCHERS` | `1` | Searching threads, each over its own queries (`search`). |
| `DOCS` | unset | Documents built. When set, `search` also measures `GETS` random gets. |
| `GETS` | `1000` | Gets measured with `DOCS`. |
| `COMPACT` | `0` | `1` on `build`: compacts every Pack once indexed. |

### segment_build

One Segment build's docs/s with the soak's definitions (text, filter, IVF over 1024 dims) at each
`cpu.max_indexing_cores`. A first 4,096 documents train the Codebook. Each run uses a fresh
temp dir.

`cargo run --release -p thoth-bench --example segment_build -- <docs> <cores>...`

| Argument | Default | Meaning |
|---|---|---|
| `docs` | required | Documents in the timed build. |
| `cores...` | none (nothing runs) | `cpu.max_indexing_cores` values, e.g. `1 2 4 6`. |

| Variable | Default | Meaning |
|---|---|---|
| `NLIST` | unset (256 lists) | Trains that many lists (sets `ivf_list_count`, `max_ivf_lists`, and `training_sample_vectors = max(n, 2048)`). |

### soak_text

The soak's text queries (1 to 3 Zipfian words) over a soak's own data dir, with nothing else
running: once at concurrency 2 to warm up, then serially, then at concurrency 2. Prints `RESULT`
lines with lexicon cache hits and misses per query.

`cargo run --release -p thoth-bench --example soak_text -- <engine.yaml> <soak-data-dir> frozen|merged [queries]`

| Argument | Default | Meaning |
|---|---|---|
| `engine.yaml` | required | Engine config. |
| `soak-data-dir` | required | A soak's data dir (`directories/`, `shard-1/`). |
| `frozen` / `merged` | required | `frozen`: no derived worker, so Segments stay as the soak left them. `merged`: runs the worker until the indexes cover every Seq and no Segment changed for 30 s. |
| `queries` | `2000` | Queries per run. |

| Variable | Default | Meaning |
|---|---|---|
| `FILTER` | unset | `1`: adds a dense `Not(cohort < x)` filter to each query. |

### text_queries

BM25 over MS MARCO v2 passages: per-query latency serially and at concurrency 8, WAND block
counters, and quality where qrels exist (dev, DL21, DL22, and 2,000 synthetic soak-style
queries). The corpus is every judged passage plus prefix passages up to `docs`. A data dir an
earlier run filled with the same corpus (`batches.txt`) is reopened. Prints `RESULT` lines and
`DONE`, and writes `<data-dir>/queries-<set>-<run>.tsv`. Its unit tests run with the crate's
(`test = true`).

`cargo run --release -p thoth-bench --example text_queries -- <engine.yaml> <prep-dir> <msmarco-v2-dir> <data-dir> <docs>`

| Argument | Default | Meaning |
|---|---|---|
| `engine.yaml` | required | Engine config. |
| `prep-dir` | required | `scripts/msmarco-v2-prep.py` output: `judged.tsv`, `prefix.tsv`. |
| `msmarco-v2-dir` | required | `passv2_dev_queries.tsv`, `2021_queries.tsv`, `2022_queries.tsv` and the three qrels files. |
| `data-dir` | required | New, or the dir of an earlier run with the same `docs`. |
| `docs` | required | Corpus size, at least the judged passages. |

No environment variables.

### vamana

The thoth-ng-25y spike: what one Vamana (FreshDiskANN) insert costs at 1024 dims, in memory, on
the soak's vectors, R 64, α 1.2. Prints one build row (thread CPU and distances per insert),
then recall@10 of 100 fresh queries at search beams 10, 20, 40, 75, 100, 150 and 200.

`RUSTFLAGS="-C target-cpu=native" cargo run --release -p thoth-bench --example vamana -- <N> <L> <f32|sq8> [threads]`

| Argument | Default | Meaning |
|---|---|---|
| `N` | required | Points inserted. |
| `L` | required | Build beam. |
| `f32` / `sq8` | required | Distances on f32 or on 8-bit codes. |
| `threads` | `12` | Insert threads. |

| Variable | Default | Meaning |
|---|---|---|
| `SLACK` | `1.0` | A neighbour list is pruned back to R once a reverse edge takes it past `SLACK × R`. |

### vector_truth

Exact ground truth for a real set: for each size up to `base.fbin`'s rows, the 10 nearest of its
first `size` rows to each query by inner product, as `<dir>/gt-ip-k10-<label>.ibin`. The label is
`<n>M` for whole millions, else the plain count (`vectors::truth_file`). The `api` workload reads
the file for exactly the documents it stored, so `9966682` judges a full MS MARCO API ingest
(thoth-ng-aywd.2). `ann_sweep` and `ivf_recall` read only the `<n>M` names
(`docs/performance/benchmark-msmarco-api.md`, section 2).

`cargo run --release -p thoth-bench --example vector_truth -- <dir> [size,..]`

| Argument | Default | Meaning |
|---|---|---|
| `dir` | required | Holds `base.fbin` and `queries.fbin`. The truth files are written here. |
| `size,..` | `1000000,2000000,4000000,10000000` | Sizes. Those above `base.fbin`'s rows are skipped. |

| Variable | Default | Meaning |
|---|---|---|
| `DRIFT` | unset | `k`: instead times `cluster_order` of the first `sizes[0]` rows into `k` clusters, prints the cluster sizes and writes nothing. |

## Environment variables

Every variable read anywhere in thoth-bench. The `thoth-bench` binary reads only `THOTH_LOG`;
`search-load` reads none.

One rule for every on/off switch (`CHURN`, `SERIAL`, `RELIST`, `LOAD`, `FILTER_ONLY`, `F16`,
`NO_RECALL`, `FILTER`, `COMPACT`, `FRAME_TABLES_WARM`, `KEEP_DATA`): on only when its value is
`1`. Unset, empty, `0` or any other value is off. (In `ann` and `ann_sweep` a switch is read as
a number, so a value that is not one panics with the variable's name.)

| Variable | Read by | Default | Meaning |
|---|---|---|---|
| `THOTH_LOG` | `thoth-bench` (`src/main.rs`) | `info`; `warn` for `--workload api` | Log filter, to stderr: `level` and `target=level` directives, e.g. `info,thoth::build_step=debug` for the per-Pack build-step lines `soak-tools/packs.py` reads. A value that does not parse is named in a one-line warning on stderr, and the default applies. |
| `FRAME_TABLES_MB` | `src/ann/packs.rs`: only the `ann` example with `PACKS` set | unset (the engine's `frame_table_cache_bytes`, 16 MiB) | Frame table pool in MiB, added to the engine budget. `0` caches none (stored as 1 byte). |
| `FRAME_TABLES_WARM` | same | unset | `1`: loads every Pack's tables that fit before the queries, and prints the pool's bytes per Put. |
| `MAX_OPEN_PACKS` | same | unset (the engine's `pack.max_open_packs`, 8192) | The Pack handle budget. |
| `BLOCK_DIR_MB` | same | unset (the engine's `block_dir_cache_bytes`, 80 MiB) | Block directory pool in MiB. The excess over the default is added to the engine budget. |
| `FBIN`, `LATENT`, `INDEX`, `MAX_LISTS`, `NPROBE`, `RERANK`, `SEARCHERS`, `ORDER`, `CHURN`, `FILTERS`, `BUILD_FRACTION`, `SERIAL`, `RELIST`, `BUDGET_MB`, `LOAD`, `LOAD_READS`, `LOAD_GETS`, `LOAD_WRITE_MBS`, `LOAD_CORES`, `LOAD_DOCS`, `LOAD_DIR`, `READ_WIDTH`, `READ_MS`, `PACKS` | example `ann` | see [ann](#ann) | |
| `DOCS`, `QUERIES`, `TIE`, `FILTERS`, `FILTER_KIND`, `FILTER_ONLY`, `WARM`, `SETTINGS` | example `ann_sweep` | see [ann_sweep](#ann_sweep) | |
| `FBIN`, `F16`, `NO_RECALL`, `PQ`, `NPROBE`, `SERIAL` | example `ivf_recall` | see [ivf_recall](#ivf_recall) | |
| `SWEEP`, `TOP_K`, `THREADS` | example `relevance` | see [relevance](#relevance) | |
| `READERS`, `CORES`, `K`, `SEARCHERS`, `DOCS`, `GETS`, `COMPACT` | example `rerank_io` | see [rerank_io](#rerank_io) | |
| `NLIST` | example `segment_build` | 256 lists | see [segment_build](#segment_build) |
| `FILTER` | example `soak_text` | unset | see [soak_text](#soak_text) |
| `SLACK` | example `vamana` | `1.0` | see [vamana](#vamana) |
| `DRIFT` | example `vector_truth` | unset | see [vector_truth](#vector_truth) |
| `TOKEN_BUDGET` | `scripts/msmarco-v2-mxbai.py` | `32768` | Most padded tokens per GPU batch. |
| `PYTORCH_CUDA_ALLOC_CONF` | `scripts/nre10-colbert.py` (sets it unless already set) | `expandable_segments:True` | PyTorch's CUDA allocator settings. |
| `CONFIG` | `scripts/soak-profile.sh`, `scripts/baseline.sh` | `thoth-bench/config/default.yaml` | Engine config. In `baseline.sh`, a `PROFILE` argument replaces it. |
| `WORKLOAD` | `scripts/baseline.sh` | unset | Workload YAML appended to the soak config when no `PROFILE` is given. |
| `DATA` | `scripts/soak-profile.sh` | `OUT/data` | Data dir. Emptied first and deleted at the end. |
| `KEEP_DATA` | `scripts/soak-profile.sh` | unset | `1`: keeps the data dir. |
| `THOTH_*` | `scripts/baseline.sh` | | Recorded to `RESULTS/env.txt`; they reach the bench through the environment. |

## Scripts

Everything is under `thoth-bench/scripts/`. The shell scripts that build or run the bench say
so in their usage line.

Run Python scripts that read a dataset, a run's results or any other input they do not own
with `python3 -I` (or `<venv>/bin/python -I`), from a directory outside those inputs. Isolated
mode keeps a planted module in the input or current directory from being imported. The
`soak-tools/` scripts that import `hm.py` add their own directory to `sys.path`, so they work
under `-I`.

### Soak runs (Linux hosts)

| Script | Usage | Purpose |
|---|---|---|
| `run-gate.sh` | `thoth-bench/scripts/run-gate.sh OUT [DOCS] [SWEEP_DOCS]`, from the repo root | The soak gate. Builds release, then runs each engine budget (`gate-512m`, `default`, `gate-4g`, `gate-16g`) at `DOCS` (default 20,000,000) on one Shard, then the Shard sweep (1, 2, 4, 8 Shards of one Engine, `default.yaml`) at `SWEEP_DOCS` (default 5,000,000), `settle_timeout: 1h`. Leaves `<name>.yaml`, `.csv`, `.svg`, `.log` and `.disk` per run in `OUT`. |
| `soak-profile.sh` | `thoth-bench/scripts/soak-profile.sh OUT [DOCS] [EXTRA.yaml]`, from the repo root | One soak (default 10,000,000 documents, `settle_timeout: 2h`, plus `EXTRA.yaml`'s lines) with what is needed to compare machines. Builds with frame pointers and line tables (and `x86-64-v3` on x86_64). Records `machine.txt`, iostat every 5 s, `footprint.csv` (bytes by file kind every 30 s), and two 30 s perf profiles with thread states (mid-ingest at DOCS/3, and settle). Leaves `OUT.tgz`. Env: `CONFIG`, `DATA`, `KEEP_DATA`. perf needs `kernel.perf_event_paranoid <= 1`. `OUT` must be on the disk under test, not tmpfs. |
| `baseline.sh` | `thoth-bench/scripts/baseline.sh DOCS RESULTS DATA [PROFILE]`, from anywhere in a clone | One baseline soak through `soak-profile.sh` with `linger: 15m`. Adds a perf of the gate window (30 s at 7/8 of the documents), fds and threads every 10 s, 1 s iostat and a `/proc` sampler. `DOCS`: a count or `NM`. `RESULTS`: must not exist. `DATA`: missing or empty, deleted at the end. `PROFILE`: `balanced`, `write` or `read`, which uses `config/droplet-32g-PROFILE.yaml` with `soak-balanced.yaml`, `soak-write-heavy.yaml` or `soak-read-heavy.yaml`. Refuses to run (exit 2) under 20,000 open files or with under 8 KB free per document. Ends by running `soak-tools/gw.py` and `post.py` with `python3 -I` from `/`. Env: `CONFIG`, `WORKLOAD`. Run one at a time under `flock -x /tmp/thoth-bench.lock`. See `docs/performance/droplet-baseline.md`. |
| `baseline-queue.sh` | `thoth-bench/scripts/baseline-queue.sh RESULTS DATA RUN...` | Runs `baseline.sh` once per `RUN` (`DOCS` or `DOCS:PROFILE`), in turn, each under the bench lock. A failed run does not stop the queue. Writes `RESULTS/queue.log` and `RESULTS/NAME{,.tgz,.log}`, where `NAME` is `PROFILE` or `default`, then `-docs-HOST-SHA`. |
| `baseline-setup.sh` | `thoth-bench/scripts/baseline-setup.sh`, as a user with sudo | Prepares a fresh Ubuntu host: build-essential, pkg-config, git, sysstat, python3, perf for the running kernel, Rust (rustup), and `kernel.perf_event_paranoid=1`. |

### Server monitoring

| Script | Usage | Purpose |
|---|---|---|
| `commas.jq` | `watch -n 2 "curl -s $ADMIN/stats \| jq -f thoth-bench/scripts/commas.jq"` | `/stats` for a person: every number rounded to an integer (half up) and written with thousands separators, as a string, its sign kept. Needs jq 1.6 or later. |

### Datasets

| Script | Usage | Purpose |
|---|---|---|
| `fetch-cohere-wiki.py` | `<venv>/bin/python -I fetch-cohere-wiki.py OUT [ROWS] [LANGS] [MAX_FILES]`, and `... OUT text [WORKERS]` | Downloads Cohere's Wikipedia 2023-11 embed-multilingual-v3 (1024 dims) into `OUT`: `base.fbin` (the first `ROWS`, default 10,000,000), `queries.fbin` (1,000 rows from held-out file 100), and `progress.txt`, so a rerun resumes. `LANGS` defaults to `en`, comma-separated. `MAX_FILES` bounds one run. `text` mode writes `corpus.jsonl` and `queries.jsonl` (`WORKERS` default 4). Needs `pyarrow` and `numpy`, and `huggingface_hub` for `text`. 10M rows take 41 GB. |
| `msmarco-api-set.py` | `python3 -I msmarco-api-set.py CORPUS_DIR MXBAI_DIR OUT_DIR --docs N [--queries dev\|2021\|2022]`, and `--self-check` | Turns an nre.10 corpus into a set for the `api` workload and `search-load`: `base.fbin` (the first N rows), `queries.fbin`, `corpus.jsonl`, `queries.jsonl`. `--docs` accepts `1e6`. `--queries` defaults to `dev`. `OUT_DIR` must be new or empty and outside both inputs. Needs `numpy`. See `docs/performance/benchmark-msmarco-api.md`, section 2. |
| `msmarco-v2-prep.py` | `python3 -I msmarco-v2-prep.py <msmarco-v2-dir> <out-dir> [prefix_docs]` | Inputs of the `text_queries` example: `judged.tsv` (every passage judged in dev, DL21, DL22) and `prefix.tsv` (the first `prefix_docs`, default 10,000,000, of the other passages). Needs the `pigz` binary; standard library otherwise. |
| `msmarco-v2-mxbai.py` | `python -I msmarco-v2-mxbai.py MSMARCO_DIR OUT_DIR [--docs N \| --all] [--shards A-B] [--queries-only]` | mxbai-embed-large-v1 embeddings of MS MARCO v2 passages and queries: per shard `emb_SS.f16`, `pids_SS.txt` and `shard_SS.json`, and `queries_{dev,2021,2022}.{f16,tsv}`. `--docs` defaults to the whole ColBERTv2 selection (e.g. `10e6`); `--all` takes every passage. `--shards` defaults to `0-69`. Needs a CUDA GPU, `torch`, `transformers`, `numpy` and `pigz`. Env: `TOKEN_BUDGET`. |

### nre.10 relevance harness

| Script | Usage | Purpose |
|---|---|---|
| `nre10-corpus.py` | `python -I nre10-corpus.py MSMARCO_DIR MXBAI_DIR OUT_DIR [--sizes 250000,1000000,4000000,max]` | Nested corpora (the first N passages are the corpus of size N): `corpus.tsv`, `corpus.f16`, and `corpus.json`, written last. `--collection` is for tests only. Needs `numpy`. Uses `pigz` if found, else `gzip`. |
| `nre10-colbert.py` | `python -I nre10-colbert.py MSMARCO_DIR CORPUS_DIR MXBAI_DIR OUT_DIR [--device cuda] [--sizes ...] [--tokens 8192]` | One GPU pass over the offline arms: ColBERT query rows, `runs/mxbai-exact.*`, `runs/colbert.*` (exhaustive MaxSim), and `<arm>+maxsim{100,1000}` rescores of `relevance`'s runs. `--sizes` defaults to `corpus.json`'s. `--device cpu` is for tests. Needs `numpy`, `torch`, `huggingface_hub`, `safetensors`, `tokenizers` and `transformers`. Env: `PYTORCH_CUDA_ALLOC_CONF`. |
| `nre10-eval.py` | `python3 -I nre10-eval.py RUNS_DIR MSMARCO_DIR [--csv PATH]`, and `--self-check` | MRR@10, nDCG@10, R@100 and R@1000 per arm, N and query set. Prints a Markdown table and writes the CSV (default `RUNS_DIR/eval.csv`). Standard library only. |
| `nre10-selftest.py` | `python3 -I nre10-selftest.py WORK_DIR [--relevance BIN --engine YAML] [--tokenizer tokenizer.json]` | Self-test of the `nre10-*` scripts on a tiny synthetic MS MARCO in `WORK_DIR`. With `--relevance`, it also runs the `relevance` example's binary. Needs `numpy` and `torch` (CPU), and `tokenizers` for `--tokenizer`. |
| `nre10-run.sh` | `thoth-bench/scripts/nre10-run.sh` | The nre.10 runbook as one script, with plexsrv's paths hard-coded: corpus, `relevance`, ColBERT, eval, each under the bench lock. It does not build: `target/release/examples/relevance` must exist. |

### shard-sweep/ (thoth-ng-mzk2.11: what a Shard costs)

| Script | Usage | Purpose |
|---|---|---|
| `sweep.sh` | `sweep.sh [shard counts...]` (default `1 2 4 8 16 32`) | Runs on the load host and drives `srv.sh` on the Server host over ssh. For each count: a fresh Server, then the phases baseline, idle-empty (a probe Collection of N Shards, 30 s), bench (the `api` workload with `config/api-cohere.yaml`, 1M documents, `shards: N`) and idle-data (60 s). Hosts, IPs and paths are hard-coded. |
| `srv.sh` | `srv.sh start N \| phase NAME \| threads LABEL \| stop N` | The Server side: starts `thoth-server` (`engine: {}`, API on `0.0.0.0:8080`), samples threads, RSS, fds and CPU once a second into `samples-N.tsv`, records thread names and data bytes, and stops the Server. |
| `summarize.py` | `python3 -I summarize.py RESULTS_DIR` | Per Shard count: threads, RSS, fds and CPU per phase, and the `api` report. Standard library only. |
| `results-2026-11-22/` | | Data of the 2026-11-22 sweep (1 to 32 Shards): `bench-N.log`, `report-N.json`, `samples-N.tsv`, `threads-{empty,data}-N.txt`, `data-bytes-N.txt`, `mzk2-11-sweep.log`. |

### spread-bar/ (thoth-ng-yyyx.25: one Node against N Nodes on one host)

| Script | Usage | Purpose |
|---|---|---|
| `run.sh` | `run.sh RELEASE_DIR SET_DIR RESULTS_DIR DOCS` (`RESULTS_DIR` new or empty) | Runs where the load generator runs. The same N-Shard Collection on one Node (`ONE_CORES`, default `0-11`), then on N Nodes (one per set of `SPREAD_CORES`, default `0-2 3-5 6-8 9-11`), one Shard each: ingest and recall@10 through Node 1 (the `api` workload, no search loops), CPU settled (`SETTLE_CORES`, `SETTLE_MAX`), then per kind (`MODES`, `bm25 vector hybrid`) a warmup and one `search-load` run per rate (`RATES`, `20 50 100` a second, `DURATION` each), the searches sent to every Node in turn, every Server's utime + stime read before and after. Then `summarize.py`. The bench and `search-load` are pinned to `LOAD_CORES` when set. With `SRV_SSH` (and `SRV_HOST`, `SRV_DIR`, `SRV_BIN`, `SRV_SCRIPT` as the Servers' host sees them) the Servers run on another host, driven over ssh. `IN_FLIGHT` (default 64) is every Node's `max_searches_in_flight`: the Server's default (4 on a 3-core Node) refuses with 429 at 100 searches a second spread, each round taking a place (thoth-ng-yyyx.53). With `PROFILE_S` (macOS, the Servers on this host), each kind is searched once more at the first rate, uncounted, under xctrace's Time Profiler for `PROFILE_S` seconds; only its samples table is kept, as `<kind>-profile.xml` beside the Servers' `pids.txt`, for `profile.py` (thoth-ng-yyyx.74). The header gives the laptop run. Other env: `WARMUP`, `PORT`, `MEM_SCALE`, `INGEST_CLIENTS`. |
| `srv.sh` | `srv.sh WORK start BIN API_HOST PORT MEM_X IN_FLIGHT CORES... \| cpu \| pids \| placement \| key \| stop` | The Servers' side: one Node per core set, pinned with `taskset` when present, sized to it (`cpu.cores`), with `MEM_X` times the engine's default read caches; Node 1 starts the cluster and the others join it. `cpu` prints each Node's CPU seconds, `pids` each Node's PID. `stop` sends SIGTERM to the Nodes it started (SIGKILL after 60 s) and removes their data. |
| `summarize.py` | `python3 -I summarize.py RESULTS_DIR`, and `--self-check` | Markdown summary on stdout, `summary.json` in `RESULTS_DIR`: recall one against spread, p50 and p99 per kind and rate, CPU per search summed over the Servers (idle subtracted), X, and the ceiling over N hosts projected as N / (1 + X) times one Node's CPU-bound ceiling. Standard library only. |
| `profile.py` | `python3 -I profile.py RESULTS_DIR`, and `--self-check` | From a `PROFILE_S` run: per kind, each category's CPU per search (the engine's text, vector and reads, CBOR, h2 between Nodes, the runtime's sockets and wake-ups, ...) on one Node, spread, and the extra, each sample in the category of its innermost frame that names one. Standard library only. |
| `local-set.py` | `python3 -I local-set.py VECTORS OUT DOCS` | A set for a laptop run: `VECTORS`' `.fbin` and `.ibin` files linked, and `corpus.jsonl` and `queries.jsonl` of made-up words (a Zipf law over 50,000), ~60 a document and 6 a query, which `search-load`'s text searches need. Standard library only. |

### repl-measures/ (thoth-ng-5eyq.15: the replication prototype against a Collection of one copy)

The runbook, and the report the figures go into, are `docs/performance/replication-measures.md`.
bash 3.2 and 5; the /proc parts are Linux-only and skip on macOS.

| Script | Usage | Purpose |
|---|---|---|
| `cluster.sh` | `cluster.sh W start N \| restart I \| kill I \| term I \| pause I \| resume I \| create NAME SHARDS DATA_REPLICAS [SEARCH_REPLICAS] \| drop NAME \| roles NAME \| primary NAME \| url I...\|all \| admin I \| id I \| pid I \| pids \| key \| stop \| clean` | Nodes on this host under work dir `W`, each with its own data dir and ports (API on loopback at `PORT` + 10(I-1), admin +1, cluster +2). One Node runs alone, with no cluster key (a Collection of one copy); with more, Node 1 starts the cluster and the others join it. `start` makes `W` afresh with a `.repl-measures` marker and refuses a port anything listens on; `clean` deletes `W` only if it holds the marker. `create` sends the create again while it answers 503. `kill`, `term`, `pause` and `resume` print the time just before the signal. `roles` names each Node's Replica of Shard 0 (`primary`, `data`, `search-only`), asking any Node that answers, and fails unless exactly one Node reports a Primary Replica within 60 s (a Collection of one Shard). Signals go only to the PIDs it started, checked to be a `thoth-server`. Every curl has a timeout. Env: `BIN`, `PORT`, `DIMS`, `SERVER_YAML` and `ENGINE_YAML` (lines added to every Node's config), `CORES` (pinning, Linux), `THOTH_LOG` (passed on). |
| `sampler.py` | `python3 -I sampler.py W OUT [--interval 1] [--duration S] [--metrics-every S] [--du]`, `sampler.py --staged DIR OUT [--interval 0.2]`, and `--self-check` | One JSON line a tick, stamped when /proc was read (every Node's before any scrape): per Node (its PID read again each tick, so a restart is followed) CPU seconds, RSS, RssAnon, threads, context switches over its threads, bytes read and dirtied for storage (`/proc/PID/io`), fds (from /proc; on macOS CPU and RSS only, from `ps`); every `--metrics-every` seconds its `/metrics`, with the time scraped, 0.5 s timeout (Replicas, Primary Replicas, summed terms, applied and purged entries, refused searches, Confirmation ages); with `--du` its directory's bytes on the first and last tick; and the host's loopback bytes and packets, its filesystem's used bytes and the bytes written to `W`'s block device. `--staged`: every 0.2 s the bytes of the Shard snapshots a Node imports and the filesystem's used bytes. Standard library only. |
| `analyze.py` | `python3 -I analyze.py resume\|freshness\|idle\|elections\|cpu\|amp\|rate\|latency\|peak\|staged\|catchup\|probe\|kills ...`, and `--self-check` | From `op-load` timelines, samples and an events file: time to resume each kind after each event (censored when the outage outlasts its window), refused and flagged searches, Confirmation age and Visibility lag, idle rates per Node, elections per Replication group, CPU and bytes written in a window (from the last sample at or before its start), bytes written per request body byte, whether writing settled, latency past a warm-up, peak disk occupancy, catch-up time, the probe gauges per event window, the hb step's failover times. Standard library only. |
| `run.sh` | `SET=<dir> run.sh meta \| fill one\|repl \| writes \| gets \| fresh \| f1..f5 \| f5i \| idle one\|repl N [HB] [PROBE] \| hb HB \| stop \| clean \| all-one \| all-repl \| all-idle \| all-hb` | The measurement steps, each writing `R/<step>/` with `cmd.txt`, `meta.txt` (commit, uname, parameters), raw outputs and analyses. Each step refuses to start unless its estimated disk need plus `MIN_FREE_GB` is free, and runs beside a watchdog that stops every Node (data kept) and fails the step under `MIN_FREE_GB` free. Env (defaults in its header): `R`, `W`, `DOCS`, `SHARDS`, `FILL_BATCH`, `SEARCH_REPLICAS`, `DUR`, `IDLE`, `SETTLE`, `OUTAGE`, `ENTRIES`, `SHARD_COUNTS`, `HB_COUNTS`, `MIN_FREE_GB`, `SETTLE_BPS`, `PORT`, `BIN`, `BENCH`. The sequence and its cost: `docs/performance/replication-measures.md`, section 2. |

### soak-tools/ (analysis of soak result dirs, read-only)

All are standard library only. Run each as `python3 -I <script> ...` from outside the run dirs.
`RUN_DIR` is a `soak-profile.sh` or `baseline.sh` results dir (`soak.csv`, `soak.log`, and where
noted `iostat*.log`, `sys1.csv`, `footprint.csv`, perf text). "Gate window" means the ticks with
`0.75 n <= docs <` the end of ingest, as the soak judges.

| Script | Arguments | Reports |
|---|---|---|
| `a20.py` | `BASE_DIRS(comma) RUN_DIR...` | 20M one-Shard report: docs/s, gate lines, per-tick medians, heap beyond pools, fds, big merges, and the pooled base against each run (Mann-Whitney z). |
| `cal.py` | `RUN_DIR [FROM_DOCS]` | Checks `post.py`'s pooled hybrid p99 lower bound against the soak's own gate p99. |
| `episodes.py` | `PERF_TXT_GZ...` | Per search thread: episodes inside `Shared::load_run`, with count and duration percentiles. |
| `extra.py` | `RUN_DIR...` | Share of gate-window ticks with p99 over 200 or 250 ms, by 1M-document band. |
| `fl.py` | `RUN_DIR...` | Gate-window ticks split by memtable-pool drops over 8 MB (flushes). |
| `flt.py` | `BASE_DIRS(comma) BASE2_DIRS(comma) RUN_DIR` | Filtered-search p99 of the run against two pooled bases. |
| `gw.py` | `RUN_DIR...` | The gate window split around the tier-3 merge and publish. Run by `baseline.sh`. |
| `hm.py` | `RUN_DIR...` | Write bursts (`w_await` over 10 ms on DATA's disk, from `disk.txt`) against search p99, PSI and vmstat, and merges by tier. Other scripts import it. |
| `loads.py` | `PERF_TXT_GZ...` | Search-thread samples in `Shared::load_run` by search kind, and concurrent redundant loads. |
| `mem.py` | `RUN_DIR...` | Memory: pool gate lines, op_cache and memtable peaks, heap beyond pools. |
| `mt.py` | `BASE_DIRS(comma) RUN_DIRS(comma)` | Memtable side, fjall tables, CPU and writes, pooled run against base. |
| `nmx5x.py` | `BASE_DIRS(comma) RUN_DIRS(comma) ALL_DIRS...` | Exclusion cache (`cache_query`) misses per second and hit ratio. |
| `packs.py` | `SOAK_LOG...` | Per-Pack build phases from `pack build` lines. Needs `THOTH_LOG=info,thoth::build_step=debug` during the run. |
| `post.py` | `RUN_DIR...` | Ticks around each tier-3 publish (gate, linger-pre, post60, linger-after). Run by `baseline.sh`. |
| `pubsec.py` | `RUN_DIR [FROM TO]` (default `-10 20`) | Per second around the last tier-3 publish: iostat, PSI, faults. |
| `rd.py` | `RUN_DIR...` | Per 5M-document band: get p99, hybrid p50 and p99, and disk await. |
| `t3docs.py` | `RUN_DIR...` | Tier-2-and-up merges (start and end s, documents) and the ingest rate over the last 400 s. |
| `tail.py` | `RUN_DIR...` | Gate-window hybrid p99 tails near memtable drops and inside the tier-3 merge. |
| `textcpu.py` | `RESULT_DIR...` | Text-clause CPU by component, from `perf-gate.txt.gz`. |

# thoth-bench

Gate harness for the thoth storage engine.

Every flag, workload field, example, environment variable and script, with its default:
`docs/performance/thoth-bench-options.md`.

## ingest-get (first gate: ingest + exact point reads)

Writers ingest `docs` documents, each a CBOR payload (`payload_bytes` of blob, its Primary key
and its version) and one f32 vector of `vector_dims`, in Batches of `batch_docs` from
`ingest_threads` threads. After every `rewrite_every` new Batches, a writer rewrites one of its
own earlier Batches in one Batch: each document gets a new version, is deleted, or, if deleted,
is revived. Meanwhile `get_threads` readers `get` random acknowledged Primary keys. Every read
is checked against the latest acknowledged version of its document, and a final pass reads
every document.

The run fails (exit 1) on any miss, stale version, resurrected delete or mismatch, if
`pk_directory_stall_seconds` is ever above 0, or if any pool is ever above its budget.

The CSV starts with tick 0, taken before the Shard opens: the RSS baseline. Then each
`tick_interval` appends one row: docs and rewrites acknowledged, gets, committed Seq,
`pk_directory_seq` and its lag, `pk_directory_stall_seconds`, `get` p50 and p99 (cumulative,
seconds), process RSS (`ps -o rss`), and for every pool its `thoth_pool_bytes` and budget.

Workload YAML (every field optional; unknown fields are errors):

```yaml
docs: 1000000
batch_docs: 100
payload_bytes: 1000
vector_dims: 1024
ingest_threads: 8
get_threads: 4
rewrite_every: 4
seed: 42
tick_interval: 1s
```

Run the gate manually, in release mode, on an empty data directory:

```bash
cargo build --release -p thoth-bench
./target/release/thoth-bench \
  --config thoth-bench/config/default.yaml \
  --workload ingest-get \
  --workload-config gate-ingest-get.yaml \
  --data-dir /path/to/empty/dir \
  --csv ingest-get.csv
```

The run checks the stall and the pool budgets itself. Check RSS on the CSV by hand: it must stay
within `memory.engine_budget_bytes` plus the tick-0 baseline.

On macOS, `ps` RSS overstates memory under random reads. The allocator keeps freed medium
allocations resident until the OS reclaims them, so RSS can exceed the live heap several-fold.
`vmmap -summary <pid>` reports the true "Physical footprint". On Linux, RSS is accurate.

A test runs the same workload at small N on every `cargo test` (`tests/ingest_get.rs`).

## soak (the full gate, ADR-0001)

`shards` Shards share one Engine (Batch `b` goes to Shard `b % shards`). Each Shard has a BM25
index on the text, a filter index on the cohort (the document's Batch number), an IVF/PQ
vector index (L2; 64-byte PQ codes, ADR-0012) and a derived worker; its Codebook is trained once the Shard holds
`vector.training_sample_vectors` documents (or half its share, if fewer).

Documents are generated deterministically from `seed`, the document and its version:
`payload_bytes` of text drawn from a vocabulary of `vocab_size` synthetic words with Zipf
exponent `zipf_s`, the cohort and the version in the CBOR payload, and one f32 vector of
`vector_dims`: a standard normal point of `vector_latent_dims` mapped into `vector_dims` by a
fixed random linear map from `seed` (unit variance per dimension), plus normal noise of 0.1 per
dimension. Real text embeddings have a low intrinsic dimension (published estimates are
typically 10 to 40), so ANN can be sublinear on them; on 1024-dim isotropic clusters it could
not (thoth-ng-88a). 16 is the low end of those estimates, and a Gaussian with no cluster
structure is the hard case for its dimension: at 1M, IVF with 1024 lists reaches recall@10 0.95
scanning about 4.4 % of the vectors (`examples/ivf_recall.rs`).

`ingest_threads` writers ingest `docs` documents in Batches of `batch_docs`. After every
`rewrite_every` new Batches a writer rewrites one of its earlier Batches (new version, delete
or revival per document), and after every `delete_every` it deletes one with a Delete job
(`cohort == b`), which it then never touches again. Meanwhile `get_threads` readers `get` random
documents and `search_threads` searchers cycle through BM25 (1 to 3 Zipfian words), ANN (a fresh
point of the same distribution), hybrid (both) and a filter check (`cohort == b`, every document
of the Batch), all at `search_top_k` except the filter check.

`large_search_threads` (default 0: none) more threads, `soak-large-N`, run only vector searches of
`large_search_top_k` (default 1000) on random Shards, to measure what large reranks cost the
rest under mixed traffic (thoth-ng-8x1c: a top_k-1000 search reranks 32,000 candidates, and
`vector.rerank_cache_fraction` decides whether their frames enter the block cache). Their hits
are not checked and no criterion judges them: their count and per-tick p99 are the CSV's last
columns, `large_searches` and `large_search_p99_s`, and `searches`, `search_p99_s` and
`search_<kind>_p99_s` stay the searchers' own. Everything the engine counts includes them: the
cache hit ratios, the clause columns, and the rerank readers' bytes in
`fs_read_bytes_per_search` (their own thread's CPU is in `cpu_other_cores`).

What is checked, against a model of each document's latest acknowledged mutation and its Seq:

- every `get` returns the latest version, or nothing if deleted (a Delete job's documents count
  as deleted once its completion is published, and are not judged before);
- a search hit on a document whose latest mutation the view has both indexed (`indexed_seq`)
  and consumed (`visibility_seq`) must be that mutation's Put: otherwise it is stale;
- a filter check returns every such document that is live;
- after ingest, every Delete job completes and the indexes and the visibility generation catch
  up with the log (within `settle_timeout`), every document is read once more, and
  `final_search_checks` searches run, where a hit no acknowledged Batch holds is a phantom;
- then the ANN recall@10 of 100 fresh queries, each searched on every trained Shard (merged by
  distance), against their exact 10 nearest live documents. It first waits (within
  `settle_timeout`) until no Segment is searched exactly, so it is the index's recall. The exact
  neighbours come from one pass over every live document, regenerating its latest version's
  vector from the model on every core, with nothing read from disk: 16 s at 10M on a 16-core
  M3 Max, so about 3 min at 100M (scaling with documents over cores). The run report prints it,
  and the CSV's last row has it in `recall_at_10`.

Pass criteria (`gate_failures`, exit 1 if any fails). Every run, pass or fail, prints one
`soak gate:` line per criterion to stderr before its summary, with the measured value, its limit
and `ok`, `FAIL` or `not judged` (e.g. `soak gate: engine resident peak 1,033,270,336 B (cap
1,073,741,824 B, margin 40,471,488 B): ok`), so a pass shows its margin (thoth-ng-byh):

- zero get misses, stale or resurrected gets, mismatches, search misses, stale search hits and
  phantom hits, and every Shard trained its Codebook (else ANN only ever searched exactly);
- `pk_directory_stall_seconds` always 0;
- every pool always within its budget;
- engine resident memory (resident bytes less the tick-0 baseline, which holds the harness's
  per-document model, less the harness's Batch maps) always within
  `memory.engine_budget_bytes + criteria.rss_slack_bytes`;
- over the second half of the run by documents and the settle after it, the growth of each
  reservation pool (ingest, memtable, index_build, delete_worker, compaction) stays within
  `criteria.max_slope_fraction` of its budget, and that of the memory no pool accounts for (engine
  resident beyond the pools, each reservation pool at its highest so far, since a share reserved
  and released untouched frees nothing resident) within that fraction of the engine budget. That
  growth counts only as far as the heap in use (`heap_in_use_bytes` less the harness's Batch
  maps) grew beyond the pools too, where the allocator reports it: memory freed but kept
  resident by the allocator, as when a cache drains at the end of settle or the threads of the
  final read-back and recall exit, is no leak, and the cap above bounds it (thoth-ng-2bb).
  Reservations count whole before they are written, so memory growing inside them is not judged: a
  leak shows once it outgrows the untouched reserve, and the cap above bounds it meanwhile. Growth
  is the least-squares slope, against ticks (settle ticks all share the final document count), of
  the upper envelope (the peak in each eighth of the ticks), so a sawtooth with level peaks
  passes. The memtable pool must also have grown at its lower envelope (the trough in each eighth),
  so a transient spike under its budget, a flush held behind a PK-directory compaction (1da), is
  not growth; a leak lifts the troughs too. The other reservation pools (ingest, index_build,
  delete_worker, compaction) are judged at their lower envelope only: their peaks are
  reservations in flight, bounded by the budget cap, and sitting near the budget more of the time
  (two index builds at once after one alone) is no leak; a reservation never released lifts the
  troughs (thoth-ng-7hk). The LRU caches fill to their budgets by design and are judged by their cap only;
- the median per-tick `get` p99 over the last quarter of the documents ingested (settle ticks
  included) is at most `criteria.max_get_p99_growth` times that over the second quarter, or
  `criteria.get_p99_floor_s` if that is higher, so growth within sub-millisecond latencies
  passes. Quarters of documents, not of ticks, so a throttled ingest is judged at the same N,
  counted from the documents at which the data dir first outgrew 1.5x physical RAM (the CSV's
  `data_bytes`; else from where it outgrew RAM, else from 0): gets moving from the page cache to
  the disk is a ramp that settles by then, not growth with N (thoth-ng-8dy: at 4 Shards on
  plexsrv get p99 is ~0.07 ms at 1x RAM, ~1 ms at 1.3x, ~2 ms at 1.75x);
- the p99 of every text, vector and hybrid search over the last quarter of the documents
  ingested (settle ticks included, not counted from the RAM crossing) at most
  `criteria.max_search_{text,vector,hybrid}_p99_s`, whatever the hardware (thoth-ng-xh0);
- the ANN recall@10 after the run at least `criteria.min_recall_at_10` (thoth-ng-88a).

The commit p99 (per tick, of each writer's appends) is reported, not judged: compare it, and the
stall, across `shards` (thoth-ng-ds2.16).

Workload YAML (every field optional; unknown fields are errors), with the defaults:

```yaml
docs: 1000000
batch_docs: 100
payload_bytes: 1000
vector_dims: 1024
vector_latent_dims: 16
vocab_size: 50000
zipf_s: 1.0
shards: 1
ingest_threads: 8
get_threads: 4
search_threads: 2
rewrite_every: 4
delete_every: 50
search_top_k: 10
large_search_threads: 0
large_search_top_k: 1000
slow_search_s: 0.2
final_search_checks: 1000
seed: 42
tick_interval: 1s
settle_timeout: 120s
linger: 0s
linger_quiet: 60s
# real:           absent by default: generated vectors and text ("Real data" below)
# multi_vector:   absent by default: no token vectors ("Token vectors" below)
criteria:
  rss_slack_bytes: 0
  max_slope_fraction: 0.05
  max_get_p99_growth: 2.0
  get_p99_floor_s: 0.001
  max_search_text_p99_s: 0.3
  max_search_vector_p99_s: 0.3
  max_search_hybrid_p99_s: 0.3
  min_recall_at_10: 0.95
```

Run the gate at each budget, in release mode, on an empty data directory:

```bash
cargo build --release -p thoth-bench
for budget in gate-512m default gate-4g gate-16g; do
  ./target/release/thoth-bench \
    --config thoth-bench/config/$budget.yaml \
    --workload soak \
    --workload-config thoth-bench/config/gate-soak.yaml \
    --data-dir /path/to/empty/dir-$budget \
    --csv soak-$budget.csv --plot soak-$budget.svg
done
```

At the default 1M documents per Shard, `--config thoth-bench/config/soak-1m.yaml` (`CONFIG=`
for `scripts/soak-profile.sh`) still works but overrides nothing any more: since ADR-0011's C
(thoth-ng-26c) the list count follows the Shard (256 lists below 256Ki entries, 1,024 from 1Mi,
2,048 from 4Mi; the soak's trainer retrains at each step) and `nprobe` 64 with
rerank 16 (the defaults then; 128 and 32 since thoth-ng-1yy) measured recall@10 0.968 to 0.982 on the soak's vectors at 1M (thoth-ng-4x8).

### Real data (thoth-ng-f93)

With `real`, the soak runs on real embeddings instead of its generated vectors, in the layout
`scripts/fetch-cohere-wiki.py` writes (Cohere's Wikipedia 2023-11 embed-multilingual-v3, 1024
dims, unit norm):

```yaml
real:
  dir: /path/to/cohere-wiki-v3   # base.fbin, queries.fbin; with text also corpus.jsonl, queries.jsonl
  text: false                    # the default
```

- Document `i`'s vector is `base.fbin` row `i`, stored as every Put's is (f16, ADR-0013), so a
  soak of `docs` documents needs only the file's first `docs` rows, in file order (an article's
  paragraphs are adjacent rows, so a Batch holds a few articles). `vector_dims` must equal the
  files' dims, else the run stops before it starts, as it does if `base.fbin` has fewer than
  `docs` rows, `queries.fbin` fewer than the 100 recall queries, or either is not a whole
  `rows × dims` f32 file. A non-finite row stops the writer that reads it.
- A rewrite keeps its document's row: the new version has the same vector and a new payload, as
  an edit mostly keeps a passage's meaning. The engine sees the same work as with a new vector (a
  new Put, the old one superseded in every index, its list entries dead), the truth and the
  checks stay a function of the document alone, and no rows beyond `docs` are needed. So the
  live corpus does not drift with the churn as it does in the ANN comparison's churn
  (`ann::workload::churn`, rewrites take rows from `docs` on).
- Vector searches, hybrid ones and the recall after the run take their vectors from
  `queries.fbin` (held-out rows, none in `base.fbin`): search `x` takes row `x` modulo the rows,
  the recall rows 0 to 99. The exact truth is unchanged, one pass over every live document's row
  (read from the map, so at 10M 41 GB from the page cache or the disk).
- With `text`, document `i`'s text is `corpus.jsonl` line `i`'s title, a newline and its text
  (one text field, as generated), and text and hybrid searches take `queries.jsonl`'s titles (a
  hybrid search's title and vector are of the same query). The first `docs` lines are indexed by
  offset before the run (8 bytes each, in the tick-0 baseline) and each is read and parsed when a
  Put or a check needs it; a line past 1 MiB or a short corpus is an error before the run, a line
  that is no JSON row when it is first written. Without `text` the text is generated, as
  are text queries (`payload_bytes`, `vocab_size`, `zipf_s`).
- The readers' concurrent `get` checks judge the payload, its version included, but not the
  vector: reading the row would be a random read of `base.fbin`, more I/O than the get itself.
  The final pass reads every document and checks its vector too. With text, the readers' checks
  read the corpus line (`pread`), so they add a small random read per get.

`config/soak-cohere.yaml` is the 10M-document soak on that data (plexsrv's path; edit `dir`). The
10M rows are 41 GB, read through the page cache next to the engine's own files. Fetch the data
on a new host with:

```bash
python3 -I -m venv ~/venv-cohere && ~/venv-cohere/bin/pip install pyarrow numpy huggingface_hub
~/venv-cohere/bin/python -I thoth-bench/scripts/fetch-cohere-wiki.py ~/datasets/cohere-wiki-v3          # 10M rows, queries
~/venv-cohere/bin/python -I thoth-bench/scripts/fetch-cohere-wiki.py ~/datasets/cohere-wiki-v3 text     # corpus.jsonl, queries.jsonl
```

and compare its first rows with another copy's (`head -c 409600008 base.fbin | tail -c +9 |
sha256sum`, the first 100k rows, on each; the headers differ with the row counts).

### Token vectors (thoth-ng-nre.6)

With `multi_vector`, every document also carries token vectors (ADR-0013) on a second field
with a `MultiVector` definition (L2, `max_vectors` = `max_rows`, f16), so ingest, the Packs,
compaction and reads carry records of tens of KB before anything scores them:

```yaml
multi_vector:      # absent by default: no token vectors
  min_rows: 32     # each version's row count is drawn from min_rows..=max_rows
  max_rows: 128
  dims: 128
```

- The rows are drawn like the vectors (`vector_latent_dims` mapped into `dims`, from the seed,
  the document and its version), so every check regenerates them: the readers' gets (with
  generated vectors) and the final read-back after settle compare every row, so a row lost or
  altered by a seal, compaction or rewrite is a mismatch.
- Before the run each Shard is sent one Put whose rows have `dims + 1` dimensions: ingest must
  refuse it with its shape error (`InvalidVector`) and commit nothing, else the run stops. The
  report counts it in `refused_shapes`.
- No search reads them (no MaxSim yet), but single-vector rerank reads each candidate's whole
  Put frame (ADR-0013 item 3), so `fs_read_bytes_per_search` grows with them, as
  `fs_read_bytes_per_get` does. Their footprint is in `data_bytes`: compare it with a run
  without them. The CSV has the same columns either way.

For the Shard sweep, run the same workload with `shards: 1`, `2`, `4` and `8` (one Engine, so
one fjall Database and journal) and compare `commit_p99_s` and `pk_stall_seconds` across runs.

The CSV starts with tick 0, the resident baseline, then one row per `tick_interval` (during
ingest and while the indexes catch up): progress,
`pk_stall_seconds`, the per-tick p99 of gets, searches and commits (and of each query kind,
`search_<kind>_p99_s` for `text`, `vector`, `hybrid` and `filter`, after `data_bytes`, then
`search_turn_wait_p99_s`, how long searches queued for a turn on the searching cores), `resident_bytes`,
`harness_bytes`, `engine_resident_bytes`, `unaccounted_bytes` (negative while pools hold
reservations not yet touched), and every pool's bytes and budget. Then where the time and the
bytes go, as rates over the tick:

- `heap_in_use_bytes`: the bytes the process allocated and has not freed, as requested, counted
  by the bench's global allocator (`usage::CountingAlloc`; until thoth-ng-ybri glibc's
  `mallinfo2`, whose walk of every free chunk under the arena locks stalled searches each tick
  once the heap was large, and macOS's `malloc_zone_statistics`). It counts zeroed allocations
  never touched, so it can exceed resident memory. Tick 0 holds it before the Shard opens: the harness's model
  and the real set's line index (~450 MB at 20M real docs), to subtract before comparing the
  heap with the pools.
- `cpu_total_cores` (`getrusage`) and `cpu_<group>_cores` per thread group, by thread name:
  `log`, `seal`, `compaction`, `visibility`, `derived`, `fjall`, the harness's `writer`,
  `reader`, `searcher` and `trainer`, and `other`. A thread's time stays with its group when it
  exits: what it used since the last tick is the process total not covered by the other threads,
  split among the threads that exited (a thread born and gone between two ticks is unseen, so the
  groups can sum to a little under `cpu_total_cores`).
- `disk_read_bytes_per_s` and `disk_write_bytes_per_s`: the process's device I/O, page-cache
  hits excluded (`proc_pid_rusage` v2, `/proc/self/io`).
- `fs_read_<group>_bytes_per_s` and `fs_write_<group>_bytes_per_s`: bytes each thread group read
  and appended through the engine's `Fs`, page-cache hits included; fjall's I/O is not in them.
  `fs_syncs_<group>_per_s` counts their file and directory syncs (each a full flush on macOS).
  `fs_read_bytes_per_get` and `fs_read_bytes_per_search` divide the readers' and searchers'
  bytes by their operations: read amplification.
- The engine's counters per second: log syncs and seconds spent syncing, seals, compaction runs
  and bytes in and out, Segment merges and index spill runs.
- `cache_<pool>_hit_ratio` and `cache_<pool>_misses_per_s` for the block, block directory,
  Projection, lexicon, filter, ANN and query caches (`thoth_cache_hits_total` and
  `thoth_cache_misses_total`, labelled `pool`).
- The ingest throttle (ADR-0007) over every Shard: `ingest_lag_max_s`, the worst Shard's
  indexing lag; `ingest_throttled_shards`, how many are throttled; `ingest_throttle_factor_min`,
  the lowest factor among the throttled Shards, a factor being a Shard's cap (Seqs per second it
  admits) over its capacity estimate: 0.2-0.9 while stepping down, above 1 while the cap rises
  after the lag fell (at most 2), and 1 when no Shard is throttled (until 2026-11-10 the minimum
  also took the unthrottled Shards' 1, so it never showed a factor above 1);
  `ingest_capacity_seqs_per_s`, the Shards' capacity estimates summed (each the mean derive rate
  of the Engine's Shards with a lag at or above `search.freshness_resume`, last measured with its
  own lag there, 0 until measured); and
  `ingest_throttled_seconds`, their total
  throttled time so far. What the lag waits on: `ingest_coverage_lag_max_s`, the worst Shard's
  lag without the pending Delete jobs (Segments and visibility only); `delete_jobs_pending`, the
  Delete jobs submitted and not completed over every Shard; and `visibility_lag_seqs_max`, the
  worst Shard's committed Seq minus its `visibility_seq`.
- Last, after `recall_at_10`, the throttle per Shard N (1-based, as opened):
  `ingest_lag_s_shardN`, `ingest_throttle_factor_shardN` (1 while unthrottled) and
  `ingest_capacity_seqs_per_s_shardN`, so a multi-Shard run shows which Shard starves.
- Then `search_<kind>_p50_s`, each query kind's median over the tick.
- Last, the host, empty where the platform does not report it (and at tick 0):
  `cpu_mhz_mean` and `cpu_mhz_min`, the clock over the online CPUs when sampled (Linux
  `/sys/devices/system/cpu/cpu*/cpufreq/scaling_cur_freq`, else `/proc/cpuinfo`'s `cpu MHz`;
  empty on macOS); `cpu_throttle_events`, how much every online CPU's
  `thermal_throttle/core_throttle_count` plus `package_throttle_count` grew over the tick (Linux
  with those counters; a package's count repeats in each of its CPUs, so read it as "throttled
  or not", not as a count); and `open_fds`, the process's open file descriptors (`/proc/self/fd`,
  macOS `/dev/fd`). A laptop that clamps its clock under heat (thoth-ng-nmx5: ~0.8 GHz for ~40 s
  at a time) shows as `cpu_mhz_mean` dropping with the latencies rising: leave those ticks out
  of an A/B.
- Last of all, after `lingering` and the clause columns, `large_searches` and
  `large_search_p99_s` (0 without `large_search_threads`).

`--plot` draws these against `docs_acked` into one SVG, a panel per kind, leaving out columns
that stay zero (any workload's CSV plots).

Resident bytes are the physical footprint on macOS (`proc_pid_rusage`; `ps` RSS overstates under
random reads, see above) and `RssAnon` plus `RssShmem` on Linux: `VmRSS` less mapped files'
pages, which are page cache and which the footprint leaves out too. The engine maps no files; the
real-data soak maps `base.fbin`, which would otherwise count as engine memory.

A test runs the workload at small N on one and two Shards on every `cargo test`
(`tests/soak.rs`); the criteria are tested on hand-made samples (`tests/soak_criteria.rs`).

## api (the Server's ingest and search over HTTP, thoth-ng-mzk2.18)

Drives a thoth Server through its HTTP API (`thoth-server/openapi.yaml`), as a client sees it,
on a real set (`base.fbin` and `queries.fbin`, see "Real data" above). The phases, in order:

1. Create the Collection `bench` on `shards` Shards: `text` (text), `cohort` (filter) and
   `embedding` (vector, `dims`, `inner_product`).
2. Ingest through the batch endpoint, `batch_docs` documents a request. Document `i` is
   `base.fbin` row `i` under the Primary key `doc-i`, with `cohort` `i % cohorts`. Its text is
   `corpus.jsonl` line `i` when the directory holds `corpus.jsonl` and `queries.jsonl`, else
   1,000 bytes of the soak's Zipfian words. Vectors are sent as base64 of 16-bit floats
   (`vector_form: base64`) or as JSON arrays (`array`). A 429 is retried with the same Op id
   after its `Retry-After`, and counted.
3. Wait until searchable: a search is polled until every Shard's `indexed_seq` has reached its
   `committed_seq`, within `searchable_timeout`.
4. Search, a mix by weight (`search.mix`) of text (the query's title with text, else 1 to 3
   words), vector (`queries.fbin` rows), hybrid (both) and filtered vector (`cohort == x`), at
   `top_k`. Hits carry their fields, the API's default. A 429 (too many searches in flight) is
   counted and not retried.

Ingest and search each run under two load models:

- closed loop first: `clients` clients, each sending its next request when its last is
  answered. Its throughput is the peak for that many clients. Ingest stores
  `ingest.closed.docs` documents; search runs for `search.closed.duration`.
- then open loop: request `n` is due at `n / rate` seconds, for `duration`, whatever the Server
  answers meanwhile. Its latency is counted from when it was due, not from when it was sent,
  so a request that waits behind slow answers shows that wait (no coordinated omission). A
  request due while `max_in_flight` are in flight is dropped and counted. The ingest open loop
  stores the documents the closed loop left and ends when none is left: set `duration` to at
  least `(docs - ingest.closed.docs) / (rate × batch_docs)` seconds, and the rate under the
  closed loop's throughput. If its `duration` ends first, the run still passes on the
  documents stored, with a warning on stderr and in the summary (the report's `docs` against
  `docs_requested`). With `ingest.closed.docs` equal to `docs` it has nothing to send. A loop
  whose `duration` is `0s` sends nothing, and its `rate` and `max_in_flight` may then be 0.

After the search loops, vector recall@10: with the directory's truth for exactly the documents
stored, `gt-ip-k10-<N>M.ibin` at a multiple of 1M or `gt-ip-k10-<count>.ibin` otherwise (e.g.
`gt-ip-k10-9966682.ibin`, the full MS MARCO API set; `examples/vector_truth.rs`), against it,
every query of it; with at most 100,000, against the exact neighbours of the first 100 queries among the rows stored, one
pass over them; otherwise it is not measured. The truth is over the files' 32-bit rows, the
Server searches the 16-bit values it stores. With `recall_nprobes` (e.g. `[32, 64, 128]`,
each 1 to 512) the recall runs again at each `vector.nprobe`, into `recall_at_10_by_nprobe`;
`recall_at_10` stays the default width, the one judged (thoth-ng-aywd.1).

The report, per phase and loop: requests answered 200, documents, seconds, throughput, latency
p50, p90, p99, p999 and max over the requests answered 200 (building the request and reading
the answer included), every answer by status code, retries after 429, requests dropped,
transport errors and searches answered `incomplete`. A summary goes to stderr and `--report`
writes it all as JSON. The run fails (exit 1) on a transport error, on any answer other than
200 or 429 (a 5xx among them), or on a recall under `min_recall_at_10`; it then stops sending.

Workload YAML (`dataset_dir` is required, unknown fields are errors; `ingest` and `search`
are given whole or not at all), with the defaults:

```yaml
dataset_dir: /path/to/cohere-wiki-v3
docs: 1000000
dims: 1024
shards: 1
cohorts: 10
batch_docs: 100
vector_form: base64
top_k: 10
seed: 42
ingest:
  closed: { clients: 8, docs: 500000 }
  open: { rate: 10, duration: 10m, max_in_flight: 64 }
search:
  mix: { text: 1, vector: 1, hybrid: 1, filtered: 1 }
  closed: { clients: 8, duration: 1m }
  open: { rate: 50, duration: 1m, max_in_flight: 64 }
searchable_timeout: 10m
min_recall_at_10: 0.9
recall_nprobes: []   # e.g. [32, 64, 128, 256, 512]: recall@10 also at each vector.nprobe
existing: false      # true: `bench` already holds rows 0..docs at server.url; no create, no ingest
server:              # without `url`, a Server started in-process
  url: null          # http://host:port of a Server's API listener
  key_file: ""       # a management key of that Server on its first line; required with `url`
  tenant: default
```

Without `server.url` the bench starts a Server in-process over `--data-dir` (an empty
directory; it writes its key files there), with `--config` as its engine configuration, on
loopback and on its own tokio runtime. That is for smoke runs and the test: client and Server
then share the machine's cores, memory and page cache, and the client's work (encoding 1024
dimensions a document, parsing answers, the open loop's pacing thread, which spins) is taken
from the Server.

```bash
cargo build --release -p thoth-bench
./target/release/thoth-bench \
  --config thoth-bench/config/default.yaml \
  --workload api \
  --workload-config thoth-bench/config/api-cohere.yaml \
  --data-dir /path/to/empty/dir \
  --report api.json
```

**Numbers worth keeping need the Server on its own machine.** Start `thoth-server` there
with `server.api_bind` reachable from the bench's machine and `max_shards_per_collection` at
least `shards`, set `server.url` and `server.key_file` in the workload, and run the same
command without `--data-dir` (`--config` is still read, and unused). The Collection must be
new: the bench creates `bench` and needs the answer 201, so while an earlier run's `bench`
exists (or is still being dropped) the Server answers 409 and the run fails. Drop it between
runs (`DELETE /v1/tenants/<tenant>/collections/bench`).

`config/api-cohere.yaml` is the 1M-document run on Cohere's Wikipedia embeddings,
`config/api-msmarco.yaml` the same on MS MARCO v2 with mxbai embeddings (set made by
`scripts/msmarco-api-set.py`; runbook with `/stats`: `docs/performance/benchmark-msmarco-api.md`). A test runs
the workload at small N on every `cargo test` (`tests/api.rs`): 300 documents of 16
dimensions on two Shards, both vector forms, recall 1.

**Search latency as concurrent users increase** (thoth-ng-j1d9): the `search-load` binary runs
X users against a Server that already holds `bench`, each at most one search a second
(`--cycle 0s`: no pause, a stress test), for a fixed time, at one concurrency level per run,
e.g. `cargo run -p thoth-bench --release --bin search-load -- --url http://host:port
--key-file management.keys --set <set dir> --mode hybrid --users 8 --duration 60s`. The flags,
the pacing, the counting rules (429 waited out and resent, the deadline) and a sweep loop are
in section 11 of `docs/performance/benchmark-msmarco-api.md`.

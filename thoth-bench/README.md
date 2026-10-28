# thoth-bench

Gate harness for the thoth storage engine.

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

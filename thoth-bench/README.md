# thoth-bench

Gate harness for the thoth storage engine.

## ingest-get (first gate: ingest + exact point reads)

Writers ingest `docs` documents, each a CBOR payload (`payload_bytes` of blob plus its Primary
key) and one f32 vector of `vector_dims`, in Batches of `batch_docs` from `ingest_threads`
threads. Meanwhile `get_threads` readers `get` random acknowledged Primary keys. Every read is
checked against the document's deterministic content, and a final pass reads every document.
The run fails (exit 1) on any miss or mismatch.

Each `tick_interval` appends one CSV row: docs acknowledged, gets, committed Seq,
`pk_directory_seq` and its lag, `pk_directory_stall_seconds`, `get` p50 and p99 (cumulative,
seconds), process RSS (`ps -o rss`), and `thoth_pool_bytes` of every pool.

Workload YAML (every field optional; unknown fields are errors):

```yaml
docs: 1000000
batch_docs: 100
payload_bytes: 1000
vector_dims: 1024
ingest_threads: 8
get_threads: 4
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

Gate checks on the CSV: `pk_stall_seconds` stays 0, every `pool_*_bytes` stays within its
budget, and RSS stays within `memory.engine_budget_bytes` plus the binary's baseline.

On macOS, `ps` RSS overstates memory under random reads. The allocator keeps freed medium
allocations resident until the OS reclaims them, so RSS can exceed the live heap several-fold.
`vmmap -summary <pid>` reports the true "Physical footprint". On Linux, RSS is accurate.

A test runs the same workload at small N on every `cargo test` (`tests/ingest_get.rs`).

# Performance Sizing Benchmark Plan

The next benchmarks should help users choose hardware for a given Collection size and
understand how latency changes as search traffic increases. The current 10M and 40M runs
provide the reference on a 16-vCPU, 64 GB Server. At 40M, both shard layouts delivered
about 100 hybrid searches/s at 100 users, with a p99 of 51–80 ms. At 200 users, p99
exceeded 5 seconds. Publish the measured load curve so readers can apply their own
latency and throughput requirements. [Current benchmark results](performance.md)

## Next runs

| Priority | Corpus | Server | Question answered |
|---|---:|---|---|
| 1 | 40M | An actual 8-vCPU, 32 GB Server with local SSD | What performance can users expect from the smaller hardware configuration? |
| 2 | 80M | The reference class with 16 vCPUs, 64 GB RAM, and local SSD | How does performance change when the corpus doubles on the same Server class? |
| Follow-up | 60M | The reference Server class | Where does performance change if the 40M and 80M measurements show a sharp drop? |

Use one Shard for the initial comparisons. Add a four-Shard run if the ingest and search
tradeoff matters at that size. Report the CPU model, vCPU count, RAM, storage and engine
settings so readers can match a measurement to their deployment. The existing CPU-quota
tests provide measurements for capped workloads on the reference Server. The 8-vCPU
run will provide a measurement on a smaller machine. [CPU and memory profiles](performance.md#deployment-profiles)

## Comparison conditions

- Use the same engine build for each direct comparison. Repeat representative 40M
  points on the reference class if the engine build or hardware changes.
- Build the 80M dataset as a nested extension whose first 40M documents match the
  existing 40M run. Keep the query set, `top_k`, probe width, and query selection fixed.
  Compute exact vector ground truth over each tested corpus. [Corpus and truth files](benchmark-runbook-40m.md#stage-1-the-40m-data-set)
- Use the existing user-paced sweeps for the main comparison. Add finer load steps
  where throughput begins to level off or p99 rises sharply, and repeat those points
  to check how much they vary. For fixed arrival-rate tests, record offered searches/s
  separately from successful searches/s. [API benchmark workloads](benchmark-msmarco-api.md)
- Run the main sweeps with a warmed page cache and repeat selected points from a cold
  cache. Record CPU time per query, disk reads, and I/O pressure to help explain p99.

## Measurements to publish

| Reader question | Measurements |
|---|---|
| How long will the data load take? | Acknowledged documents/s, total time to searchable, peak indexing lag, and settled disk usage |
| How much search traffic can a Server handle? | Offered load, successful searches/s, p50 and p99 latency, 429s, and unsuccessful searches for BM25, vector, and hybrid queries |
| How does the search configuration affect quality? | Recall@10 and the tested `nprobe` and rerank settings for vector search |

Show the load curve for each tested hardware and corpus combination. Include the highest
measured throughput that keeps up with demand, and show what happens when the next tested
load overloads the Server. For engine changes, compare CPU time and p99 at the same load
and recall. For exact BM25 changes, compare result order and scores as well.

## Storage planning

| Corpus | Client dataset | Server disk per settled Collection |
|---|---:|---:|
| 40M | ~178 GB | ~116 GB |
| 60M | ~267 GB | ~174 GB |
| 80M | ~356 GB | ~232 GB |

The larger sizes are estimates based on the 40M dataset and roughly 2.9 KB per indexed
document. Allow additional Server disk for merges and use local storage for comparable
Server measurements. At 80M, keeping two shard layouts would require about 464 GB of
settled data before merge overhead. The client can stage its dataset on an attached
volume. [Droplet storage requirements](benchmark-runbook-40m.md#stage-2-the-droplets-the-owner-creates-them)

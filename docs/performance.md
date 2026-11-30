# Performance

What one thoth Server does with 10M documents on one 16 vCPU host, measured: ingest, search
latency and throughput by mode and load, recall, deployment profiles, CPU scaling, ingest and
search together, and where the CPU goes. Every number comes from one session (droplet session
3, 2026-11-29): one host type, one commit, one data set.

For why each workload behaves as it does, see `docs/workload-sensitivities.md`. For how the
benchmarks run, see `docs/benchmark-msmarco-api.md`. The scripts that ran this session are in
`thoth-bench/scripts/droplet-session/`, and `analyze.py` there prints every table below from
the raw results. The raw results are not in the repository.

## Setup

| | |
|---|---|
| Commit | `b2f3a62` (main, 2026-11-27) |
| Server host | DigitalOcean g-16vcpu-64gb: Xeon Platinum 8358, 16 vCPU, 64 GB, the droplet's own 232 GB disk, Ubuntu 24.04, kernel 6.8 |
| Client host | A 4 vCPU droplet in the same private network. It stayed at least 88% idle in every search run and at least 61% idle during ingest, so it was never the limit. |
| Server config | `config/thoth-server-16g.yaml`: a 16 GiB engine budget, `max_indexing_cores` 4, `max_searching_cores` 12. The deployment profiles and CPU scaling sections change it, and say how. |
| Data | MS MARCO v2 passages, 9,966,682 documents: about 270 bytes of text and one 1024-dimension unit-norm vector (mxbai-embed-large-v1, inner product) each, sent as base64 f16 |
| Collections | The same documents ingested twice, into a 1-Shard and a 4-Shard Collection. Both stayed on disk, and the searches ran against them with the page cache kept warm unless stated. |

**How load is applied.** `search-load` (`docs/benchmark-msmarco-api.md` section 11) runs N
users. Each user sends one search, waits for the answer, then sends the next one 1 s after the
previous send. So the request rate stays near N per second until searches take longer than a
second. Each search is a random MS MARCO dev query with `top_k` 10. Every load level runs
20 s of uncounted warmup, then 90 s measured.

- A search the Server refuses with 429 is waited out and resent. Its latency includes the
  waits.
- Under saturation, up to 4% of searches were still waiting when a run ended. They count as
  failures.

**The three modes:**

- `bm25`: a text query only.
- `vector`: a vector query only, at the default `nprobe` of 128.
- `hybrid`: both in one request, fused by RRF.

**Terms used in the tables:**

- **CPU per search:** the Server's CPU time divided by the searches it answered, from `/proc`.
- **Sustained:** the highest load tried at which the Server kept up: requests per second
  matched the users, and it answered no 429.
- **Saturation:** the most searches per second the Server answered once overloaded. Past it,
  the Server refuses the excess with 429 and latency climbs to seconds.

## Headline: 10M documents, 16 vCPU

| | 1 Shard | 4 Shards |
|---|---|---|
| Ingest | 14,554 docs/s (11.4 min) | 16,377 docs/s (10.1 min) |
| Searchable after the last write was acknowledged | 9.0 s | 8.2 s |
| Vector recall@10 at the default `nprobe` (128) | 0.961 | 0.959 |
| bm25: p50 / p99 at 200 searches/s | 2.0 / 8.1 ms | 2.9 / 11.1 ms |
| bm25: sustained; saturation | 800/s (p99 26 ms); not reached | 400/s (p99 16 ms); ~790/s |
| vector: p50 / p99 at 200 searches/s | 5.9 / 11.9 ms | 8.1 / 14.6 ms |
| vector: sustained; saturation | 400/s (p99 21 ms); 464/s | 400/s (p99 47 ms); 402/s |
| hybrid: p50 / p99 at 200 searches/s | 7.4 / 17.3 ms | 13.5 / 30.4 ms |
| hybrid: sustained; saturation | 304/s (p99 30 ms); 358/s | 192/s (p99 27 ms); 270/s |
| CPU per search: bm25 / vector / hybrid | 14 / 26 / 40 ms | 18 / 35 / 53 ms |

The hybrid sustained figures come from the 16-core arm of the CPU scaling runs, which tried
304 and 192 users. The plain sweeps jump from 200 to 400 users.

On one host, 1 Shard searches faster and at lower CPU cost, and 4 Shards ingest 12% faster.

## Ingest

Six clients send Batches of 2,000 documents in a closed loop, so the Server sets the pace.
Once a Shard's indexing lag passes `search.freshness_target` (30 s), ADR-0007's Ingest
throttle admits writes at 90% of the rate the index builds keep up with. It answers the rest
with 429, and the bench waits them out and resends them.

| Run | Shards | Documents | Acknowledged in | docs/s | Searchable after | 429s | Server CPU while acknowledging (cores) | Segments once settled |
|---|---|---|---|---|---|---|---|---|
| 1M | 1 | 1,000,000 | 14.3 s | 69,909 | 26.8 s | 0 | 6.5 | 2 |
| 10M | 1 | 9,966,682 | 684.8 s | 14,554 | 9.0 s | 986 | 3.3 | 7 |
| 10M | 4 | 9,966,682 | 608.6 s | 16,377 | 8.2 s | 681 | 5.1 | 25 |

- **At 1M, the throttle never engages.** Writes are acknowledged at the log's speed, and
  indexing finishes 27 s later. The client sent 217 MB/s, and 7.5 of the Server's 16 cores
  stayed idle, so the CPU was not the limit. What was is not known.
- **At 10M, ingest runs at the index builds' rate** and the backlog stays short: everything
  was searchable 8 to 9 s after the last acknowledgement.
- **Batch latency was uneven.** The median Batch was acknowledged in 0.2 s (1 Shard) and
  0.4 s (4 Shards), but the slowest 1% took 7.5 s and 5.3 s.
- **At 10M the Server used only 3.3 to 5.1 of its 16 cores.** The next table shows that more
  cores don't speed it up.

### More indexing cores (4M documents)

`max_indexing_cores` caps the threads that build indexes. Each run ingests 4M documents into a
new Collection.

| `max_indexing_cores` | 1 Shard: acknowledged, then searchable after | 1 Shard: total | 4 Shards: acknowledged, then searchable after | 4 Shards: total |
|---|---|---|---|---|
| 4 (the 16 GiB config) | 60.6 s + 86.1 s | 147 s | 84.9 s + 89.5 s | 174 s |
| 8 | 91.8 s + 78.2 s | 170 s | 104.6 s + 62.0 s | 167 s |
| 12 | 116.5 s + 38.3 s | 155 s | 101.3 s + 54.8 s | 156 s |

The time until everything is searchable stays at 147 to 174 s whatever the cap. More cores
move indexing from after the acknowledgements to during them, but the total doesn't shrink.
In every run the Server used 5 to 7 cores while acknowledging and 2.5 to 4 after, so a serial
step limits ingest, not the core count.
This is open as thoth-ng-weod.

Judge an ingest by the time until searchable, not by the acknowledged rate. With 4 indexing
cores, a 1-Shard 4M run acknowledges at 66,000 docs/s, but indexing then takes another 86 s.

## Search under load

Users against searches answered per second, and latency, on the settled 10M Collections. An
asterisk marks a saturated level: the Server answered 429s, and searches failed at the run's
end.

**bm25**

| Users | 1 Shard: /s | p50 | p99 | 4 Shards: /s | p50 | p99 |
|---|---|---|---|---|---|---|
| 25 | 25 | 2.8 ms | 8.7 ms | 25 | 2.8 ms | 9.1 ms |
| 50 | 50 | 2.2 ms | 7.8 ms | 50 | 2.7 ms | 9.3 ms |
| 100 | 100 | 2.0 ms | 7.3 ms | 100 | 2.7 ms | 9.7 ms |
| 200 | 200 | 2.0 ms | 8.1 ms | 200 | 2.9 ms | 11.1 ms |
| 400 | 400 | 3.0 ms | 11.9 ms | 400 | 4.6 ms | 16.4 ms |
| 800 | 799 | 6.6 ms | 25.5 ms | 787\* | 45 ms | 1,134 ms |

**vector** (`nprobe` 128)

| Users | 1 Shard: /s | p50 | p99 | 4 Shards: /s | p50 | p99 |
|---|---|---|---|---|---|---|
| 25 | 25 | 7.8 ms | 9.1 ms | 25 | 6.5 ms | 8.6 ms |
| 50 | 50 | 5.4 ms | 8.3 ms | 50 | 6.3 ms | 7.7 ms |
| 100 | 100 | 5.2 ms | 8.0 ms | 100 | 6.2 ms | 9.2 ms |
| 200 | 200 | 5.9 ms | 11.9 ms | 200 | 8.1 ms | 14.6 ms |
| 400 | 400 | 11.6 ms | 20.8 ms | 400 | 28.1 ms | 47.0 ms |
| 800 | 464\* | 109 ms | 8.3 s | 402\* | 169 ms | 11.1 s |

**hybrid**

| Users | 1 Shard: /s | p50 | p99 | 4 Shards: /s | p50 | p99 |
|---|---|---|---|---|---|---|
| 25 | 25 | 5.6 ms | 10.8 ms | 25 | 7.6 ms | 13.4 ms |
| 50 | 50 | 5.6 ms | 10.2 ms | 50 | 7.5 ms | 13.6 ms |
| 100 | 100 | 5.8 ms | 11.5 ms | 100 | 8.0 ms | 16.1 ms |
| 200 | 200 | 7.4 ms | 17.3 ms | 200 | 13.5 ms | 30.4 ms |
| 400 | 358\* | 119 ms | 3.2 s | 255\* | 183 ms | 7.1 s |
| 800 | 352\* | 231 ms | 13.2 s | 270\* | 1.1 s | 18.1 s |

**CPU per search**, across the load levels:

| Mode | 1 Shard | 4 Shards |
|---|---|---|
| bm25 | 14 to 16 ms | 17 to 20 ms |
| vector | 22 to 31 ms | 32 to 37 ms |
| hybrid | 38 to 42 ms | 51 to 54 ms |

Below saturation, p99 stays under 50 ms in every mode. Past it, latency climbs to seconds
rather than degrading gradually: the Server refuses what it cannot run, and the users wait
out those refusals and resend.

Vector search saturated with only 10 to 13 of the 16 cores busy, while hybrid used 13 to 14.
The search cap (`max_searching_cores` 12) may bind before the CPU does, but this session did
not test it.

### 1 Shard or 4

On one Server, 4 Shards cost 25 to 35% more CPU per search than 1 Shard. Each Shard probes and
scores its own Segments, and the 4-Shard Collection holds 25 Segments against 7. That extra
cost lowers the hybrid saturation point from 358/s to 270/s. In return, 4 Shards ingest 12%
faster, and recall is the same.

For a search-heavy load on one host, these numbers favour 1 Shard.

## Recall against `nprobe`

`nprobe` is the number of IVF lists a vector search probes (`docs/vector-search-primer.md`).
Recall@10 compares the Server's top 10 with the exact inner-product top 10 over every document
stored, for 3,903 queries. It measures how closely the ANN index approximates an exhaustive
search, not retrieval quality.

The latency and CPU columns are vector searches at 100 users, 10M documents.

| `nprobe` | Recall@10, 1M | Recall@10, 10M, 1 Shard | Recall@10, 10M, 4 Shards | CPU per search, 1 / 4 Shards | p50 / p99, 1 Shard | p50 / p99, 4 Shards |
|---|---|---|---|---|---|---|
| 32 | 0.940 | 0.899 | 0.899 | 17 / 20 ms | 4.3 / 6.0 ms | 5.0 / 7.3 ms |
| 64 | 0.969 | 0.936 | 0.935 | 21 / 26 ms | 4.7 / 6.0 ms | 5.5 / 8.4 ms |
| 128 (default) | 0.986 | 0.961 | 0.959 | 27 / 35 ms | 5.3 / 7.7 ms | 6.4 / 10.1 ms |
| 256 | 0.994 | 0.977 | 0.976 | 42 / 53 ms | 6.6 / 9.2 ms | 8.1 / 13.6 ms |
| 512 | 0.997 | 0.987 | 0.985 | 66 / 86 ms | 9.3 / 17.6 ms | 12.8 / 22.7 ms |

- **Going from 128 to 256** buys 1.6 points of recall at 10M for 50 to 55% more CPU per
  search.
- **Going from 128 to 64** saves 22 to 26% of the CPU and costs 2.5 points.
- **Latency barely moves at this load.** The cost shows up as fewer searches per core, as in
  the CPU scaling section.
- **Recall depends on the data.** `docs/configuration.md` quotes 0.983 at `nprobe` 128 for 10M
  Cohere vectors (thoth-ng-1yy). These mxbai vectors give 0.961.
- **A request can set its own `nprobe`**: `vector.nprobe`, from 1 to `max_nprobe`.

## Deployment profiles

Hybrid search on the 10M 4-Shard Collection. The page cache was dropped before each profile,
so each started cold.

| Profile | Limits | Engine | 50 users | 100 users | 150 users | 200 users |
|---|---|---|---|---|---|---|
| 16 GiB host | none (16 vCPU, 64 GB) | `config/thoth-server-16g.yaml` | 50/s, 8.9 / 16 ms | 100/s, 7.9 / 16 ms | 150/s, 9.7 / 20 ms | 200/s, 13.6 / 31 ms |
| Kubernetes pod | 8 CPUs, 8 GiB | `deploy/kubernetes/base/thoth-server.yaml` as of `b2f3a62` (2.25 GiB budget, 192 MiB block cache), `max_searching_cores` 6 | 50/s, 12.7 / 26 ms | 100/s, 11.5 / 30 ms | 150/s, 18.3 / 44 ms | 152/s\*, 103 ms / 6.1 s |
| Kubernetes pod, 64 MiB block cache | 8 CPUs, 8 GiB | as above, `block_cache_bytes` 64Mi | 50/s, 12.6 / 25 ms | 100/s, 11.1 / 27 ms | 150/s, 16.0 / 38 ms | 168/s\*, 88 ms / 4.2 s |
| 4 GiB host | 4 CPUs, 6 GiB | `config/thoth-server-4g.yaml` (4 GiB budget, 512 MiB of resident IVF lists) | 30/s\*, 79 ms / 9.1 s | 37/s\*, 104 ms / 16 s | 43/s\*, 106 ms / 24 s | 45/s\*, 105 ms / 28 s |

Each cell gives searches per second, then p50 / p99. The limits were applied as systemd
`CPUQuota` and `MemoryMax`. Like a pod's memory limit, `MemoryMax` counts the page cache.

The CPU limits capped the 16 vCPU host. A real 8- or 4-vCPU node may answer fewer searches;
see the caveat under CPU scaling.

For the pod, the shipped config takes `max_searching_cores` from its 8 CPUs. These runs set it
to 6, as the previous session did.

- **The 8 GiB pod holds 150 hybrid searches/s at 10M** with p99 under 45 ms.
- **The pod's block cache does little at this size.** It missed 94% of reads at the 192 MiB
  it shipped with then. Cutting it to 64 MiB gave those bytes to the page cache: p99 at 150
  users fell from 44 to 38 ms, and saturation rose from 152/s to 168/s (thoth-ng-qdob). The
  pod config now ships 64 MiB.
- **The 4 GiB profile cannot serve this Collection.** It used 1.5 to 2.2 of its 4 cores, read
  38 to 45 MB/s from disk, and spent 12 to 14% of its time stalled on IO. That makes it memory
  bound, not CPU bound.
- **Why the 4 GiB profile runs out of memory:** its config keeps resident IVF lists for about
  6.4M vectors, while this Collection's lists take about 0.9 GB. The raw f16 vectors alone are
  20 GB. At 10M documents with 1024-dimension vectors, start from the 8 GiB pod profile.

## CPU scaling and sizing

Hybrid search with the CPU limited:

- `cpu.cores` N, which sets the engine's thread counts;
- `max_searching_cores` 3N/4, as in the 16 GiB config;
- `CPUQuota` N x 100%.

Caches were warm.

| CPUs | 1 Shard: sustained | 1 Shard: saturation | CPU per search | 4 Shards: sustained | 4 Shards: saturation | CPU per search |
|---|---|---|---|---|---|---|
| 4 | 125/s (p99 49 ms) | 147/s | 26 to 27 ms | 100/s (p99 64 ms) | ~90/s | 35 ms |
| 8 | 250/s (p99 62 ms, 3 429s) | 254/s | 30 to 32 ms | 152/s (p99 36 ms) | 185/s | 41 ms |
| 16 | 304/s (p99 30 ms) | 354/s | 38 to 40 ms | 192/s (p99 27 ms) | 266/s | 50 to 53 ms |

At 4 CPUs with 4 Shards, overload cost throughput: 100 users were answered at 100/s, but 125
and 150 users only at 86 and 89/s.

**The 4- and 8-CPU rows were not measured on small hosts.** They capped the CPU time of the
16 vCPU host. As the cap goes from 4 to 16 vCPUs, CPU per search rises from 26 to 40 ms on
1 Shard and from 35 to 53 ms on 4 Shards. That is why the low-CPU rows look better per CPU.

- **The likely reason is hyperthreading.** DigitalOcean's vCPUs are hyperthreads. Under a low
  cap, each busy thread probably had a physical core to itself. At 16, two threads share each
  core and each runs slower.
- **This is an inference.** The guest sees 16 one-thread cores and cannot tell which of them
  share a physical core.
- **A real small host would likely be slower than these rows.** If its vCPUs are hyperthread
  pairs, each search would cost close to the 16-vCPU figure. At 40 ms a search, a 4 vCPU host
  tops out near 100 hybrid searches/s on 1 Shard, not 147.

**For sizing hybrid search at 10M documents,** use the 16-vCPU cost per search, whatever the
host's size:

- **1 Shard:** about 40 ms of CPU per search. Plan for about 20 searches/s per vCPU: 80/s at
  4 vCPUs, 160/s at 8, 300/s at 16.
- **4 Shards:** about 52 ms per search. Plan for about 12 per vCPU: 50/s at 4 vCPUs, 100/s at
  8, 190/s at 16.
- **Headroom:** these rates match the 16-vCPU sustained points, where p99 stayed at or under
  30 ms. Past saturation, latency goes to seconds.
- **Other modes:** bm25 costs about a third of hybrid's CPU per search, and vector about two
  thirds.

## Ingest and search together

A 10M ingest into a new 4-Shard Collection. From 60 s in, 100 users ran hybrid searches for
480 s. The Collection grew from about 1M to about 8M documents during the searches.

| | Ingest alone | With 100 hybrid users |
|---|---|---|
| Ingest | 16,377 docs/s | 15,071 docs/s (-8%) |
| Searchable after the last acknowledgement | 8.2 s | 12.8 s |
| Indexing lag per Shard, mean over the ingest | 24 s | 35 s |
| Search p50 / p99 | 8.0 / 16.1 ms (settled 10M, 100 users) | 16.0 / 49.3 ms |
| Searches answered | | 100/s, no 429, no failures |
| Server CPU | 5.1 cores | 9.6 cores during the searches |

Search keeps its rate while ingest runs, at about twice the settled latency. Ingest loses 8%.

**Indexing lag peaked at 2 to 2.4 minutes in every 10M ingest, against a 30 s target.**
Indexing lag is how far behind the newest acknowledged write a Shard's searchable data is.

- It peaked at 2 to 2.4 minutes in all three 10M ingests, with or without searches.
- In the first 3 to 5 minutes of each run, the lag grew by about one second per second, so no
  new data became searchable during that stretch. It then fell back within a minute.
- Later rises stayed under 70 s.
- The cause was not identified in this run.

## Where the CPU goes

`perf` sampled the Server for 60 s during hybrid search at 200 users. Shares of the Server's
CPU time:

| Where | 1 Shard | 4 Shards |
|---|---|---|
| Vector: PQ list scan | 29.3% | 30.1% |
| Vector: list scan inlined into the rerank readers' work loop | 6.5% | 6.3% |
| Vector: nearest centroids, rerank dot products | 3.2% | 2.5% |
| Text: MaxScore scoring | 16.8% | 15.3% |
| Text: postings decode | 11.5% | 10.5% |
| Kernel read path | 5.9% | 6.8% |
| malloc / free | 4.0% | 4.9% |
| crc32c (block checksums) | 2.0% | 1.8% |
| Block directory and caches | 2.0% | 1.4% |
| Locks and scheduling | 1.5% | 1.2% |
| DocKey reads (thoth-ng-bxg9) | under 0.2% | 0.3% |
| Other functions listed, none above 0.8% | 1.7% | 3.1% |
| Functions under perf's 0.2% listing limit | 15.4% | 15.9% |

- **About two thirds of the CPU is the search work itself.** Vector scanning takes about 39%,
  and text scoring and decoding about 27%.
- **The rerank-reader line is vector scanning.** The readers' work loop for a vector probe
  calls `scan_share`, which the compiler inlined, so perf charges that scan to the loop.
- **DocKey reads are now 0.3% of the CPU.** They are what thoth-ng-bxg9 would remove.
- **perf itself slowed the 4-Shard run.** Its p99 was 78 ms under perf, against 30 ms
  without.

## Changes since session 2

The previous session measured commit `05b6c88`. To compare it with `b2f3a62`, both binaries
ran on this session's host:

- the same 10M Collections, the 16 GiB config, and warm caches;
- each binary right after the other, the new one first.

The engine changes in between:

- **thoth-ng-my6s:** a search's prepared query and nearest lists are shared across its Shards.
- **thoth-ng-w3bg:** one candidate bound is kept across a search's Shards.
- **thoth-ng-upib:** a text cursor reads ahead no block past its range.
- **thoth-ng-egu3:** a quiet Shard merges its tier-0 tail.
- **thoth-ng-hgf0:** the heap is trimmed only above the engine budget.

| | `05b6c88` | `b2f3a62` |
|---|---|---|
| hybrid, 1 Shard: CPU per search | 39.6 ms | 39.6 ms |
| hybrid, 1 Shard: p99 at 200 users | 40.9 ms | 17.4 ms |
| hybrid, 1 Shard: saturation | 343/s | 362/s |
| hybrid, 4 Shards: CPU per search | 59.0 ms | 51.9 ms (-12%) |
| hybrid, 4 Shards: p99 at 200 users | 205 ms | 30.7 ms |
| hybrid, 4 Shards: saturation | 244/s | 251/s |
| vector, 4 Shards: CPU per search | 40.4 ms | 34.3 ms (-15%) |
| vector, 4 Shards: 400 users | saturated at 315/s, p99 5.1 s | 400/s, p99 60 ms |

- **4-Shard searches gained the most.** That fits changes that share work across a search's
  Shards.
- **1 Shard costs the same CPU.** Its p99 difference at 200 users comes from one run of each,
  and may be noise.
- **The hybrid comparison favours the old binary.** In the hybrid pairs the new binary ran
  first, right after a step on other data, so its first level read from disk (39 MB/s) while
  the old binary found the cache warm. Both vector runs found it warm.

**Why not compare with session 2's own numbers.** This session re-ran session 2's binary and
config on a new 4M 4-Shard ingest. It acknowledged 33,100 docs/s, where session 2 had
measured 19,500 on the same droplet type and CPU model. Two hosts of one type differed that
much, so only the A/B on one host is used here.

## What was not measured

- **More than 10M documents.** The engine-level soaks reach 40M; see
  `docs/workload-sensitivities.md`.
- **Retrieval quality** (MRR@10, nDCG). It does not depend on hardware, and it comes from the
  engine-level relevance harness (`docs/benchmark-msmarco-api.md` section 0).
- **Filtered search on its own.** The ingest runs' search mix is a quarter filtered, but the
  mix reports no latency per kind. The whole mix, with 8 closed-loop clients, ran at 370/s on
  1 Shard and 304/s on 4. At a steady 20/s its p50 / p99 was 6.5 / 13.5 ms and
  8.2 / 15.9 ms.
- **Writes other than new documents:** updates, deletes, Delete jobs, and compaction under
  them.
- **Other request shapes:** MaxSim rescoring, `top_k` above 10, and pagination.
- **Whether `max_searching_cores` caps vector throughput** before the CPU does.
- **Small hosts.** The 4- and 8-CPU figures come from capping the 16 vCPU host, not from 4
  or 8 vCPU machines.
- **The hyperthreading effect** on CPU per search. It is inferred above, not measured.
- **Other hardware:** ARM, network-attached volumes, slower disks, and the cost of syncing
  writes on each.
- **Run-to-run variance.** Each arm ran once. Treat differences of a few percent as noise:
  block I showed two hosts of one type differing by much more.
- **More than one Collection or Tenant at once, and more than one Node.** Clustering is not
  built.

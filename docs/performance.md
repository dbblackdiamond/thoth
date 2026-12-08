# Benchmarking Results

These benchmarks measure ingestion and search on a single `thoth` Server with 10M and 40M
MS MARCO v2 documents. The 10M baseline appears first, followed by the
[40M results](#40m-documents).

The [API benchmark guide](benchmark-msmarco-api.md) describes the workloads, and
[Workload sensitivities](workload-sensitivities.md) explains how they respond to configuration
changes. The scripts in `thoth-bench/scripts/droplet-session/` run the sessions and summarize
the results.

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
20 s of uncounted warmup, then 90 s measured. If the Server refuses a search with a 429 status code, 
then the search is waited out and resent. It is important to note that, in this case, the search
latency includes the wait. 
It is also worth noting that, under saturation, up to 4% of searches were still waiting when a run
ended. They were counted as failures.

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
- **Indexing lag:** how long a Shard's oldest write that is acknowledged but not yet searchable
has been waiting; 0 when everything acknowledged is searchable. While it is high, searches miss
recent changes: documents written in that window are stored safely but not found, and updates
and deletes from it are not reflected yet. Past `search.freshness_target` (30 s by default) the
Ingest throttle also slows writes, answering part of them with 429 until indexing catches up.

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

The time until everything is searchable settles between 147 to 174 s whatever the cap. More cores
move indexing from after the acknowledgements to during them, but the total doesn't shrink.
In every run, the Server used 5 to 7 cores while acknowledging and 2.5 to 4 after, so a serial
step limits ingest, not the core count.
This is open as thoth-ng-weod.

Based on this, ingest should be judged by the time until searchable, not by the acknowledged rate. With 4 indexing
cores, a 1-Shard 4M run acknowledges at 66,000 docs/s, but indexing then takes another 86 s.

## Search under load

Users against searches answered per second, and latency, on the settled 10M Collections. An
asterisk marks a saturated level: the Server answered 429s, and searches failed at the run's
end.

**bm25**

| Users | 1 Shard: /s | p50    | p99     | 4 Shards: /s | p50    | p99      |
| ----- | ----------- | ------ | ------- | ------------ | ------ | -------- |
| 25    | 25          | 2.8 ms | 8.7 ms  | 25           | 2.8 ms | 9.1 ms   |
| 50    | 50          | 2.2 ms | 7.8 ms  | 50           | 2.7 ms | 9.3 ms   |
| 100   | 100         | 2.0 ms | 7.3 ms  | 100          | 2.7 ms | 9.7 ms   |
| 200   | 200         | 2.0 ms | 8.1 ms  | 200          | 2.9 ms | 11.1 ms  |
| 400   | 400         | 3.0 ms | 11.9 ms | 400          | 4.6 ms | 16.4 ms  |
| 800   | 799         | 6.6 ms | 25.5 ms | 787          | 45 ms  | 1,134 ms |

**vector** (`nprobe` 128)

| Users | 1 Shard: /s | p50     | p99     | 4 Shards: /s | p50     | p99     |
| ----- | ----------- | ------- | ------- | ------------ | ------- | ------- |
| 25    | 25          | 7.8 ms  | 9.1 ms  | 25           | 6.5 ms  | 8.6 ms  |
| 50    | 50          | 5.4 ms  | 8.3 ms  | 50           | 6.3 ms  | 7.7 ms  |
| 100   | 100         | 5.2 ms  | 8.0 ms  | 100          | 6.2 ms  | 9.2 ms  |
| 200   | 200         | 5.9 ms  | 11.9 ms | 200          | 8.1 ms  | 14.6 ms |
| 400   | 400         | 11.6 ms | 20.8 ms | 400          | 28.1 ms | 47.0 ms |
| 800   | 464         | 109 ms  | 8.3 s   | 402          | 169 ms  | 11.1 s  |

**hybrid**

| Users | 1 Shard: /s | p50    | p99     | 4 Shards: /s | p50     | p99     |
| ----- | ----------- | ------ | ------- | ------------ | ------- | ------- |
| 25    | 25          | 5.6 ms | 10.8 ms | 25           | 7.6 ms  | 13.4 ms |
| 50    | 50          | 5.6 ms | 10.2 ms | 50           | 7.5 ms  | 13.6 ms |
| 100   | 100         | 5.8 ms | 11.5 ms | 100          | 8.0 ms  | 16.1 ms |
| 200   | 200         | 7.4 ms | 17.3 ms | 200          | 13.5 ms | 30.4 ms |
| 400   | 358         | 119 ms | 3.2 s   | 255          | 183 ms  | 7.1 s   |
| 800   | 352         | 231 ms | 13.2 s  | 270          | 1.1 s   | 18.1 s  |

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

On a single `thoth` Server, 4 Shards cost 25 to 35% more CPU per search than 1 Shard. Each Shard probes and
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
Cohere vectors. These mxbai vectors give 0.961.
- **A request can set its own** `nprobe`: `vector.nprobe`, from 1 to `max_nprobe`.

## Deployment profiles

Hybrid search on the 10M 4-Shard Collection. The page cache was dropped before each profile,
so each started cold.

| Profile                            | Limits                | Engine                                                                                                                     | 50 users            | 100 users           | 150 users           | 200 users             |
| ---------------------------------- | --------------------- | -------------------------------------------------------------------------------------------------------------------------- | ------------------- | ------------------- | ------------------- | --------------------- |
| 64 GB host                         | none (16 vCPU, 64 GB) | `config/thoth-server-16g.yaml` (16 GiB budget)                                                                                       | 50/s, 8.9 / 16 ms   | 100/s, 7.9 / 16 ms  | 150/s, 9.7 / 20 ms  | 200/s, 13.6 / 31 ms   |
| Kubernetes pod                     | 8 CPUs, 8 GiB         | `deploy/kubernetes/base/thoth-server.yaml` as of `b2f3a62` (2.25 GiB budget, 192 MiB block cache), `max_searching_cores` 6 | 50/s, 12.7 / 26 ms  | 100/s, 11.5 / 30 ms | 150/s, 18.3 / 44 ms | 152/s, 103 ms / 6.1 s |
| Kubernetes pod, 64 MiB block cache | 8 CPUs, 8 GiB         | as above, `block_cache_bytes` 64Mi                                                                                         | 50/s, 12.6 / 25 ms  | 100/s, 11.1 / 27 ms | 150/s, 16.0 / 38 ms | 168/s, 88 ms / 4.2 s  |
| 6 GiB host                         | 4 CPUs, 6 GiB         | `config/thoth-server-4g.yaml` (4 GiB budget, 512 MiB of resident IVF lists)                                                | 30/s, 79 ms / 9.1 s | 37/s, 104 ms / 16 s | 43/s, 106 ms / 24 s | 45/s, 105 ms / 28 s   |

Each cell gives searches per second, then p50 / p99. The limits were applied as systemd
`CPUQuota` and `MemoryMax`. Like a pod's memory limit, `MemoryMax` counts the page cache.

The CPU limits capped the 16 vCPU host. A real 8- or 4-vCPU node may answer fewer searches;
see the caveat under CPU scaling.

For the pod, the shipped config takes `max_searching_cores` from its 8 CPUs. These runs set it
to 6, as the previous session did.

- **The 8 GiB pod holds 150 hybrid searches/s at 10M** with p99 under 45 ms.
- **The 6 GiB host is too small to handle 50 searches/s or more with 10M documents.** It
answered 30 to 45/s at every load tried, with p99 in seconds. Lower loads were not tried,
but would indicate that such host is better used for testing or low user count environments.

## CPU scaling and sizing

Even though the testing was done on a single host with 16 vCPU, trying to simulate smaller hosts
was attempted by leveraging `CPUQuota` and running hybrid searches with CPU capped:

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

**The 4- and 8-CPU rows are the 16 vCPU host with its CPU time capped, not 4- or 8-vCPU
machines.** Under a cap, each search cost less CPU: from 4 to 16 vCPUs, CPU per search rises
from 26 to 40 ms on 1 Shard and from 35 to 53 ms on 4 Shards. So the capped rows answer more
searches per CPU than the 16-vCPU row, and likely more than a real 4- or 8-vCPU machine would.

**For sizing hybrid search at 10M documents,** use the 16-vCPU cost per search as a starting point.
These rates assume enough memory to keep what search reads in the page cache: the runs above
had 64 GB. With less, searches wait on the disk and fall short (see "Deployment profiles"). On
4 Shards, the 6 GiB host answered at most 45/s on 4 CPUs, under the 50/s below, while the 8 GiB
pod held 150/s on 8 CPUs, above its 100/s.

- **1 Shard:** about 40 ms of CPU per search. Plan for about 20 searches/s per vCPU: 80/s at
4 vCPUs, 160/s at 8, 300/s at 16.
- **4 Shards:** about 52 ms per search. Plan for about 12 per vCPU: 50/s at 4 vCPUs, 100/s at
8, 190/s at 16.
- **Headroom:** these rates match the 16-vCPU sustained points, where p99 stayed at or under
30 ms. Past saturation, latency goes to seconds.
- **Other modes:** bm25 costs about a third of hybrid's CPU per search, and vector about two
thirds.

## Ingest and search together

While running ingest and search separately allows to gain insight into the performance of each,  
a more realistic test is to run search while ingestion is running. To do this, an ingest of the 10M documents was started into a new 4-Shard Collection. From 60 s in, 100 users ran hybrid searches for 480 s. The Collection grew from about 1M to about 8M documents during the searches.

| | Ingest alone | With 100 hybrid users |
|---|---|---|
| Ingest | 16,377 docs/s | 15,071 docs/s (-8%) |
| Searchable after the last acknowledgement | 8.2 s | 12.8 s |
| Indexing lag per Shard, mean over the ingest | 24 s | 35 s |
| Search p50 / p99 | 8.0 / 16.1 ms (settled 10M, 100 users) | 16.0 / 49.3 ms |
| Searches answered | | 100/s, no 429, no failures |
| Server CPU | 5.1 cores | 9.6 cores during the searches |

Search keeps its rate while ingest runs, at about twice the settled latency. Ingest loses 8%.

**Indexing lag peaked at 2 to 2.4 minutes in all three 10M ingests, with or without searches,
against its 30 s target.** (Indexing lag is defined under "Setup".)

- In the first 3 to 5 minutes of each run, the lag grew by about one second per second: no
new data became searchable during that stretch. It then fell back within a minute.
- The Ingest throttle was already refusing writes from 60 to 120 s in. Admitting fewer writes
would not have shortened that stretch.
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
- **perf itself slowed the 4-Shard run.** Its p99 was 78 ms under perf, against 30 ms
without.

## Limits of the 10M baseline

- **Retrieval quality** (MRR@10, nDCG). It does not depend on hardware, and it comes from the
engine-level relevance harness (`docs/benchmark-msmarco-api.md` section 0).
- **Filtered search on its own.** The ingest runs' search mix is a quarter filtered, but the
mix reports no latency per kind. The whole mix, with 8 closed-loop clients, ran at 370/s on
1 Shard and 304/s on 4. At a steady 20/s its p50 / p99 was 6.5 / 13.5 ms and
8.2 / 15.9 ms.
- **Writes other than new documents:** updates, deletes, Delete jobs, and compaction under
them.
- **Other request shapes:** MaxSim rescoring, `top_k` above 10, and pagination.
- **Whether** `max_searching_cores` **caps vector throughput** before the CPU does.
- **Small hosts.** The 4- and 8-CPU figures come from capping the 16 vCPU host, not from 4
or 8 vCPU machines.
- **Other hardware:** ARM, network-attached volumes, slower disks, and the cost of syncing
writes on each.
- **Run-to-run variance.** Each arm ran once. Treat differences of a few percent as noise:
block I showed two hosts of one type differing by much more.
- **More than one Collection or Tenant at once, and more than one Node.** Clustering is not
built.

## 40M documents

Droplet session 4 ran on December 7–8, 2026 UTC at `cffc70b`. The Server had 16 vCPUs
(Xeon Platinum 8358), 64 GB RAM, and 480 GiB of local disk capacity. A 4-vCPU client drove
the Server over the private network. Both droplets ran Ubuntu 24.04 with Linux 6.8.
All 33 steps exited successfully, and the workstation copy matched the 440-file manifest.

The 40M set uses a new nested sample of MS MARCO v2 and 1,024-dimensional vectors from
the same `mxbai-embed-large-v1` model as the 10M baseline. The 1M smoke test uses a prefix
of that new sample.
Each 40M Collection exceeds the Server's RAM. The main search sweeps keep the page cache
between steps, and the deployment-profile tests drop it before each profile.
See the [40M benchmark runbook](benchmark-runbook-40m.md).

### Ingest and searchability at 40M

The ingest workload uses six clients sending batches of 2,000 documents. Peak indexing lag
is the largest five-second sample for any individual Shard during the run.

| Run | Shards | Documents | Acknowledged in | Docs/s | Searchable after last ack | 429 retries | Peak indexing lag |
|---|---:|---:|---:|---:|---:|---:|---:|
| Smoke | 1 | 1,000,000 | 16.3 s | 61,448 | 5.8 s | 0 | 7.3 s |
| Ingest alone | 1 | 40,000,000 | 42.1 min | 15,839 | 13.1 s | 1,855 | 62.1 s |
| Ingest alone | 4 | 40,000,000 | 28.2 min | 23,643 | 15.7 s | 1,157 | 126.1 s |
| Ingest with hybrid search | 4 | 40,000,000 | 29.2 min | 22,800 | 11.1 s | 1,423 | 141.0 s |

Four Shards ingested 49% more documents per second than one Shard at 40M, up from 12.5% at
10M. After the last acknowledgement, indexing took 13 to 16 seconds on the 40M ingest-only
runs, compared with 8 to 9 seconds at 10M. The settled 40M Collections had 16 Segments on
one Shard and 32 on four Shards, up from 7 and 25 at 10M.

### Search under load at 40M

Each cell gives successful searches per second and p50 / p99 latency. Latency includes
time spent waiting on 429 retries. An asterisk marks levels with 429 responses.

| Mode | Users | 1 Shard: rate, p50 / p99 | 4 Shards: rate, p50 / p99 |
|---|---:|---|---|
| BM25 | 25 | 25.0/s, 5.3 / 24.0 ms | 25.0/s, 5.8 / 26.6 ms |
| BM25 | 50 | 49.9/s, 4.3 / 21.7 ms | 50.0/s, 5.2 / 27.6 ms |
| BM25 | 100 | 99.9/s, 3.9 / 23.1 ms | 99.9/s, 5.1 / 28.9 ms |
| BM25 | 200 | 199.8/s, 6.2 / 36.7 ms | 199.8/s, 8.9 / 48.3 ms |
| BM25 | 400 | 343.9/s\*, 132 ms / 4.12 s | 296.5/s\*, 168 ms / 5.29 s |
| BM25 | 800 | 343.9/s\*, 223 ms / 14.23 s | 298.7/s\*, 273 ms / 16.22 s |
| Vector | 25 | 25.0/s, 11.7 / 14.1 ms | 25.0/s, 11.2 / 14.0 ms |
| Vector | 50 | 50.0/s, 8.9 / 12.6 ms | 49.9/s, 9.6 / 12.8 ms |
| Vector | 100 | 99.9/s, 9.1 / 15.5 ms | 99.9/s, 10.0 / 17.8 ms |
| Vector | 200 | 199.8/s, 19.9 / 36.1 ms | 199.7/s, 44.0 / 70.3 ms |
| Vector | 400 | 219.8/s\*, 227 ms / 9.22 s | 204.1/s\*, 318 ms / 10.25 s |
| Vector | 800 | 217.9/s\*, 1.21 / 22.26 s | 201.7/s\*, 1.16 / 24.38 s |
| Hybrid | 25 | 25.0/s, 10.6 / 26.7 ms | 25.0/s, 12.7 / 32.3 ms |
| Hybrid | 50 | 49.9/s, 10.3 / 29.0 ms | 49.9/s, 12.8 / 36.9 ms |
| Hybrid | 100 | 99.9/s, 14.7 / 51.0 ms | 99.9/s, 24.2 / 80.0 ms |
| Hybrid | 200 | 131.6/s\*, 376 ms / 5.51 s | 118.7/s\*, 420 ms / 5.41 s |
| Hybrid | 400 | 129.6/s\*, 621 ms / 19.38 s | 119.2/s\*, 610 ms / 20.44 s |
| Hybrid | 800 | 129.5/s\*, 1.37 / 36.40 s | 117.9/s\*, 1.42 / 40.44 s |

At 10M, both shard layouts sustained 200 hybrid searches/s with p99 latencies of 17.3 and
30.4 ms. At the same offered load at 40M, both used about 14.5 Server CPU cores, returned
429s, and had p99 latencies above 5 seconds. BM25 and vector still kept up at 200 users,
with higher latency than at 10M.

### Recall and probe width at 40M

Recall@10 uses the exact inner-product top 10 for all 3,903 dev queries. The throughput,
latency, and CPU columns come from a separate vector sweep at 100 users.

| `nprobe` | 1 Shard recall@10 | 4 Shards recall@10 | 1 Shard: rate, p50 / p99 | 4 Shards: rate, p50 / p99 | CPU ms/search, 1 / 4 Shards |
|---:|---:|---:|---|---|---:|
| 32 | 0.9138 | 0.9118 | 99.9/s, 5.9 / 9.2 ms | 99.9/s, 6.6 / 10.5 ms | 30.0 / 35.2 |
| 64 | 0.9452 | 0.9426 | 99.9/s, 7.3 / 12.6 ms | 99.9/s, 8.2 / 13.6 ms | 44.4 / 50.0 |
| 128 | 0.9663 | 0.9635 | 99.9/s, 14.1 / 29.3 ms | 99.8/s, 23.4 / 43.8 ms | 70.0 / 78.4 |
| 256 | 0.9799 | 0.9769 | 99.9/s, 59.1 / 123.4 ms | 99.8/s, 68.6 / 145.3 ms | 132.4 / 143.1 |
| 512 | 0.9880 | 0.9843 | 60.2/s, 620 ms / 8.84 s | 56.4/s, 820 ms / 11.91 s | 258.0 / 271.7 |

Doubling `nprobe` from 128 to 256 raised recall by 1.3 to 1.4 percentage points and nearly
doubled CPU time per search. At 512 probes, both layouts saturated at 100 users. On the
1M smoke test, the default probe width reached 0.9831 recall@10.

### Deployment profiles and CPU scaling at 40M

Each deployment profile starts with a cold page cache on the four-Shard Collection.
Each cell gives successful searches per second and p50 / p99 latency for hybrid search.

| Profile | 50 users | 100 users | 150 users | 200 users |
|---|---|---|---|---|
| 64 GB host, 16 vCPUs | 49.9/s, 22.3 / 64.9 ms | 99.9/s, 34.2 / 108.6 ms | 115.4/s, 394 ms / 3.54 s | 112.3/s, 476 ms / 6.28 s |
| Kubernetes pod, 8 CPUs and 8 GiB | 43.6/s, 455 ms / 4.32 s | 44.7/s, 598 ms / 12.53 s | 43.7/s, 693 ms / 24.34 s | 43.1/s, 756 ms / 25.71 s |
| 6 GiB host, 4 CPUs | 12.2/s, 387 ms / 27.31 s | 12.4/s, 413 ms / 41.54 s | 11.6/s, 412 ms / 53.41 s | 11.5/s, 415 ms / 63.46 s |

At 100 users, the two memory-capped profiles read about 125 and 133 MB/s from disk,
compared with 17 MB/s on the 64 GB host. Host I/O pressure (PSI `some`) was 9.4% and 15.3%
under the memory caps, compared with 1.4% on the 64 GB host. The pod profile uses the
64 MiB block cache, which reached 100 searches/s with a 27 ms p99 at 10M.

The separate CPU-quota tests use warm caches and the 16 GiB engine budget. Sustained rates
are the highest tested without 429s. Peak rates include overloaded levels.

| CPU quota | 1 Shard sustained, p99 | 1 Shard peak | 4 Shards sustained, p99 | 4 Shards peak |
|---:|---|---:|---|---:|
| 4 | 47.9/s, 198.5 ms | 53.0/s | 24.0/s, 202.7 ms | 44.3/s |
| 8 | 47.9/s, 49.4 ms | 89.3/s | 47.9/s, 98.5 ms | 78.1/s |
| 16 | 95.9/s, 92.2 ms | 130.3/s | 95.8/s, 193.7 ms | 114.0/s |

### Ingest and search together at 40M

In the four-Shard mixed run, 100 hybrid users began searching 60 seconds into ingest and
ran for 480 seconds. Acknowledged documents grew from about 3M to 7M during that window,
compared with about 1M to 8M in the 10M session. The table compares the same workload across
the two sessions.

| Measure | 10M | 40M |
|---|---:|---:|
| Ingest with concurrent search | 15,071 docs/s | 22,800 docs/s |
| Ingest rate change from ingest alone | −8.0% | −3.6% |
| Hybrid searches answered | 100/s | 97.8/s |
| Hybrid p50 / p99 | 16.0 / 49.3 ms | 19.4 / 82.3 ms |
| Search 429 responses | 0 | 673 |
| Unsuccessful searches | 0 | 0 |

### CPU profile at 40M

`perf` sampled 60 seconds of hybrid search at 200 users. PQ/ADC scanning includes inlined
scan work. The shares below use the symbol groups in `analyze.py`.

| Where | 1 Shard | 4 Shards |
|---|---:|---:|
| Vector: PQ/ADC scan | 39.5% | 37.8% |
| Vector: nearest centroids and rerank dot products | 1.1% | 1.1% |
| Text: MaxScore scoring | 18.5% | 19.0% |
| Text: postings decode | 14.0% | 13.3% |
| Kernel read path | 4.2% | 4.8% |
| crc32c | 1.7% | 1.7% |
| Block directory and caches | 0.8% | 0.7% |
| malloc / free | 0.6% | 1.0% |
| Locks and scheduling | 0.2% | 0.3% |
| Other listed symbols | 9.9% | 9.4% |
| Symbols below perf's 0.2% listing limit | 9.6% | 11.0% |

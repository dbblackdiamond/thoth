# Thoth sizing guide

The sizing runs measured one Shard on an 8-vCPU, 32 GiB Server at 40M documents and
a 16-vCPU, 64 GiB Server at 40M and 80M. The 40M reference on the larger Server
shares its documents with the first 40M of the 80M Collection. The earlier 10M and
40M sweeps add points from a different CPU model. All use MS MARCO v2 passage text
and one 1,024-dimensional embedding per document. [Earlier benchmarks](performance.md)

## What to expect

- **Time to searchable.** The 40M Collection took 38.0 minutes on 8 vCPUs and
  34.5 minutes on 16 vCPUs. The 80M Collection took 63.1 minutes on 16 vCPUs.
- **Search under load.** At 40M, hybrid served about 50 searches/s with a 57 ms
  p99 on the 8-vCPU Server and about 100/s with a 32 ms p99 on the 16-vCPU
  Server. At 80M, the 16-vCPU Server served about 50/s with a 62 ms p99.
- **CPU and disk.** On the same 16-vCPU Server, doubling the Collection from
  40M to 80M raised CPU time per vector search from about 56 to 106 ms at
  100 users. Settled disk use went from 120 to 239 GB.

## Ingest

Six clients send batches of 2,000 documents in a closed loop. The acknowledgement
rate measures how fast the Server accepts writes. Time to searchable includes the
indexing work after the last acknowledgement. Dataset staging and the recall check
run outside that interval.

| Run | Acknowledged docs/s | Time to searchable | After last ack | Peak sampled lag | Batch p99 | 429 retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 40M, 8 vCPUs / 32 GiB | 17,595 | 38.0 min | 9.2 s | 129 s | 4.33 s | 1,542 |
| 40M, 16 vCPUs / 64 GiB | 19,456 | 34.5 min | 11.5 s | 55 s | 3.12 s | 940 |
| 80M, 16 vCPUs / 64 GiB | 21,212 | 63.1 min | 12.3 s | 54 s | 2.87 s | 1,277 |

At 40M, the 16-vCPU Server shortened time to searchable by about 9% and cut peak
sampled indexing lag from 129 to 55 seconds. The ingest throttle begins to limit
writes when lag exceeds the configurable `search.freshness_target`, which defaults
to 30 seconds in these runs. [Search settings](../operations/configuration.md#13-search)

The 1M smoke runs finished in 22–43 seconds across the sessions. The earlier 10M
ingests on 16 vCPUs finished in 10.3–11.6 minutes. In the earlier four-Shard mixed
run, indexing lag peaked at 141 seconds while the Collection grew from about 3M to
7M documents. For a deployment that ingests and searches at the same time, the
write rate, indexing lag, and search p99 need to be measured together.
[Ingest measurements](performance.md#ingest) · [Mixed ingest and search](performance.md#ingest-and-search-together)

## Search under load

The warm sweeps use `top_k=10` on settled Collections and keep the page cache
between steps. Each user sends one request at a time, with at least a second
between sends. The rate divides successful searches by the timed period plus the
time to finish outstanding requests. Latency includes retry waits.
The 429 count is the number of HTTP 429 answers. Failures count searches that
ended unsuccessfully.

The first table gives the highest tested one-Shard rate that kept at least 99% of
its pace with p99 at or below 100 ms. The 100 ms limit provides a common comparison
point. Every entry from the sizing runs also had zero 429s, failed searches, and
incomplete responses. Rates and latencies are rounded.

| Documents and Server | BM25 rate and p99 | Vector rate and p99 | Hybrid rate and p99 |
| --- | ---: | ---: | ---: |
| 10M, 16 vCPUs / 64 GiB, Xeon Platinum 8358 | 799/s, 26 ms | 400/s, 21 ms | 200/s, 17 ms |
| 40M, 8 vCPUs / 32 GiB, Xeon Gold 6548N | 150/s, 66 ms | 100/s, 27 ms | 50/s, 57 ms |
| 40M, 16 vCPUs / 64 GiB, Xeon Platinum 8358 | 200/s, 37 ms | 200/s, 36 ms | 100/s, 51 ms |
| 40M, 16 vCPUs / 64 GiB, Xeon Gold 6548N, reference pass | 200/s, 28 ms | 200/s, 20 ms | 100/s, 32 ms |
| 80M, 16 vCPUs / 64 GiB, Xeon Gold 6548N | 100/s, 46 ms | 100/s, 33 ms | 50/s, 62 ms |

In the curves below each cell gives successful searches per second, p50 / p99
latency, and 429s / failures in parentheses. A dash marks an untested point.

### BM25

| Users | 40M, 8 vCPUs | 40M, 16 vCPUs (reference) | 80M, 16 vCPUs |
| ---: | --- | --- | --- |
| 25 | 25.0/s, 5.5 / 33.2 ms (0 / 0) | 25.0/s, 4.5 / 19.8 ms (0 / 0) | 25.0/s, 6.9 / 39.5 ms (0 / 0) |
| 50 | 50.0/s, 4.8 / 34.4 ms (0 / 0) | — | 50.0/s, 5.9 / 38.6 ms (0 / 0) |
| 100 | 99.9/s, 5.7 / 42.8 ms (0 / 0) | 99.9/s, 3.6 / 19.5 ms (0 / 0) | 99.9/s, 6.8 / 45.9 ms (0 / 0) |
| 150 (refine) | 149.8/s, 8.5 / 66.3 ms (0 / 0) | — | — |
| 200 | 199.5/s, 30.9 / 183.8 ms (119 / 1) | 199.8/s, 4.9 / 27.6 ms (0 / 0) | 199.7/s, 21.5 / 123.5 ms (0 / 0) |
| 200 (repeat) | 199.4/s, 29.1 / 182.4 ms (115 / 3) | — | — |
| 300 (refine) | — | — | 230.2/s, 205.1 / 5,187.4 ms (9,987 / 103) |
| 400 | 214.2/s, 138.8 / 11,020.3 ms (22,287 / 272) | — | 227.3/s, 252.5 / 9,231.7 ms (20,750 / 242) |
| 400 (repeat) | — | — | 227.9/s, 259.8 / 9,242.5 ms (20,839 / 233) |
| 800 | 207.7/s, 214.8 / 25,159.9 ms (56,294 / 681) | — | 222.2/s, 404.8 / 23,110.6 ms (55,224 / 658) |

At 80M, the Server kept up at 200 users with a 124 ms p99 and zero 429s. At
300 users it served 230 searches/s with a 5.2 s p99 as it returned 429s and
clients retried.

### Vector search

The default probe width is `nprobe=128`.

| Users | 40M, 8 vCPUs | 40M, 16 vCPUs (reference) | 80M, 16 vCPUs |
| ---: | --- | --- | --- |
| 25 | 25.0/s, 11.8 / 18.5 ms (0 / 0) | 25.0/s, 8.0 / 9.2 ms (0 / 0) | 25.0/s, 16.7 / 22.3 ms (0 / 0) |
| 50 | 50.0/s, 11.1 / 17.8 ms (0 / 0) | — | 49.9/s, 16.5 / 24.3 ms (0 / 0) |
| 100 | 99.9/s, 13.7 / 27.2 ms (0 / 0) | 99.9/s, 7.7 / 12.4 ms (0 / 0) | 99.9/s, 20.6 / 32.6 ms (0 / 0) |
| 150 (refine) | 137.3/s, 153.9 / 3,166.6 ms (2,298 / 17) | — | 132.9/s, 304.3 / 4,351.2 ms (2,102 / 16) |
| 200 | 136.6/s, 171.3 / 6,198.2 ms (8,315 / 97) | 199.8/s, 11.1 / 20.0 ms (0 / 0) | 133.4/s, 356.7 / 5,344.7 ms (8,306 / 85) |
| 200 (repeat) | 135.1/s, 174.3 / 6,330.6 ms (8,518 / 101) | — | 132.6/s, 360.2 / 5,298.1 ms (8,407 / 76) |
| 400 | 133.3/s, 291.8 / 18,198.4 ms (26,960 / 312) | — | 130.4/s, 615.3 / 18,379.3 ms (26,165 / 309) |
| 800 | 126.8/s, 1,173.2 / 34,262.5 ms (57,925 / 726) | — | 124.3/s, 1,363.7 / 35,451.8 ms (57,184 / 720) |

At 100 users on the 16-vCPU Server, both 40M and 80M served about 100 searches/s.
p99 went from 12.4 to 32.6 ms as the Collection doubled. At 200 users the 40M
reference still kept up, and the 80M run served 133/s with a 5.3 s p99.

### Hybrid search

| Users | 40M, 8 vCPUs | 40M, 16 vCPUs (reference) | 80M, 16 vCPUs |
| ---: | --- | --- | --- |
| 25 | 25.0/s, 14.8 / 41.1 ms (0 / 0) | 25.0/s, 9.9 / 23.7 ms (0 / 0) | 25.0/s, 21.0 / 51.6 ms (0 / 0) |
| 50 | 49.9/s, 14.9 / 56.9 ms (0 / 0) | — | 49.9/s, 22.2 / 62.0 ms (0 / 0) |
| 75 (refine) | 74.9/s, 34.4 / 136.6 ms (0 / 0) | — | 74.9/s, 51.3 / 175.0 ms (0 / 0) |
| 100 | 82.5/s, 265.9 / 4,128.4 ms (2,652 / 30) | 99.9/s, 10.5 / 32.2 ms (0 / 0) | 81.7/s, 495.2 / 4,562.8 ms (2,002 / 21) |
| 100 (repeat) | 81.8/s, 271.4 / 4,245.3 ms (2,683 / 27) | — | 81.7/s, 510.8 / 4,558.8 ms (2,018 / 26) |
| 200 | 80.2/s, 333.1 / 14,321.6 ms (12,196 / 140) | 163.2/s, 280.0 / 4,202.0 ms (5,479 / 46) | 80.0/s, 643.9 / 14,744.6 ms (11,413 / 129) |
| 400 | 77.2/s, 531.9 / 31,349.9 ms (28,234 / 348) | — | 77.3/s, 1,080.6 / 30,692.1 ms (27,219 / 340) |
| 800 | 72.8/s, 1,317.2 / 49,434.8 ms (53,795 / 740) | — | 72.3/s, 1,602.0 / 50,643.8 ms (53,921 / 732) |

At 75 hybrid users, the 8-vCPU Server at 40M and the 16-vCPU Server at 80M
kept up without 429s, with p99 of 137 and 175 ms respectively. At 100 users both
served about 82/s with p99 above 4 seconds. A larger dedicated-CPU Server or a
Collection spread across Nodes can be tested when the target exceeds these points.

## CPU time per search

The 40M reference and 80M run use the same 16-vCPU Xeon Gold 6548N Server, build,
settings, and queries. The table divides Server CPU time by completed searches
at levels that kept up with the paced rate.

| Search and paced users | CPU ms/search at 40M | CPU ms/search at 80M |
| --- | ---: | ---: |
| BM25, 100 users | 33 | 59 |
| Vector, 100 users | 56 | 106 |
| Hybrid, 25 users | 92 | 170 |

Multiplying the target rate by CPU seconds per search estimates the cores busy
with search. At 80M, 100 hybrid searches/s at 170 ms of CPU per search would need
about 17 busy vCPUs, before allowing room for bursts or ingest. At 100 hybrid
users the 80M run used 14.8 of 16 vCPUs and averaged 0.02 MB/s of disk reads.
The warm 40M run on 8 vCPUs used 7.4 cores at the same load, with negligible disk
reads.

## Cold page cache and memory limits

The cold runs restart the Server and drop the OS page cache before each hybrid
load. At 25 users, both sizes still served about 25 searches/s. p99 rose from
41 to 238 ms at 40M and from 52 to 578 ms at 80M, as the Servers read more
from their local disks.

| Run | Hybrid users | Warm p99 | Cold searches/s | Cold p50 / p99 | Cold 429s / failures | Cold disk reads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 40M, 8 vCPUs | 25 | 41.1 ms | 25.0 | 21.1 / 237.7 ms | 0 / 0 | 107.8 MB/s |
| 40M, 8 vCPUs | 100 | 4,128.4 ms | 73.1 | 311.8 / 5,268.7 ms | 3,581 / 33 | 143.3 MB/s |
| 80M, 16 vCPUs | 25 | 51.6 ms | 25.0 | 22.1 / 578.4 ms | 0 / 0 | 187.3 MB/s |
| 80M, 16 vCPUs | 100 | 4,562.8 ms | 80.2 | 496.8 / 4,656.2 ms | 1,996 / 27 | 234.0 MB/s |

Host RAM covers the engine, the OS, and the page cache. A container memory limit
includes the page cache charged to the container. At 100 hybrid users in the
earlier four-Shard 40M test, the Kubernetes profile capped at 8 CPUs and 8 GiB
served about 45/s with a 12.5 s p99, reading 125 MB/s from disk. The 64 GiB host
served about 100/s with a 109 ms p99 and 17 MB/s of disk reads. At 10M, the
8 GiB profile held 100/s with a 27 ms p99. The profiles also differed in CPU
limits and engine settings. [Deployment profiles](performance.md#deployment-profiles) · [Engine memory pools](../operations/configuration.md#15-memory-the-memory-budget-and-its-pools)

## Storage

A settled copy of these Collections used about 3 KB per document. The suggested
local Server disks leave room for writes, index merges, the OS, and logs with
one primary Collection.

| Documents | Settled Thoth data per Collection | Suggested local Server SSD/NVMe | Unpacked benchmark dataset on separate client |
| ---: | ---: | ---: | ---: |
| 40M | 120 GB measured | 240 GiB | 178 GB |
| 80M | 239 GB measured | 480 GiB | 356 GB |

Two retained 80M copies would occupy about 478 GB before merge and filesystem
headroom. A separate 200 GiB volume fits the unpacked 40M benchmark set on
the client, and 400 GiB fits the 80M set. The Server measurements use local
SSD/NVMe. [Storage planning](benchmark-sizing-plan.md#storage-planning)

## Result count and probe width

At 10M and 25 paced users, vector and hybrid kept up through `top_k=200`. At
400, the next tested value, both dropped to about 18 searches/s with a
1.47 s p99. At five users, p99 at 400 was 80–88 ms. A smaller `page_size`
fetches fewer documents after ranking the same `top_k` window.
[Result-count sweep](benchmark-top-k.md)

At the default `nprobe=128` and rerank factor of 32, the full-size sizing runs
measured 96.5–96.9% recall@10 against exact vector results. In the earlier
one-Shard 40M probe sweep, raising `nprobe` from 128 to 256 increased recall
from 96.6% to 98.0%. At 100 users, p99 rose from 29 to 123 ms. The query
settings and recall target are therefore part of the sizing comparison.
[Probe-width measurements](performance.md#recall-against-nprobe)

## Shard layout and placement

On the earlier 16-vCPU, 64 GiB Server, four Shards shortened the 40M load from
42.3 to 28.5 minutes. At 100 warm hybrid users, the one-Shard Collection had
a 51 ms p99 and the four-Shard Collection had an 80 ms p99. One Shard is
the starting point for search on a single Server. The four-Shard ingest
gives a second point when bulk load time matters. [Shard comparison](performance.md#ingest)

The v0.0.2 cluster test measured four Shards holding 4M documents. On four
4-vCPU Nodes with one Shard each, hybrid served 422 searches/s under a
100 ms p99 ceiling. With all four Shards on one 4-vCPU Node it served
125/s under the same ceiling. The results give a point for spreading
search work across Nodes at 4M. [Four-Node benchmark](performance.md#a-cluster-of-4-nodes)

## Benchmark setup and coverage

The December 14, 2026 sizing runs used build `cffc70b`, Xeon Gold 6548N
Servers with local SSD, Ubuntu 24.04, and separate 4-vCPU clients on a
private network. Each Collection used one Shard and a 16 GiB engine budget.
The 8-vCPU Server capped indexing at two cores and search at six. The
16-vCPU Server capped them at four and 12.

Each run drew from the same MS MARCO dev queries with seed 42, using
`top_k=10` and the default probe and rerank settings. Each warm level ran
for 20 seconds of warmup and 90 seconds of measurement. The cold levels used
zero warmup. When the Server returned 429s, a search failed, or the completed
rate fell more than 5% below pace, the first such level in each coarse sweep
ran again. A further measurement used the midpoint between that level and
the preceding one. The tables label these *repeat* and *refine*. The 40M
reference used three load levels per mode. Across the 61 search measurements,
the client recorded zero incomplete responses.

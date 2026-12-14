# Thoth sizing guide

Choose hardware using the number of documents a search can reach, the dominant query mode,
the peak search rate, and the p99 latency (99th percentile) and error rate your
application can tolerate.
The measurements below cover MS MARCO passage text and one 1,024-dimensional embedding
per document. Use the load curves to choose a starting point for your own workload.

## Choose a single Server

Each cell gives the highest tested point in the corresponding one-Shard sweep that
completed at least 99% of the paced rate with p99 at or below 100 ms. The new sizing
runs also had zero HTTP 429 responses, failed searches, and incomplete results at
those points. Rates and latencies are rounded in this table. Use 100 ms as an example
target, or read the curves at your own target.

| Documents and Server | BM25 rate and p99 | Vector rate and p99 | Hybrid rate and p99 |
| --- | ---: | ---: | ---: |
| 10M, 16 vCPUs / 64 GiB, Xeon Platinum 8358 | 799/s, 26 ms | 400/s, 21 ms | 200/s, 17 ms |
| 40M, 8 vCPUs / 32 GiB, Xeon Gold 6548N | 150/s, 66 ms | 100/s, 27 ms | 50/s, 57 ms |
| 40M, 16 vCPUs / 64 GiB, Xeon Platinum 8358 | 200/s, 37 ms | 200/s, 36 ms | 100/s, 51 ms |
| 40M, 16 vCPUs / 64 GiB, Xeon Gold 6548N, reference pass | 200/s, 28 ms | 200/s, 20 ms | 100/s, 32 ms |
| 80M, 16 vCPUs / 64 GiB, Xeon Gold 6548N | 100/s, 46 ms | 100/s, 33 ms | 50/s, 62 ms |

For a 40M collection targeting about 100 hybrid searches/s, the 16-vCPU, 64 GiB
Server is the measured starting point. For about 50/s at 40M, the 8-vCPU, 32 GiB
Server held the rate. At 80M, the 16-vCPU Server held 75 hybrid searches/s with
zero retries and a 175 ms p99. At 100 users it completed about 82/s with a 4.6 s p99.
For a target above these points, test a larger dedicated-CPU Server or distribute
the search work across Nodes. [Earlier single-Server sweeps](performance.md#search-under-load)

BM25 at 80M also kept up at 200 users, with zero retries and a 124 ms p99. With
300 users it completed about 230/s at a 5.2 s p99. The gap between those two points
matters when setting a latency target or deciding how much traffic to admit.

## Size CPU and memory separately

On the same 16-vCPU Xeon Gold 6548N Server, the 80M run used roughly twice the CPU
per search of the 40M reference. The corpora share their first 40M documents and
the same queries, build, and settings.

| Search and paced users | CPU ms/search at 40M | CPU ms/search at 80M |
| --- | ---: | ---: |
| BM25, 100 users | 33 | 59 |
| Vector, 100 users | 56 | 106 |
| Hybrid, 25 users | 92 | 170 |

For a first CPU estimate, multiply peak searches/s by the measured CPU seconds per
search at a load that keeps up. For example, 100 hybrid searches/s at 80M corresponds
to about 17 busy vCPUs at the measured 170 ms/search, before allowing headroom for
bursts or ingest. At 100 hybrid users in the 80M run, Thoth used 14.8 of the 16 vCPUs
while disk reads averaged 0.02 MB/s. The warm 40M run on 8 vCPUs showed the same
pattern at 100 hybrid users, using 7.4 vCPUs with negligible disk reads. Use the CPU
estimate to select a host to test at your target load.

Memory also determines how much data Linux can keep in its page cache. After
restarting the Server and dropping the page cache, both hosts completed about 25
hybrid searches/s at 25 users, with a higher tail latency and more local disk reads.

| Run | Hybrid users | Warm p99 | Cold searches/s | Cold p50 / p99 | Cold 429s / failures | Cold disk reads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 40M, 8 vCPUs | 25 | 41.1 ms | 25.0 | 21.1 / 237.7 ms | 0 / 0 | 107.8 MB/s |
| 40M, 8 vCPUs | 100 | 4,128.4 ms | 73.1 | 311.8 / 5,268.7 ms | 3,581 / 33 | 143.3 MB/s |
| 80M, 16 vCPUs | 25 | 51.6 ms | 25.0 | 22.1 / 578.4 ms | 0 / 0 | 187.3 MB/s |
| 80M, 16 vCPUs | 100 | 4,562.8 ms | 80.2 | 496.8 / 4,656.2 ms | 1,996 / 27 | 234.0 MB/s |

Size host RAM with room for the engine, the operating system, and the page cache.
Container memory limits include the page cache charged to the container. In the
earlier four-Shard 40M test at 100 hybrid users, an 8-vCPU, 8 GiB Kubernetes profile
completed about 45/s with a 12.5 s p99 and averaged 125 MB/s of disk reads. The
64 GiB host completed about 100/s with a 109 ms p99 and averaged 17 MB/s. At 10M the
same 8 GiB profile held 100/s with a 27 ms p99. The profiles also differed in
CPU limits and engine settings. [Deployment profile measurements](performance.md#deployment-profiles) · [Engine memory pools](../operations/configuration.md#15-memory-the-memory-budget-and-its-pools)

## Budget time and disk for ingest

Time to searchable combines the timed write phase and the remaining indexing time
after the last acknowledgement. Budget separately for staging the dataset and
verifying recall. These runs used six ingest clients with batches of 2,000 documents.

| Run | Acknowledged docs/s | Time to searchable | After last ack | Peak sampled lag | Batch p99 | 429 retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 40M, 8 vCPUs / 32 GiB | 17,595 | 38.0 min | 9.2 s | 129 s | 4.33 s | 1,542 |
| 40M, 16 vCPUs / 64 GiB | 19,456 | 34.5 min | 11.5 s | 55 s | 3.12 s | 940 |
| 80M, 16 vCPUs / 64 GiB | 21,212 | 63.1 min | 12.3 s | 54 s | 2.87 s | 1,277 |

At 40M, doubling the host size shortened time to searchable by about 9% and cut
peak sampled indexing lag by more than half. The configurable
`search.freshness_target` feeds the ingest throttle and defaults to 30
seconds in these runs. For workloads with concurrent writes and searches, measure
both indexing lag and search p99 at the expected write rate. The earlier four-Shard
mixed run reached a peak sampled lag of 141 seconds while the collection was still
growing. [Ingest measurements](performance.md#ingest) · [Ingest and search together](performance.md#ingest-and-search-together)

The 1M smoke tests took 22–43 seconds to make the documents searchable. The earlier
16-vCPU, 64 GiB benchmarks took 10.3–11.6 minutes at 10M. At 40M on that
hardware, four Shards reduced the time from 42.3 to 28.5 minutes. At 100 warm
hybrid users, p99 was 51 ms on one Shard and 80 ms on four. Start with one Shard
for a single Server when search is the priority. Compare additional Shards if
faster bulk loading is important.
[Shard comparison](performance.md#ingest)

For passages and embeddings like these, estimate about **3 KB per document** for
a settled single copy. Provision space for each retained Collection or copy, plus
room for writes, index merges, the OS, and logs.

| Documents | Settled Thoth data per Collection | Suggested local Server SSD/NVMe | Unpacked benchmark dataset on separate client |
| ---: | ---: | ---: | ---: |
| 40M | 120 GB measured | 240 GiB | 178 GB |
| 80M | 239 GB measured | 480 GiB | 356 GB |

The Server sizes assume one primary Collection. Two 80M copies at this density
would occupy about 478 GB of settled data before headroom. For the benchmark client,
a 200 GiB volume can stage the 40M corpus and a 400 GiB volume can stage the 80M
corpus. Keep the Server data on local SSD/NVMe when comparing against these
measurements. [Benchmark storage and dataset layout](benchmark-sizing-plan.md#storage-planning)

## Match the query and deployment to the benchmark

- **Result count.** At 10M and 25 paced users, vector and hybrid kept up through
  `top_k=200`. At the next tested value, 400, both fell to about 18 searches/s
  with 1.47 s p99. With five users at 400, p99 was 80–88 ms. A smaller
  `page_size` fetches fewer documents while ranking the same `top_k` window.
  [Result-count sweep](benchmark-top-k.md)
- **Vector recall.** The new full-size runs measured 96.5–96.9% recall@10 against
  exact vector results at the default `nprobe=128` and rerank factor of 32. The
  earlier 40M one-Shard test at 100 users raised recall from 96.6% to 98.0% by
  increasing `nprobe` from 128 to 256, with p99 rising from 29 to 123 ms in that
  probe sweep. Include your actual probe width and rerank settings when sizing.
  [Probe-width measurements](performance.md#recall-against-nprobe)
- **Shard placement.** For workloads that exceed a single Server, test spreading
  Shards across Nodes at the target corpus size. The published v0.0.2 test with 4M
  documents measured 422 hybrid searches/s on four 4-vCPU Nodes against 125/s on
  one 4-vCPU Node, with a p99 ceiling of 100 ms in both cases.
  [Four-Node benchmark](performance.md#a-cluster-of-4-nodes)

## Full sizing-run measurements

The December 14, 2026 sizing runs used the same Thoth build (`cffc70b`), Xeon Gold
6548N Servers, local SSD, Ubuntu 24.04, and separate 4-vCPU clients on a private
network. Each Collection used one Shard and the same 16 GiB engine budget, with
indexing and searching caps of 2 and 6 on the 8-vCPU Server, and 4 and 12 on the
16-vCPU Server. Each search run sampled the same MS MARCO dev query set with seed
42, using `top_k=10` and the default vector probe and rerank settings.

Each paced user had at most one search in flight and waited at least one second
between sends. Warm levels used 20 seconds of warmup and 90 seconds of measurement.
Cold levels restarted the Server, dropped the OS page cache, and used zero warmup.
The rates are successful searches divided by the measured time including any drain.
Latencies include retry waits for successful searches. The 429 count is the number
of HTTP 429 answers, while failures count searches that ended unsuccessfully.
The first coarse level with a throughput shortfall of more than 5%, an HTTP 429, or
a failed search triggered two more measurements. *Refine* marks the midpoint
between that level and the preceding level. *Repeat* marks the second measurement
at the triggering level. The 40M reference used three load levels per search mode.

Each cell gives **successful searches/s · p50 / p99 in ms · 429s / failures**.
A dash marks a load that was untested for that search mode. Across the 61 search
measurements, the client recorded zero incomplete responses.

### 40M on 8 vCPUs

| Users | BM25 | Vector | Hybrid |
| ---: | --- | --- | --- |
| 25 | 25.0 · 5.5 / 33.2 · 0 / 0 | 25.0 · 11.8 / 18.5 · 0 / 0 | 25.0 · 14.8 / 41.1 · 0 / 0 |
| 50 | 50.0 · 4.8 / 34.4 · 0 / 0 | 50.0 · 11.1 / 17.8 · 0 / 0 | 49.9 · 14.9 / 56.9 · 0 / 0 |
| 75 (refine) | — | — | 74.9 · 34.4 / 136.6 · 0 / 0 |
| 100 | 99.9 · 5.7 / 42.8 · 0 / 0 | 99.9 · 13.7 / 27.2 · 0 / 0 | 82.5 · 265.9 / 4,128.4 · 2,652 / 30 |
| 100 (repeat) | — | — | 81.8 · 271.4 / 4,245.3 · 2,683 / 27 |
| 150 (refine) | 149.8 · 8.5 / 66.3 · 0 / 0 | 137.3 · 153.9 / 3,166.6 · 2,298 / 17 | — |
| 200 | 199.5 · 30.9 / 183.8 · 119 / 1 | 136.6 · 171.3 / 6,198.2 · 8,315 / 97 | 80.2 · 333.1 / 14,321.6 · 12,196 / 140 |
| 200 (repeat) | 199.4 · 29.1 / 182.4 · 115 / 3 | 135.1 · 174.3 / 6,330.6 · 8,518 / 101 | — |
| 400 | 214.2 · 138.8 / 11,020.3 · 22,287 / 272 | 133.3 · 291.8 / 18,198.4 · 26,960 / 312 | 77.2 · 531.9 / 31,349.9 · 28,234 / 348 |
| 800 | 207.7 · 214.8 / 25,159.9 · 56,294 / 681 | 126.8 · 1,173.2 / 34,262.5 · 57,925 / 726 | 72.8 · 1,317.2 / 49,434.8 · 53,795 / 740 |

### 40M on 16 vCPUs (reference)

| Users | BM25 | Vector | Hybrid |
| ---: | --- | --- | --- |
| 25 | 25.0 · 4.5 / 19.8 · 0 / 0 | 25.0 · 8.0 / 9.2 · 0 / 0 | 25.0 · 9.9 / 23.7 · 0 / 0 |
| 100 | 99.9 · 3.6 / 19.5 · 0 / 0 | 99.9 · 7.7 / 12.4 · 0 / 0 | 99.9 · 10.5 / 32.2 · 0 / 0 |
| 200 | 199.8 · 4.9 / 27.6 · 0 / 0 | 199.8 · 11.1 / 20.0 · 0 / 0 | 163.2 · 280.0 / 4,202.0 · 5,479 / 46 |

### 80M on 16 vCPUs

| Users | BM25 | Vector | Hybrid |
| ---: | --- | --- | --- |
| 25 | 25.0 · 6.9 / 39.5 · 0 / 0 | 25.0 · 16.7 / 22.3 · 0 / 0 | 25.0 · 21.0 / 51.6 · 0 / 0 |
| 50 | 50.0 · 5.9 / 38.6 · 0 / 0 | 49.9 · 16.5 / 24.3 · 0 / 0 | 49.9 · 22.2 / 62.0 · 0 / 0 |
| 75 (refine) | — | — | 74.9 · 51.3 / 175.0 · 0 / 0 |
| 100 | 99.9 · 6.8 / 45.9 · 0 / 0 | 99.9 · 20.6 / 32.6 · 0 / 0 | 81.7 · 495.2 / 4,562.8 · 2,002 / 21 |
| 100 (repeat) | — | — | 81.7 · 510.8 / 4,558.8 · 2,018 / 26 |
| 150 (refine) | — | 132.9 · 304.3 / 4,351.2 · 2,102 / 16 | — |
| 200 | 199.7 · 21.5 / 123.5 · 0 / 0 | 133.4 · 356.7 / 5,344.7 · 8,306 / 85 | 80.0 · 643.9 / 14,744.6 · 11,413 / 129 |
| 200 (repeat) | — | 132.6 · 360.2 / 5,298.1 · 8,407 / 76 | — |
| 300 (refine) | 230.2 · 205.1 / 5,187.4 · 9,987 / 103 | — | — |
| 400 | 227.3 · 252.5 / 9,231.7 · 20,750 / 242 | 130.4 · 615.3 / 18,379.3 · 26,165 / 309 | 77.3 · 1,080.6 / 30,692.1 · 27,219 / 340 |
| 400 (repeat) | 227.9 · 259.8 / 9,242.5 · 20,839 / 233 | — | — |
| 800 | 222.2 · 404.8 / 23,110.6 · 55,224 / 658 | 124.3 · 1,363.7 / 35,451.8 · 57,184 / 720 | 72.3 · 1,602.0 / 50,643.8 · 53,921 / 732 |

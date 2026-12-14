# Performance

These benchmarks show how long it takes to load MS MARCO v2 documents into one `thoth`
Server and how much search traffic it can serve. The tests used 1M, 10M, and 40M documents
on the same 16-vCPU, 64 GB Server class. The last section measures a cluster of 4 Nodes
against one Node (A cluster of 4 Nodes).

For hardware selection and the 40M and 80M sizing runs, see the
[Thoth sizing guide](sizing-guide.md).

## What to expect

- **Time to searchable.** From the start of ingest until all documents were searchable,
  the 1M smoke runs took 22–41 seconds, the 10M runs took 10.3–11.6 minutes, and the 40M
  runs took 28.5–42.3 minutes. Four Shards shortened the total time at 40M by about
  14 minutes.
- **Search under load.** At 100 hybrid users, both shard layouts kept up at 10M and 40M.
  At 200 users, both kept up at 10M, while 40M served 119–132 searches/s with p99 latency
  above 5 seconds. BM25 and vector search still served about 200/s at 40M.
- **Shard count and memory.** One Shard used less CPU per search in both full-size runs.
  At 40M, the 8 GiB profile delivered about 45 hybrid searches/s at 100 users, compared
  with 100/s on the 64 GB host.
- **A cluster.** On four Nodes of 4 vCPUs, a 4-Shard Collection spread one Shard per Node
  served 2.25–3.5 times one Node's searches/s at half its p99 or less, and ingested 3.0 times
  as fast with clients connected to every Node.

## Ingest

Six clients send batches of 2,000 documents in a closed loop. The acknowledgement rate
measures how quickly the Server accepts writes. The time to searchable also includes the
indexing work after the final acknowledgement.

| Collection | Shards | Docs/s | Acknowledged in | Searchable after last ack | Total to searchable | 429 retries | Settled Segments |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1M, session 3 smoke | 1 | 69,909 | 14.3 s | 26.8 s | 41.1 s | 0 | 2 |
| 1M, session 4 smoke | 1 | 61,448 | 16.3 s | 5.8 s | 22.1 s | 0 | 2 |
| 10M | 1 | 14,554 | 684.8 s | 9.0 s | 11.6 min | 986 | 7 |
| 10M | 4 | 16,377 | 608.6 s | 8.2 s | 10.3 min | 681 | 25 |
| 40M | 1 | 15,839 | 2,525.4 s | 13.1 s | 42.3 min | 1,855 | 16 |
| 40M | 4 | 23,643 | 1,691.8 s | 15.7 s | 28.5 min | 1,157 | 32 |

Both 1M smoke runs finished acknowledging writes before indexing caught up. At 10M and
40M, indexing and ingest ran together, and four Shards raised acknowledgement throughput
by about 13% and 49%, respectively. The 10M runs used 3.3 and 5.1 Server cores during
acknowledgement on one and four Shards. The 40M runs used 3.3 and 6.1.

At 10M, the p99 time to acknowledge a 2,000-document batch was 7.5 seconds on one Shard
and 5.3 seconds on four. At 40M, it was 4.85 and 3.13 seconds, respectively.

Indexing lag is the age of a Shard's oldest acknowledged write that is still waiting to
become searchable. When lag exceeds the configurable `search.freshness_target` (30 seconds
by default), the ingest throttle limits admission based on the indexing rate and returns
429s for the client to retry. See the [search settings](../operations/configuration.md#13-search).

Lag peaked at about 120–144 seconds across the 10M ingests. The 40M ingest-only peaks were
62 seconds on one Shard and 126 seconds on four Shards, based on five-second samples.

## Search under load

The 10M and 40M corpus-size sweeps use `top_k=10` on settled Collections and keep the
page cache between steps.
Each cell gives successful searches per second and p50 / p99 latency (median and 99th
percentile). Every user sends one request at a time, with at least a second between sends.
At saturation, retries and slow responses reduce the completed rate. Latency includes
time spent waiting on retries. The 1M runs used the API smoke workload and the recall test.

### BM25

| Users | 1 Shard, 10M | 1 Shard, 40M | 4 Shards, 10M | 4 Shards, 40M |
| ---: | --- | --- | --- | --- |
| 25 | 25/s, 2.8 / 8.7 ms | 25.0/s, 5.3 / 24.0 ms | 25/s, 2.8 / 9.1 ms | 25.0/s, 5.8 / 26.6 ms |
| 50 | 50/s, 2.2 / 7.8 ms | 49.9/s, 4.3 / 21.7 ms | 50/s, 2.7 / 9.3 ms | 50.0/s, 5.2 / 27.6 ms |
| 100 | 100/s, 2.0 / 7.3 ms | 99.9/s, 3.9 / 23.1 ms | 100/s, 2.7 / 9.7 ms | 99.9/s, 5.1 / 28.9 ms |
| 200 | 200/s, 2.0 / 8.1 ms | 199.8/s, 6.2 / 36.7 ms | 200/s, 2.9 / 11.1 ms | 199.8/s, 8.9 / 48.3 ms |
| 400 | 400/s, 3.0 / 11.9 ms | 343.9/s, 132 ms / 4.12 s | 400/s, 4.6 / 16.4 ms | 296.5/s, 168 ms / 5.29 s |
| 800 | 799/s, 6.6 / 25.5 ms | 343.9/s, 223 ms / 14.23 s | 787/s, 45 / 1,134 ms | 298.7/s, 273 ms / 16.22 s |

At 200 users, the 40M runs decoded about 8,000–9,800 postings blocks per search and
used about 39–48 ms of Server CPU per search. The 10M sweeps used 14–20 ms. The 40M disk
averaged about 0.6 MB/s of reads and was busy less than 1% of the time. The counters
point to CPU work traversing and decoding cached postings and scoring documents as
the main cost at this load. At 400 users, both layouts used about 15 of 16 cores and
started returning 429s. Retry waits contributed to the p99 reaching 4.1–5.3 seconds.

### Vector search

The default probe width is `nprobe=128`.

| Users | 1 Shard, 10M | 1 Shard, 40M | 4 Shards, 10M | 4 Shards, 40M |
| ---: | --- | --- | --- | --- |
| 25 | 25/s, 7.8 / 9.1 ms | 25.0/s, 11.7 / 14.1 ms | 25/s, 6.5 / 8.6 ms | 25.0/s, 11.2 / 14.0 ms |
| 50 | 50/s, 5.4 / 8.3 ms | 50.0/s, 8.9 / 12.6 ms | 50/s, 6.3 / 7.7 ms | 49.9/s, 9.6 / 12.8 ms |
| 100 | 100/s, 5.2 / 8.0 ms | 99.9/s, 9.1 / 15.5 ms | 100/s, 6.2 / 9.2 ms | 99.9/s, 10.0 / 17.8 ms |
| 200 | 200/s, 5.9 / 11.9 ms | 199.8/s, 19.9 / 36.1 ms | 200/s, 8.1 / 14.6 ms | 199.7/s, 44.0 / 70.3 ms |
| 400 | 400/s, 11.6 / 20.8 ms | 219.8/s, 227 ms / 9.22 s | 400/s, 28.1 / 47.0 ms | 204.1/s, 318 ms / 10.25 s |
| 800 | 464/s, 109 ms / 8.3 s | 217.9/s, 1.21 / 22.26 s | 402/s, 169 ms / 11.1 s | 201.7/s, 1.16 / 24.38 s |

At 200 users, each search at 40M scored about 2.7 million compressed vector codes in
the selected IVF lists and reranked 320 candidates. It used 67–71 ms of Server CPU per
search, compared with 22–37 ms across the 10M sweeps. At 100 users, increasing `nprobe`
from 128 to 256 almost doubled the codes scored and raised p99 from 29–44 ms to
123–145 ms. Reranking stayed at about 320 candidates and disk reads stayed below
2 MB/s, which points to list scanning as the main source of the extra CPU work.

Disk reads fell from 21–33 MB/s at 25 users to 3.2–8.5 MB/s at 200 users. At 400 users,
the disk was busy less than 1% of the time, the Server used about 15 cores, and 429
retries contributed to p99 reaching 9.2–10.3 seconds.

### Hybrid search

Hybrid search combines BM25 and vector results using reciprocal rank fusion.

| Users | 1 Shard, 10M | 1 Shard, 40M | 4 Shards, 10M | 4 Shards, 40M |
| ---: | --- | --- | --- | --- |
| 25 | 25/s, 5.6 / 10.8 ms | 25.0/s, 10.6 / 26.7 ms | 25/s, 7.6 / 13.4 ms | 25.0/s, 12.7 / 32.3 ms |
| 50 | 50/s, 5.6 / 10.2 ms | 49.9/s, 10.3 / 29.0 ms | 50/s, 7.5 / 13.6 ms | 49.9/s, 12.8 / 36.9 ms |
| 100 | 100/s, 5.8 / 11.5 ms | 99.9/s, 14.7 / 51.0 ms | 100/s, 8.0 / 16.1 ms | 99.9/s, 24.2 / 80.0 ms |
| 200 | 200/s, 7.4 / 17.3 ms | 131.6/s, 376 ms / 5.51 s | 200/s, 13.5 / 30.4 ms | 118.7/s, 420 ms / 5.41 s |
| 400 | 358/s, 119 ms / 3.2 s | 129.6/s, 621 ms / 19.38 s | 255/s, 183 ms / 7.1 s | 119.2/s, 610 ms / 20.44 s |
| 800 | 352/s, 231 ms / 13.2 s | 129.5/s, 1.37 / 36.40 s | 270/s, 1.1 / 18.1 s | 117.9/s, 1.42 / 40.44 s |

At 40M, the first tested load with 429s was 400 users for BM25 and vector, and 200 users
for hybrid. At 200 hybrid users, the 40M runs used about 14.5 Server CPU cores. In the
10M sweeps, hybrid first returned 429s at 400 users.

| Mode | 1 Shard, 10M | 1 Shard, 40M | 4 Shards, 10M | 4 Shards, 40M |
|---|---:|---:|---:|---:|
| BM25 CPU ms/search | 14–16 | 40–43 | 17–20 | 48–50 |
| Vector CPU ms/search | 22–31 | 66–70 | 32–37 | 71–75 |
| Hybrid CPU ms/search | 38–42 | 104–112 | 51–54 | 118–123 |

CPU per search divides Server CPU time by completed searches. Four Shards probe and
score their own Segments. The higher CPU cost per search in these runs leaves one Shard
more headroom for search traffic on the same Server.

### Effect of `top_k`

In a separate `v0.0.1` sweep on one 10M Shard, BM25 sustained about 25 searches/s
through `top_k=1000`, with p99 rising from 8.2 to 30.8 ms. At 25 paced users,
vector and hybrid sustained about 25 searches/s through `top_k=200`. At 400,
the next tested value, both dropped to about 18 searches/s and p99 reached
1.47 seconds as searches queued. At five users, p99 at 400 was 80.3 ms for
vector and 87.5 ms for hybrid. [Full `top_k` benchmark and controls](benchmark-top-k.md)

## Recall against nprobe

The probe width `nprobe` sets the number of IVF lists searched. Recall@10 compares the
Server's results with the exact inner-product top 10 for all 3,903 dev queries. The two
1M columns use the prefixes from their respective benchmark datasets.
See the [vector search primer](../vector-search-primer.md).

| `nprobe` | 1M, session 3 | 1M, session 4 | 1 Shard, 10M | 1 Shard, 40M | 4 Shards, 10M | 4 Shards, 40M |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 0.940 | 0.9371 | 0.899 | 0.9138 | 0.899 | 0.9118 |
| 64 | 0.969 | 0.9658 | 0.936 | 0.9452 | 0.935 | 0.9426 |
| 128 (default) | 0.986 | 0.9831 | 0.961 | 0.9663 | 0.959 | 0.9635 |
| 256 | 0.994 | 0.9925 | 0.977 | 0.9799 | 0.976 | 0.9769 |
| 512 | 0.997 | 0.9964 | 0.987 | 0.9880 | 0.985 | 0.9843 |

The following vector runs use 100 users. Cells show p50 / p99 latency, with Server CPU
time per search in parentheses.

| `nprobe` | 1 Shard, 10M | 1 Shard, 40M | 4 Shards, 10M | 4 Shards, 40M |
| ---: | --- | --- | --- | --- |
| 32 | 4.3 / 6.0 ms (17 ms) | 5.9 / 9.2 ms (30.0 ms) | 5.0 / 7.3 ms (20 ms) | 6.6 / 10.5 ms (35.2 ms) |
| 64 | 4.7 / 6.0 ms (21 ms) | 7.3 / 12.6 ms (44.4 ms) | 5.5 / 8.4 ms (26 ms) | 8.2 / 13.6 ms (50.0 ms) |
| 128 (default) | 5.3 / 7.7 ms (27 ms) | 14.1 / 29.3 ms (70.0 ms) | 6.4 / 10.1 ms (35 ms) | 23.4 / 43.8 ms (78.4 ms) |
| 256 | 6.6 / 9.2 ms (42 ms) | 59.1 / 123.4 ms (132.4 ms) | 8.1 / 13.6 ms (53 ms) | 68.6 / 145.3 ms (143.1 ms) |
| 512 | 9.3 / 17.6 ms (66 ms) | 620 ms / 8.84 s (258.0 ms) | 12.8 / 22.7 ms (86 ms) | 820 ms / 11.91 s (271.7 ms) |

Increasing `nprobe` from 128 to 256 raised recall by about 1.6 percentage points at 10M
and 1.3–1.4 points at 40M. The 512-probe run at 40M served 56–60 searches/s at 100
users. Applications can set `vector.nprobe` per request up to `max_nprobe`.

## Deployment profiles

These tests run hybrid search on four Shards. Each profile starts with a cold page
cache. The Kubernetes profile caps the Server at 8 CPUs and 8 GiB, with a 2.25 GiB
engine budget, a 64 MiB block cache, and six searching cores. The 6 GiB profile caps
the Server at four CPUs and gives the engine a 4 GiB budget. The memory limit includes
the page cache.

Each cell gives successful searches per second and p50 / p99 latency.

| Profile | Hybrid users | 10M | 40M |
| --- | ---: | --- | --- |
| 64 GB host | 50 | 50/s, 8.9 / 16 ms | 49.9/s, 22.3 / 64.9 ms |
| 64 GB host | 100 | 100/s, 7.9 / 16 ms | 99.9/s, 34.2 / 108.6 ms |
| 64 GB host | 150 | 150/s, 9.7 / 20 ms | 115.4/s, 394 ms / 3.54 s |
| 64 GB host | 200 | 200/s, 13.6 / 31 ms | 112.3/s, 476 ms / 6.28 s |
| 8 GiB Kubernetes pod | 50 | 50/s, 12.6 / 25 ms | 43.6/s, 455 ms / 4.32 s |
| 8 GiB Kubernetes pod | 100 | 100/s, 11.1 / 27 ms | 44.7/s, 598 ms / 12.53 s |
| 8 GiB Kubernetes pod | 150 | 150/s, 16.0 / 38 ms | 43.7/s, 693 ms / 24.34 s |
| 8 GiB Kubernetes pod | 200 | 168/s, 88 ms / 4.2 s | 43.1/s, 756 ms / 25.71 s |
| 6 GiB host | 50 | 30/s, 79 ms / 9.1 s | 12.2/s, 387 ms / 27.31 s |
| 6 GiB host | 100 | 37/s, 104 ms / 16 s | 12.4/s, 413 ms / 41.54 s |
| 6 GiB host | 150 | 43/s, 106 ms / 24 s | 11.6/s, 412 ms / 53.41 s |
| 6 GiB host | 200 | 45/s, 105 ms / 28 s | 11.5/s, 415 ms / 63.46 s |

At 100 users in the 40M run, average disk reads were 17 MB/s on the 64 GB host,
125 MB/s on the Kubernetes profile, and 133 MB/s on the 6 GiB profile. Host I/O pressure
(PSI `some`) was 1.4%, 9.4%, and 15.3%, respectively. The 10M session also tested a
192 MiB block cache on the Kubernetes profile. It served 150/s at 150 users with a
44 ms p99, and 152/s at 200 users with a 6.1 s p99.

### CPU scaling with warm caches

The CPU scaling runs use the 16 GiB engine budget and set both `cpu.cores` and systemd
`CPUQuota` on the 16-vCPU Server. Searching cores are capped at three quarters of the
CPU quota. The sustained rate is the highest tested rate that roughly matched the
offered load. Some CPU quotas used different load levels in the two sessions.

| CPU quota | Shards | 10M sustained, p99 | 10M peak under overload | 40M sustained, p99 | 40M peak under overload |
|---:|---:|---|---:|---|---:|
| 4 | 1 | 125/s, 49 ms | 147/s | 47.9/s, 198.5 ms | 53.0/s |
| 4 | 4 | 100/s, 64 ms | ~90/s | 24.0/s, 202.7 ms | 44.3/s |
| 8 | 1 | 250/s, 62 ms | 254/s | 47.9/s, 49.4 ms | 89.3/s |
| 8 | 4 | 152/s, 36 ms | 185/s | 47.9/s, 98.5 ms | 78.1/s |
| 16 | 1 | 304/s, 30 ms | 354/s | 95.9/s, 92.2 ms | 130.3/s |
| 16 | 4 | 192/s, 27 ms | 266/s | 95.8/s, 193.7 ms | 114.0/s |

The 10M run at 250/s recorded three 429s. All 40M sustained points had zero 429s.
At 10M with 16 vCPUs and warm caches, the measured CPU costs support planning figures of
about 20 hybrid searches/s per vCPU for one Shard and 12/s per vCPU for four Shards.
The 40M CPU costs and the memory-capped results give separate sizing points for larger
Collections. The capped runs represent CPU quotas on this Server, so their rates can
differ from those on smaller machines.

## Ingest and search together

The four-Shard mixed run starts 100 hybrid users one minute into ingest and runs those
searches for eight minutes. Acknowledged documents grew from about 1M to 8M in the 10M run
and from about 3M to 7M in the 40M run. The mixed search measurements describe those
growing Collections. The settled comparison uses the full Collection at each size.

| Measure | 10M | 40M |
|---|---:|---:|
| Ingest alone | 16,377 docs/s | 23,643 docs/s |
| Ingest with concurrent search | 15,071 docs/s | 22,800 docs/s |
| Ingest rate change | −8.0% | −3.6% |
| Searchable after last acknowledgement with concurrent search | 12.8 s | 11.1 s |
| Hybrid search rate during ingest | 100/s | 97.8/s |
| Hybrid p50 / p99 during ingest | 16.0 / 49.3 ms | 19.4 / 82.3 ms |
| Hybrid p50 / p99 once settled | 8.0 / 16.1 ms | 24.2 / 80.0 ms |
| Search 429 responses during ingest | 0 | 673 |
| Unsuccessful searches during ingest | 0 | 0 |

Peak sampled indexing lag on the 40M mixed run was 141 seconds. In the 10M runs, the
largest peaks occurred early in ingest, when the oldest acknowledged writes waited
for the first searchable data. The throttle was already returning 429s during that
period.

## Where the CPU goes

`perf` sampled 60 seconds of hybrid search at 200 users. The 10M PQ/ADC share below
combines the list scan with the scan inlined into the rerank loop. The 40M report groups
symbols using `analyze.py`.

| Share of sampled Server CPU | 1 Shard, 10M | 1 Shard, 40M | 4 Shards, 10M | 4 Shards, 40M |
|---|---:|---:|---:|---:|
| Vector: PQ/ADC scan | 35.8% | 39.5% | 36.4% | 37.8% |
| Vector: nearest centroids and rerank dot products | 3.2% | 1.1% | 2.5% | 1.1% |
| Text: MaxScore scoring | 16.8% | 18.5% | 15.3% | 19.0% |
| Text: postings decode | 11.5% | 14.0% | 10.5% | 13.3% |
| Kernel read path | 5.9% | 4.2% | 6.8% | 4.8% |
| crc32c | 2.0% | 1.7% | 1.8% | 1.7% |
| Block directory and caches | 2.0% | 0.8% | 1.4% | 0.7% |
| malloc / free | 4.0% | 0.6% | 4.9% | 1.0% |
| Locks and scheduling | 1.5% | 0.2% | 1.2% | 0.3% |
| Symbols below the 0.2% listing threshold | 15.4% | 9.6% | 15.9% | 11.0% |

Vector list scans and text scoring and decoding account for most of the sampled CPU
time in both runs. The saturation data used for sizing comes from the unprofiled sweeps.

## Benchmark setup and coverage

| | Session 3 | Session 4 |
|---|---|---|
| Code | `b2f3a62`, November 2026 | `cffc70b`, December 2026 |
| Dataset | 9,966,682 MS MARCO v2 passages | 40,000,000 passages from a new nested sample |
| 1M smoke dataset | First 1M passages of the session 3 set | First 1M passages of the session 4 set |
| Local disk | 232 GB reported for the Server disk | 480 GiB provisioned for the Server disk |

Both sessions used a 16-vCPU Xeon Platinum 8358 Server with 64 GB RAM, Ubuntu 24.04,
Linux 6.8, and a 4-vCPU client on the same private network. The main profile uses
`config/thoth-server-16g.yaml` with a 16 GiB engine budget, four indexing cores,
and 12 searching cores. The 40M Collections exceed Server RAM. Each full dataset is
loaded into both a one-Shard and a four-Shard Collection, and the search tests target
one Collection at a time.

Documents use passage text and a 1,024-dimensional unit-normalized vector from
`mxbai-embed-large-v1`. The corpus-size sweeps use random MS MARCO dev queries
with `top_k=10`.
Each search level has 20 seconds of warmup followed by 90 seconds of measurement.
The API ingest runs also include a mixed search test with a filtered component.
The load sweeps cover BM25, vector, and hybrid search. The recall measurement is
agreement with exact vector search. For retrieval-quality measures such as MRR and
nDCG, see the [API benchmark guide](benchmark-msmarco-api.md).

Each arm ran once, and the two sessions use different document samples. Small
differences can reflect the sample or host. The 40M session completed all 33 steps,
and the copied results matched the 440-file manifest. For how to reproduce the runs,
see the [40M benchmark runbook](benchmark-runbook-40m.md) and
[Workload sensitivities](workload-sensitivities.md).

## A cluster of 4 Nodes

v0.0.2 (`8f1cae5`) was measured on four Nodes, each a DigitalOcean droplet with 4 dedicated
vCPUs, 16 GB of RAM and local SSD, and a 4-vCPU client, all on one private network (round
trip 0.22–0.31 ms). The Collection holds the first 4M passages of the session 4 set in four
Shards. Every Node runs 4 searches at a time (`engine.cpu.max_searching_cores: 4`) and admits
64 (`server.max_searches_in_flight`).

- **Searches.** Spread one Shard per Node, the Collection served 2.25–3.5 times the searches
  per second of the same Collection on one Node, at half its p99 latency or less, with the
  same recall.
- **Ingest.** With clients connected to every Node, four Nodes ingested 3.0 times as fast as
  one. Sent through one Node, they ingested 2.0 times as fast: that Node's CPU routes every
  batch.
- **No high availability yet.** Each Shard has one copy: while a Node is down, its Shards
  answer 503 (`docs/operations/kubernetes.md`, "A cluster of several Nodes").

### Searches across Nodes

The search comparison uses one ingest. The Collection is loaded and measured on one Node
holding all four Shards. Then three Nodes join, Shards 2–4 move to them, one per Node, and
the same Segments and Codebook are measured again. Each Move copied 2.83 GiB in 47 seconds,
at the default pace of 64 MiB/s. Searches go to Node 1 in the one-Node setup, and to every
Node in turn when spread.

Saturation is the most searches per second answered by a 30-second run whose p99 stayed
under 100 ms with no search refused. The sweep rises 1.4 times per run, then narrows the
gap between the last rate that held and the first that broke to 5%. The p99 columns come
from 60-second runs at a fixed 100 searches/s.

| Search | 1 Node, searches/s | 4 Nodes, searches/s | 4 Nodes / 1 Node | p99 at 100/s, 1 Node | p99 at 100/s, 4 Nodes |
|---|---:|---:|---:|---:|---:|
| BM25 | 537 | 1,210 | 2.25 | 11.6 ms | 5.2 ms |
| Vector | 168 | 590 | 3.52 | 18.7 ms | 6.6 ms |
| Hybrid | 125 | 422 | 3.38 | 34.9 ms | 10.7 ms |

Recall@10 was 0.9741 in both setups, over 3,903 dev queries. Spread over four Nodes, each
search's Shard work runs on four hosts at once, so p99 was 0.31–0.57 of one Node's at 20,
50 and 100 searches/s. Each Node a search reaches adds Server CPU: about 1.5 ms for BM25
and 0.7–1.2 ms for vector and hybrid search. That is a large share of a 6.5 ms BM25 search
and a small one of a 22–27 ms vector or hybrid search, so BM25 gains least from spreading.
The CPU per search measured in each setup predicts all three ratios within 5%.

One of the four droplets had a different CPU (Xeon Platinum 8358, the others Gold 6548N)
and used the most CPU per search; the one-Node setup ran on a 6548N. Past saturation, the
spread setup answered about half its ceiling, for example 203 hybrid searches/s with 538/s
sent, where one Node kept answering at its own. This is a known issue in v0.0.2: keep a
cluster's search load under its ceiling. The cause was that a Node at its search cap
refused the part of a search another Node sent it, and the whole search was answered 429,
throwing away the work the other Nodes had done. After v0.0.2, only the Node a search is
sent to refuses it; a Node at its cap makes that part wait instead. Measured again past the
ceiling on one 12-core host (4 Nodes of 2 cores each, the first 1M documents in 4 Shards,
the load generator on the other 4 cores), v0.0.2's spread setup answered 43–58% of its
ceiling (BM25: 730–988 searches/s against 1,689/s; hybrid: 181–200/s against 399/s), and
the changed Server kept answering at its ceiling (BM25: 1,712–1,728/s with up to 2,321/s
sent; hybrid: 434–435/s with up to 458/s sent), as one Node does.

### Ingest across Nodes

For these runs the four Nodes form one cluster before the Collection is created, so its
four Shards are placed one per Node from the start. Clients send batches of 100 documents
in a closed loop. The one-Node runs hold all four Shards on one Node. The balancer is
HAProxy in TCP mode on the client, sending each new connection to the next Node, as a
Kubernetes Service spreads connections.

| Setup | Clients | Docs/s | 4 Nodes / 1 Node | Batch p50 / p99 | 429 retries | Server cores per Node |
|---|---:|---:|---:|---|---:|---|
| 1 Node | 8 | 13,034 | | 25 / 369 ms | 29 | not sampled |
| 1 Node | 16 | 13,314 | | 36 / 815 ms | 177 | 3.4 |
| 4 Nodes, all through Node 1 | 8 | 26,921 | 2.02 | 28 / 86 ms | 0 | 3.7 on Node 1, 1.6–2.2 on the others |
| 4 Nodes, through the balancer | 8 | 31,696 | 2.38 | 22 / 100 ms | 0 | 2.7–3.4 |
| 4 Nodes, through the balancer | 16 | 40,003 | 3.00 | 30 / 255 ms | 8 | 2.7–3.5 |

The ratios compare with one Node at 16 clients. One Node's ingest is held back by its
backpressure on indexing lag: at 16 clients it answered 177 batches with 429 and stayed at
the rate it held with 8. Through one Node, that Node spends its CPU taking every batch and
forwarding the other Shards' parts. With 8 clients through the balancer, the clients are
the bound: 8 batches in flight at about 22 ms each. Each run's documents were searchable 7
to 14 seconds after the last acknowledgement, and recall@10 was 0.972–0.978 (each run
trains its own Codebook).

The client, a DigitalOcean CPU-Optimized droplet with 4 vCPUs and 8 GB, used at most 0.8 of
a core. The searches ran `thoth-bench/scripts/spread-bar/run.sh`, whose README ("Droplets")
gives the steps. Each step ran once.

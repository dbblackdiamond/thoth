# Search latency by `top_k` at 10M documents

With 25 paced users on a 16-vCPU Server running thoth `v0.0.1`, BM25 sustained
about 25 searches/s through `top_k=1000`. Vector and hybrid sustained the same
rate through `top_k=200` and showed substantial queueing at 400, the next tested
value. At five searches/s, vector and hybrid p99 stayed below 90 ms at `top_k=400`.

## Setup

| Setting | Value |
| --- | --- |
| Release | `v0.0.1` (`24c7c2f`) |
| Server | DigitalOcean, 16 vCPUs on an Intel Xeon Platinum 8358, 64 GB RAM, 232 GiB root filesystem |
| Load generator | Separate 4-vCPU DigitalOcean droplet over a private network |
| Server profile | `config/thoth-server-16g.yaml` from the release, 16 GiB engine budget, four indexing cores, 12 searching cores |
| Collection | One Shard, 9,966,682 MS MARCO v2 passages with 1,024-dimensional embeddings |
| Queries | 3,903 MS MARCO dev queries sampled with seed 42 |
| Pacing | One search in flight per user, with at least one second between sends |
| Measurement | 20 seconds of warmup and 90 seconds of measurement per run |

Search ran after all documents were indexed. The 25-user sweeps shared one
Server process and its warm OS page cache. The five-user checks reused the
Collection after a Server restart that retained the OS page cache. Each
setting ran once. Across 49 measured runs, 84,378 searches
completed with zero HTTP 429 responses, failures, or incomplete results.
For the corpus and the earlier hardware and corpus-size sweeps, see the
[MS MARCO API set](droplet-baseline.md#8-the-ms-marco-api-set-from-spaces)
and [performance benchmarking](performance.md).

## Default requests at 25 users

The Server returns the full result set up to `top_k`. Vector and hybrid
use the default probe width, which grows with `top_k`. Each cell reports
successful searches per second and end-to-end p50 / p99 latency.

| `top_k` | BM25 | Vector | Hybrid |
| ---: | --- | --- | --- |
| 10 | 25.0/s, 2.4 / 8.2 ms | 25.0/s, 5.3 / 6.2 ms | 25.0/s, 5.6 / 10.2 ms |
| 20 | 25.0/s, 2.8 / 8.9 ms | 25.0/s, 8.2 / 9.6 ms | 25.0/s, 8.7 / 13.3 ms |
| 50 | 25.0/s, 3.4 / 10.1 ms | 25.0/s, 14.2 / 16.4 ms | 25.0/s, 14.9 / 19.9 ms |
| 100 | 25.0/s, 4.7 / 12.2 ms | 25.0/s, 22.9 / 26.3 ms | 25.0/s, 23.5 / 29.7 ms |
| 200 | 25.0/s, 6.7 / 15.2 ms | 25.0/s, 40.9 / 47.7 ms | 25.0/s, 42.7 / 51.0 ms |
| 400 | 25.0/s, 10.4 / 19.3 ms | 17.7/s, 1,390.3 / 1,467.7 ms | 17.7/s, 1,396.7 / 1,466.9 ms |
| 600 | 25.0/s, 13.5 / 22.7 ms | 11.9/s, 2,059.0 / 2,153.6 ms | 11.8/s, 2,071.8 / 2,193.0 ms |
| 800 | 25.0/s, 17.0 / 26.6 ms | 9.0/s, 2,693.3 / 2,811.8 ms | 9.0/s, 2,702.9 / 2,812.2 ms |
| 1000 | 25.0/s, 20.4 / 30.8 ms | 7.1/s, 3,428.9 / 3,555.2 ms | 7.1/s, 3,411.4 / 3,586.3 ms |

BM25 decoded about 2,840 postings blocks per search at `top_k=10` and 6,905 at
1,000. Server CPU time rose from about 16 to 120 ms per search.

## Vector search with fixed probe width

The default vector probe width starts at 128 lists and grows to 512 by
`top_k=1000`. This sweep set `vector.nprobe=128` on each request to measure
the effect of a larger result window at the same probe width. It used the
same 25 paced users and returned the full result set.

| `top_k` | Vector (`nprobe=128`) |
| ---: | --- |
| 10 | 25.0/s, 5.3 / 5.9 ms |
| 20 | 25.0/s, 8.0 / 9.1 ms |
| 50 | 25.0/s, 13.6 / 15.7 ms |
| 100 | 25.0/s, 22.0 / 24.7 ms |
| 200 | 25.0/s, 39.5 / 45.8 ms |
| 400 | 18.1/s, 1,362.6 / 1,418.6 ms |
| 600 | 12.0/s, 2,039.7 / 2,129.5 ms |
| 800 | 9.1/s, 2,667.3 / 2,775.4 ms |
| 1000 | 7.3/s, 3,316.4 / 3,431.5 ms |

At `top_k=1000`, fixing the probe width cut the number of scored vector
codes from about 2.51 million to 0.67 million per search. Both settings
reranked about 32,000 candidates. Vector p99 changed from 3.56 to 3.43 seconds
and throughput from 7.1 to 7.3 searches/s.

## Returning the first 10 hits

Setting `page_size=10` makes the Server rank the same `top_k` window and
fetch only the first page. The 25-user comparisons kept the default probe
width. The release Server handled pagination, and the load generator was
extended to send `page_size`. Each search measured one page.
See the [search API](../design/api-layer-design.md#67-search).

| `top_k` | BM25 | Vector | Hybrid |
| ---: | --- | --- | --- |
| 100 | 25.0/s, 3.5 / 10.8 ms | 25.0/s, 21.8 / 24.9 ms | 25.0/s, 22.5 / 28.9 ms |
| 400 | 25.0/s, 6.1 / 15.4 ms | 18.4/s, 1,341.8 / 1,400.8 ms | 18.4/s, 1,341.6 / 1,394.6 ms |
| 1000 | 25.0/s, 11.0 / 21.2 ms | 7.5/s, 3,245.6 / 3,390.5 ms | 7.5/s, 3,232.9 / 3,374.1 ms |

At `top_k=1000`, returning 10 hits reduced BM25 median latency from 20.4 to
11.0 ms and p99 from 30.8 to 21.2 ms. Vector and hybrid p99 remained close
to 3.4 seconds with the smaller response.

## Vector and hybrid at five users

These four runs used the default requests and returned the full result set.

| `top_k` | Vector | Hybrid |
| ---: | --- | --- |
| 400 | 5.0/s, 72.3 / 80.3 ms | 5.0/s, 77.5 / 87.5 ms |
| 1000 | 5.0/s, 164.2 / 185.7 ms | 5.0/s, 179.9 / 204.8 ms |

At `top_k=400` with 25 users, vector and hybrid occupied all 12 engine search
slots and averaged about 0.68 seconds waiting per slot acquisition. The Server
used about 4.7–5.1 CPU cores, with negligible physical disk reads. At five
users, slot waits were negligible. Both modes reranked about 12,800 candidates
per search at either load.

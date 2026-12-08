# Engine Scaling Investigations

In the warmed 40M BM25 and vector sweeps at 400 users, Thoth used about 15 of 16 CPU
cores while the disk was busy less than 1% of the time. The first experiments target
CPU work per query. The memory-capped hybrid runs provide a separate reason to measure
which working sets drive disk reads. Start with the 40M corpus, then use the 80M run to
check how improvements carry over as the Collection grows. [Performance results](performance.md),
[Sizing benchmark plan](benchmark-sizing-plan.md)

## Vector probing at matched recall

At 40M, the default `nprobe=128` scored about 2.7 million compressed vector codes per
query and reranked about 320 candidates. On one Shard at 100 users, probing 64 lists
used 44.4 ms of CPU per search and reached 0.9452 recall@10. Probing 128 used 70.0 ms
and reached 0.9663. That gap gives a baseline for measuring whether some queries can
use a narrower probe while retaining the same quality overall. [Vector results](performance.md#vector-search),
[Recall and probe measurements](performance.md#recall-against-nprobe)

1. **Adaptive probing.** Start with a narrow probe and widen it for queries whose
   centroid distances or candidate scores suggest more work is needed. Reuse already
   scored candidates when widening. Tune the rule on a subset of queries and measure
   recall on held-out queries, including filtered searches with exact ground truth.
   Keep `top_k` and the rerank budget fixed for the initial comparison.
2. **Larger IVF codebook.** Compare 2,048 and 4,096 lists using `vector.max_ivf_lists`.
   Sweep `nprobe` for each codebook to compare at matched recall. The earlier 10M
   Cohere experiment favored 2,048 lists at equal recall and scan count, so measure
   whether the larger codebook cuts the work on MS MARCO at 40M. Record training time,
   Segment rebuild cost, and settled disk usage alongside search results. [Vector configuration](../operations/configuration.md#12-vector-the-ivfpq-vector-index),
   [IVF design and measurements](../adr/0011-prototype-bounded-ivf-and-diskann-then-integrate-one.md)

Use the fixed-width 128-probe run as the recall reference. Compare recall@10 across
queries, codes scored per query, CPU time per search, and p99 at the same offered
load. The goal is to reduce search work while preserving recall, including for
queries that need a wider probe.

## BM25 postings decoding

At 200 users, the 40M BM25 runs decoded about 8,000–9,800 postings blocks per search.
Disk reads averaged about 0.6 MB/s. The engine already uses impact tiers and MaxScore
to prune candidates. Earlier experiments with tighter block bounds changed the
decoded fraction only slightly. This makes the cost of decoding the blocks that
remain a candidate for optimization. [40M BM25 results](performance.md#bm25),
[Impact tiers and MaxScore](../adr/0014-impact-tiered-postings-scored-by-maxscore.md)

Prototype SIMD decoding for the existing variable-byte postings format. Keep the
block layout and validation checks, and compare the decoder on real postings blocks
before running the full 40M search sweep. Profile decoding and the MaxScore scoring
loop so the end-to-end result shows where CPU time changed. Include typical queries
and queries with many common terms, where decoding and scoring can dominate the
tail. [Vectorized VByte Decoding](https://arxiv.org/abs/1503.07387)

Compare CPU time per search, decoded blocks per search, and p99 at matched load.
Check that BM25 scores and result order, including ties, agree with the current engine.

## Cache allocation under memory limits

At 100 hybrid users on 40M, the 8 GiB Kubernetes profile averaged 125 MB/s of disk
reads and served 44.7 searches/s with a 12.53 s p99. The 64 GB profile averaged
17 MB/s and served 99.9 searches/s with a 108.6 ms p99. The profiles also use different
CPU limits. Compare cache settings within the same profile to isolate their effect.
[Deployment profile results](performance.md#deployment-profiles)

Use the engine's per-kind read counters to attribute bytes to postings, IVF lists,
and rerank Pack data. Record physical disk reads and I/O pressure alongside them.
Within a fixed CPU and memory limit, vary the split between resident ANN lists,
the engine's block cache, and memory left for the OS page cache. Select allocations
to test based on which reads account for the most I/O. [Memory configuration](../operations/configuration.md),
[Search and page cache measurements](workload-sensitivities.md#memory-page-cache-and-the-drive-behind-it)

Compare cold and warm runs at the same offered loads. Look for lower physical reads
and p99, with sustained throughput and recall at least as high as the baseline.

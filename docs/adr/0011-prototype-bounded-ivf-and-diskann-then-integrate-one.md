---
status: accepted
---
# Prototype three vector indexes behind one seam, decide by a written rule, integrate only the winner

On one Shard vector p99 grows linearly with N: 0.06 s at 2M and ~1.0 s at 10M on plexsrv, with SQ8 lists, 256 lists, nprobe 24 (thoth-ng-3a1, 0n2). plexsrv is an i7-8086K with 12 threads, 31 GB of RAM and one NVMe. PQ codes (ADR-0012) cut the work per code ~30x: 13–15 ns against 400–470 ns. The work stays linear, though: a query scores ~10% of all codes, ~10M at 100M. Growing nlist with N under global retrains costs ~95 core-hours at 100M, which does not fit settling within 1 h (0n2, 7oh, i3p). The owner accepts a stated RAM requirement per 100M docs in exchange for a bounded p99. He wants the candidates built and measured on our hardware, not chosen on paper.

## The three candidates

**C. IVF capped at 2,048 lists by default, with PQ codes (baseline).** This is 0n2's rule C: retrain when the Shard quadruples (1,024 lists at 1M, 2,048 at 4M), then stop at the cap, a parameter (default 2,048; 4,096 originally). Each rebuild probes the previous Codebook until it is done (8jg). Assignment goes through centroid groups (ADR-0010), and the codes are PQ (ADR-0012). A query's lists are scored on several searching cores. C needs no lineage, splits or format change. It is still linear in N, but by the owner's new criterion (an absolute p99 at a stated RAM size) linear is acceptable as long as the constant fits.

*Amended 2026-11-06 (owner):* the cap went from 4,096 to a parameter defaulting to 2,048. On the 10M Cohere slice (`ivf_recall`, PQ64, rerank 12, in memory), from 1,024 lists up recall@10 depends on the share of codes scanned, not on the list count: 2,048 and 4,096 lists both give 0.963 at ~685k codes per query, but 2,048 has the lower one-search p99 (12.6 against 17.6 ms) and trains in under half the time (5.6 against 14.7 s). The estimates below were made for 4,096 lists and are kept as written.

*Amended 2026-11-07 (thoth-ng-7ze):* stored vectors are f16 (ADR-0013 item 2), so each rerank frame read carries 2 bytes per value instead of the 4 the estimates below assume: about half the rerank bytes per query. The estimates are kept as written.

**A. IVF with bounded lists and local splits, after SPANN/SPFresh.** SPANN (Chen et al., NeurIPS 2021) keeps centroids and a navigation graph over them (SPTAG) in RAM, and its postings on SSD. Postings are tiny: centroids are 10–16% of the points, and a posting holds at most 12 KB of byte vectors or 48 KB of float vectors, ~100 vectors at 96–128 dims (§4.2). A boundary vector is copied into up to 8 postings (closure assignment, ε1 = 10, with an RNG rule). That is ~20% more vectors in the distributed setting (§4.3.1). A query probes only the postings within (1+ε2) of the nearest centroid. SPFresh (Xu et al., SOSP 2023) maintains this in place with LIRE: an oversized posting splits, an undersized one merges, and only vectors near the split are reassigned. 0.4% of inserts trigger a rebalance, which evaluates ~5,094 vectors and moves ~79 (§5.2.2). For 1B vectors there are only 0.1B postings (§4.3). Deletes are a 1 B/vector version map. On the 100M SPACEV update workload, SPFresh's P99.9 is 2.41x lower than DiskANN's on average, in the paper's 10 GB, 2-core setting (§1, §5.2.2). At 1B, probing the nearest 64 postings, its recall is above 0.862 on the uniform workload and 0.807 on the skewed one (§5.3.2).

**A as sketched here is not SPANN.** At ~1,000 entries per list it has ~100x fewer centroids than SPANN (10–16%) or SPFresh (~10%), so their latencies and probe counts do not transfer. The prototype sweeps two sizes:
- **A1**, ~1,000 entries per list. ~100k centroids sit in a small tree, and all codes are resident.
- **A2**, sized like SPANN: ~10% of points as centroids, ~10–100 entries per posting. ~10M SQ8 centroids sit in RAM behind an in-memory graph, and postings live on SSD. That centroid graph is itself a Vamana-like build over 10% of the points, so A2 inherits a tenth of B's build cost.

**B. DiskANN / FreshDiskANN.** DiskANN (Subramanya et al., NeurIPS 2019) builds a Vamana graph (R 64–128, L 75–125, α 1.2–2) on SSD, keeps PQ codes in RAM (32 B/point at 1B), and searches with a beam of W = 2–8 sector reads per round trip. On SIFT1B it serves >5,000 queries/s at <3 ms mean latency and 95%+ 1-recall@1, on 16 cores and 64 GB. The 64 GB build of 1B points took ~5 days on 16 cores (40 overlapping partitions, each point in 2). In memory on 960-dim GIST1M, Vamana beat HNSW and NSG (§4.1). FreshDiskANN (Singh et al., arXiv 2105.09613) adds an in-memory TempIndex for inserts, a DeleteList filtered at search, and a StreamingMerge: two sequential passes over the SSD graph, plus ~100 random 4 KB reads per inserted point. Merging 30M inserts into 800M took ~8,400 s on 40 threads, and ~16,277 s with 30M deletes too. Search ran ~5 ms mean, ~15 ms during a merge, with spikes to 40 ms.

**In thoth, B stores adjacency only.** DiskANN's nodes carry the full vector beside the edges, so the beam reranks for free. At 1024 dims that is 8 KiB per node, ~800 GB at 100M. That exceeds plexsrv's disk and would undo ADR-0009. Instead, a node holds R = 64 edges of 4-byte Shard-local ids (256 B), and an 8 B/node table maps ids to DocKeys. Navigation uses PQ alone, and rerank reads the Packs like every other design.

All four papers measure 96–128 dims. Everything below at 1024 dims is extrapolated and marked as such.

## Against thoth's model

**Segments and merges.** Indexes are immutable per Segment (R3, R4), published through the manifest, and rolled back by Seq range (R8, V6). `plan_merge` merges `merge_fan_in` (8) adjacent same-tier Segments only if their Rowsets fit `MAX_ROWSET_DOC_KEYS` (64Mi). Tiers grow ~44k → 350k → 2.8M → 22M docs, and eight 22M Segments exceed the cap. **So at 100M the ~4 top-tier Segments, which hold most of the data, never merge again.** They keep their dead revisions (R1) and their lists as built (thoth-ng-ds2.28).
- *C* is unaffected. Its retrains end at 16M, before the top tier exists.
- *A* cannot rely on merges to fold split lineage back, because the top tier is never merged. Today a stale list (R7) is rebuilt from the Packs, ~110 GB per top-tier Segment. A instead **re-lists a Segment from its own codes**. PQ codes encode the raw vector (ADR-0012), so a re-list decodes each code and picks among the retired parent's children, reading and writing ~68 B/entry: ~1.5 GB and ~45 core-s per 22M Segment, and no Pack reads. A Segment is re-listed once its lineage doubles its probed bytes, about twice per top-tier Segment between 25M and 100M. The same step would let C's retrains re-list instead of rebuilding, if the PQ codebook is kept across coarse retrains. How often decoded-code assignment picks a different list than raw vectors would is unmeasured; the prototype measures it. A Shard-global mutable index (true SPFresh) is rejected: it is mutable state outside the manifest's immutable generations.
- *B* per Segment means each doc is built into a graph ~4 times (once per tier). B as one graph per Shard is mutable state outside the manifest. It needs its own WAL or a log replay past a checkpoint, and an R8 rollback means a full rebuild. That amends core principles 4 and 9.

**Visibility and Delete jobs.** All three filter dead candidates through `SearchView::is_current` (VG6). SPFresh's version map and FreshDiskANN's DeleteList are the same idea. The soak rewrites one Batch in four, a third of them as deletes, plus a Delete job every 50 Batches: **~27% of the corpus churns during ingest**. In v9h, merges dropped 20–40% of the entries. Top-tier Segments never drop theirs, so resident codes carry ~1.3x the live docs. For B, dead nodes keep routing until a consolidation, and recall drifts in the meantime.

**Filtered search.** V7 forbids filtering after ranking. The filter applies before scoring, and the probe widens. IVF lists do this natively. A graph walk under a selective filter loses connectivity, so B needs filter-aware traversal or V7's exact path.

**PK directory.** No design touches it.

**Pools and invariants.** Resident codes need a `memory.ann_resident_bytes` pool that grows with N. Budgets stay enforced (principle 8), but the latency target then requires a budget ∝ N. Spilling to SSD when codes exceed the budget is unmeasured for every design. A splits per Shard, so its Codebooks become per Shard, which contradicts V1 ("Codebooks belong to the Collection") and ds2.33.

**Ingest critical path.** Today each vector costs ~25 µs of assign plus 19 µs of PQ encode on the Segment reader thread, and IVF assign was already 51% of that thread's CPU (vef). Settle already misses 1 h at 100M (i3p).
- C: 116 + 19 µs per vector (4,096 grouped lists).
- A1: ~60 µs of tree assign plus 19 µs of encode.
- B: milliseconds per insert.

None of these fits on the reader thread at 10.8k docs/s, which leaves 93 µs/doc for everything. Vector work moves to its own threads (R5 `thread_rank`), and the rule counts work per thread as well as in total.

## Estimates at 100M × 1024 dims (extrapolated, before measurement)

| | C: 4,096 lists + PQ | A1: bounded lists ~1,000 | B: Vamana, adjacency on SSD |
|---|---|---|---|
| Resident RAM per 100M, dead included (×1.3) | codes 8.8 GB, centroids 4 MiB | codes 8.8 GB (13 GB with replication at 1.5), centroids 0.1 GB | PQ 8.3 GB, id map 1 GB, TempIndex ~3 GB (2M × 1.4 KB), node cache 0.5 GB: ~13 GB |
| Build and upkeep CPU | ~4 core-h: 0n2's C 3.6 + encode 0.5 | ~3–4 core-h + re-lists ~0.1 | Per insert: papers give 2.4–11 ms at 96–128 dims; ×4–10 for 1024 dims gives 10–110 ms in f32, ~3–35 ms with 8-bit distances. Global ~2 inserts per doc: 170–6,000 core-h; per Segment ~4: 330–12,000 core-h |
| Per vector, one thread | 135 µs | ~80 µs | ms |
| Index I/O over ingest | ~30 GB of lists + ~105 GB of retrain Pack reads before 16M (~1.4 GB if re-listed) | ~30 GB of lists + ~12 GB of re-lists | Graph 33 GB; each merge reads it twice and writes it; insert phase ~400 KB of reads per doc (~40 TB) |
| Disk footprint | 8.8 GB | 9–13 GB | 33 GB + 1 GB |
| Per query | 0.7–1.2M codes (77 MB) at 13–15 ns: 9–18 ms on one core, 2–5 ms over 6. No list reads if resident | 110–220k codes (0n2: ~85k at 4M with ~1,000 per list, ~N^0.3): 2–3 ms. No list reads | 25–40 round trips of 4 × 4 KiB at the measured ~0.3 ms read latency: 8–15 ms; PQ distances ~0.1 ms |
| Rerank (shared by all) | 120 Puts (rerank factor 12). Today: serial reads of whole 64–256 KiB blocks, 8–30 MB per query (es5) | same | same |
| Recall risk at 1024 dims | Codes scanned grow ~N^0.66 at fixed nlist; PQ on isotropic noise (ovf) | Lineage and re-list drift; PQ (ovf) | PQ-only navigation (64:1 against f32) misleads the beam; drift under deletes; filters |

Read latency under ingest is lower than the first draft assumed. In v9h's iostat, at util above 90%, reads averaged 0.27 ms (p50 of 1 s intervals), 0.35 ms (p90) and 0.97 ms (p99) at ~11k reads/s. Writes wait ~8.5 ms. NVMe at 98% util is not saturated for reads. Interval averages hide per-I/O tails, so B's p99 is likely tens of ms, not hundreds.

The papers' build costs put B 1–2 orders of magnitude over the CPU budget below, unless a 1024-dim insert costs ≤ ~0.3 ms. A short spike measures that before B is built in full. C looks sufficient at 100M if its codes are resident, its probes run in parallel and rerank is fixed. A is then the path past ~100M, where C's linear work outgrows the budget.

## Decision

1. **Fix rerank first (thoth-ng-es5).** Read only a candidate's frame, all in parallel. Otherwise every design's p99 is mostly 120 serial block reads, and the comparison measures rerank instead of the index.
2. **One seam, three prototypes, in thoth-bench** (`thoth-bench/src/ann/`), not in the engine. The seam is an `AnnIndex` trait with these operations:
   - `build`, `insert`, `delete`;
   - `search(query, k, filter, is_live)`, returning candidates;
   - counters: codes scored, distances, SSD reads and bytes, CPU per query, build CPU per thread and in total, bytes read and written, resident and disk bytes.

   It sits over the shared pieces: ADR-0012's PQ codes, the engine's Codebook and k-means, one rerank through es5's read path, and `is_live` standing in for `SearchView::is_current`. The prototypes are C, A (A1 and A2), and B (Vamana with PQ navigation and adjacency-only nodes, FreshDiskANN's TempIndex, DeleteList and StreamingMerge). B first gets the **Vamana insert spike**: if a 1024-dim insert costs more than 10x the per-doc CPU budget below, B stops there.
3. **Data.** The soak's vectors, plus a real 1024-dim embedding set: Cohere's Wikipedia 2023-11 `embed-multilingual-v3`, ~41M English rows (~247M in all languages); confirm the dimensions and licence. Each runs in seed order and in a drifting, topic-clustered insert order. The soak's vectors flatter PQ and graphs: each 16-dim PQ subspace sees the whole 16-dim latent space (ovf).
4. **Runs.**
   - **Sizes and queries:** 1M, 2M, 4M, 10M and 20M on plexsrv; 1,000+ queries per point, so recall@10's standard error is ~0.003.
   - **Recall target:** parameters are tuned at each size to recall@10 0.97, because recall at fixed parameters rises with N (v9h: 0.911 at 1M, 0.959 at 4M).
   - **What is extrapolated:** the work counters, not p99, fitted over at least four sizes with residuals reported. They become a p99 through unit costs measured under load.
   - **Load:** a generator replays the soak's I/O and CPU (v9h: ~11k reads/s, ~34k gets/s, the device write rate, the indexing cores' CPU).
   - **Cold reads:** rerank and node reads use O_DIRECT (`F_NOCACHE` on macOS), so the page cache does not hide misses.
   - **100M:** the leading design runs at 100M on the laptop host, which has 918 GB free. The 10M footprint is ~78 GB with PQ, so 100M does not fit plexsrv's 258 GB free.
   - **Churn:** the soak's ~27% (rewrites, deletes, Delete jobs).
5. **Integrate only the winner.** This ADR is then amended to accepted with the measured table.

**Decision rule (thoth-ng-3no, signed off by the owner 2026-11-05).** The thresholds come from requirements, not from the designs' estimates:
- **Recall:** recall@10 ≥ 0.95 (ADR-0001) at every measured size, on both datasets, after the soak's churn and under filters of 1% and 10% selectivity applied per V7.
- **p99 (owner's limit):** vector clause p99 ≤ 300 ms at 100M under the replayed load, from extrapolated counters × measured unit costs, confirmed by the 100M run of the leading design.
- **RAM (owner's limit):** resident ≤ 16 GiB per 100M docs, dead revisions included. That is half of plexsrv's 31 GB, leaving the rest for the engine's pools (a 4 GiB gate budget), the OS and the page cache.
- **Total CPU:** vector build and upkeep ≤ 600 µs per doc, ~17 core-hours per 100M. Settle must stay within 1 h (i3p), so derived work has to keep pace with ingest. At a floor rate of 5k docs/s (half of today's; 100M then ingests in 5.6 h), 6 indexing cores give 1.2 ms per doc, and vectors get half of it. Work left after ingest ends ≤ 6 core-hours (1 h × 6 cores).
- **One thread:** ≤ 200 µs of vector work per doc on any one build thread, what one thread affords at 5k docs/s.
- **Disk:** index writes plus extra reads ≤ 2.4 KB per doc, 10% of what the device writes per doc today. Disk footprint ≤ 1 KB per doc.
- **Throughput:** reported, not judged (owner): vector queries/s per Shard within the p99 limit on 6 searching cores, and CPU per query.
- **Invariants:** no core principle amended. A design that needs a Shard-global mutable index is eligible only if the owner accepts that amendment before the runs.

The cheapest eligible design to integrate wins: C, then A, then B. A costlier one wins only if its p99 at 100M is at most half the cheaper one's, or if it alone passes recall on the real dataset. If none is eligible, the results go back to the owner with the requirement each one missed.

**Integrating every candidate before choosing is not worth it.** Estimates, in units the size of 8jg (about one engine change with its crash tests):
- C is ~2–3 units: the retrain rule, the resident codes pool, parallel probes.
- A is ~6–8: a stored centroid tree, Codebook deltas with lineage and consolidation, splits in the derived worker, re-list from codes, resident codes, sparse lists files and `MAX_IVF_LISTS` above 65,536, replication and pruning.
- B is ~10–14: a graph format, a Shard-global index with its own recovery and rollback (a principle amendment), StreamingMerge under the ingest throttle, delete consolidation, filtered traversal.
- The harness, the spike and three prototypes are ~6–7 units together.

Integrating all three costs ~20–25 units against ~8–21 for prototypes plus one integration. What integration alone would reveal, contention with the engine's own I/O and merges, is what the replayed load and the top-tier model approximate.

## Measured: C to 20M on plexsrv (thoth-ng-4x8, 2026-11-08)

**Accepted by the owner on 2026-11-08: C is the winner and is integrated; A and B are not built.** The p99 clause is read as the design runs it: a query's codes scored over up to 6 searchers, the time the caller waits (reservation 1). The 100M run on GCP (thoth-ng-6ui) remains a confirmation, not a precondition. C was run alone. A was not run: C passes every clause read as the design runs it (codes over 6 searchers, rerank 16), and A runs only if C fails. Read as the harness's literal one-core sum, C fails the p99 clause on the real set (reservation 1), and then the results go back to the owner before A is built.

**What ran.** The `thoth-bench` `ann` example with `INDEX=c` (grouped IVF, PQ64, lists by the schedule: 1,024 at 1M and 2M, 2,048 from 4M) on plexsrv (i7-8086K, 6 cores / 12 threads, 31 GB, NVMe). Sizes 1M, 2M, 4M, 10M and 20M documents. The soak's vectors and the real Cohere wiki v3 vectors (1024 dims, rows 0..24M of the 100M slice, copied to local disk), each in random and in drifting order. The soak's churn (rewrites and deletes: 1.17 entries per document, 23.4M entries at 20M, 27% of entries dead). 1,000 held-out queries, exact truth over the live entries, recall@10 also under filters of 1% and 10% (V7). LOAD=1 (v9h's replayed reads, gets, fsynced writes and indexing CPU). Raw vectors in real f16 Packs read cold (O_DIRECT) through es5's frame reads, with the default 16 MiB frame table pool. Queries one at a time, 6 searching threads, rerank 12 (120 candidates), nprobe swept from 32 to 768. Units measured under the load: 40 ns per code, 174 ns per distance, 0.61 ms for one Pack read (p99); the Mac measured 15 and 66. Raw output: plexsrv `~/source/thoth-ng-4x8/results`. A 5-size run takes 1.5 to 2.3 h; the whole campaign took about 15 h.

**Recall and p99 at the narrowest nprobe reaching recall@10 0.95 (unfiltered, rerank 12).** Cells are nprobe / recall / p99 wall ms of a whole query (search plus cold rerank), 6 searchers, under load.

| set, order | 1M | 2M | 4M | 10M | 20M |
|---|---|---|---|---|---|
| real, random | 48 / 0.955 / 5.7 | 48 / 0.952 / 10.1 | 96 / 0.957 / 11.8 | 96 / 0.961 / 17.8 | 64 / 0.953 / 33.2 |
| real, drift | 48 / 0.951 / 6.7 | 48 / 0.954 / 10.4 | 64 / 0.953 / 11.0 | 64 / 0.952 / 18.6 | 96 / 0.957 / 49.1 |
| soak, random | 48 / 0.968 / 8.2 | 48 / 0.972 / 7.8 | 48 / 0.958 / 9.7 | 48 / 0.975 / 14.5 | 32 / 0.963 / 29.9 |
| soak, drift | 48 / 0.966 / 5.0 | 48 / 0.973 / 7.8 | 48 / 0.959 / 9.4 | 48 / 0.975 / 16.6 | 32 / 0.960 / 34.2 |

At 0.97 (the ADR's tuning target) the soak needs nprobe 48 to 64. The real set at rerank 12 needs 96 / 128 / 256 / 384 / 384 (random) and 192 / 128 / 256 / 192 / 768 (drift) at 1M to 20M, with p99 6.1 / 10.5 / 15.7 / 34.7 / 67.1 ms (random) and 7.9 / 11.8 / 16.1 / 24.9 / 119.8 ms (drift). It plateaus near 0.972 at rerank 12 (PQ64's candidate ceiling), at 4.7M codes per query at 20M. Rerank 16 reaches 0.97 cheaply:

| real, rerank 16, nprobe / recall / p99 ms at 0.97 | 1M | 2M | 4M | 10M | 20M |
|---|---|---|---|---|---|
| random | 96 / 0.978 / 7.5 | 96 / 0.976 / 12.2 | 128 / 0.972 / 15.1 | 96 / 0.970 / 21.8 | 128 / 0.973 / 47.0 |
| drift | 96 / 0.973 / 7.9 | 96 / 0.977 / 13.5 | 128 / 0.973 / 15.7 | 128 / 0.975 / 24.3 | 128 / 0.970 / 57.6 |

**Fits over the five sizes, projected to 100M (unfiltered).** Each counter is fitted as `a N^b` in log-log; the worst residual is 0.05 to 0.27 in log10 (up to 1.8x). "One core" is the rule's formula, `p99 codes x ns + distances x ns + round trips x read p99`, with the pooled units. "6 searchers" divides only the codes by 6. "Wall fit" fits the measured wall p99 directly (it includes the searchers, the cold reads and the load).

| series | tuned to | mean codes (exponent) | p99, one core | p99, codes over 6 searchers | p99, wall fit | mean CPU per query | queries/s on 6 cores |
|---|---|---|---|---|---|---|---|
| real random, rerank 12 | 0.95 | 4.1M (N^0.89) | 310 ms | 136 ms | 71 ms | 164 ms | 37 |
| real drift, rerank 12 | 0.95 | 4.4M (N^0.94) | 334 ms | 149 ms | 97 ms | 191 ms | 31 |
| soak random, rerank 12 | 0.95 | 1.1M (N^0.63) | 150 ms | 108 ms | 46 ms | 54 ms | 112 |
| soak drift, rerank 12 | 0.95 | 1.1M (N^0.63) | 169 ms | 127 ms | 78 ms | 53 ms | 113 |
| real random, rerank 12 | 0.97 | 36M (N^1.23) | 1,660 ms | 361 ms | 223 ms | 1,459 ms | 4 |
| real drift, rerank 12 | 0.97 | 31M (N^1.14) | 1,441 ms | 330 ms | 272 ms | 1,355 ms | 4 |
| real random, rerank 16 | 0.95 | 1.9M (N^0.73) | 248 ms | 154 ms | 70 ms | 86 ms | 70 |
| real random, rerank 16 | 0.97 | 4.9M (N^0.80) | 378 ms | 175 ms | 97 ms | 215 ms | 28 |
| real drift, rerank 16 | 0.95 | 2.5M (N^0.80) | 268 ms | 163 ms | 134 ms | 110 ms | 55 |
| real drift, rerank 16 | 0.97 | 5.8M (N^0.84) | 392 ms | 184 ms | 122 ms | 247 ms | 24 |

**Filters.** Filtered queries score only the codes that pass, so they cost few codes, but they need a wider probe than the unfiltered tuning: the nearest matches of a selective filter are spread over all the lists. At 20M recall reaches 0.95 at nprobe 96 (1%) and 64 (10%) on both sets (rerank 16: 96, and 48 to 64) and 0.97 at 128 to 192. At the nprobe that gives 0.95 unfiltered, the 1% filter gives 0.943 (real, random), 0.958 (real, drift), 0.776 and 0.782 (soak), and the 10% filter 0.956, 0.961, 0.90 and 0.90. V7's widening (until `k` candidates are found) does not do this (thoth-ng-5qk). Measured wall p99 under the filters at 20M is 32 to 43 ms, 79 to 139 ms fitted to 100M at 0.95.

**Costs.** Resident codes and ids: 68.4 B per entry at 20M (73.1 at 1M), dead entries included, so **7.2 GiB per 100M documents** at 1.17 entries per document (fit N^0.98). The disk copy is the same 80 B per document, and the index writes 66 B per document. Build CPU is 246 to 285 us per entry on the real set (280 to 328 on the soak, which includes regenerating each vector), as process CPU on 12 hardware threads. Pinned to six distinct cores it is 163 to 167 us per entry (1M and 4M): hyperthreading inflates CPU seconds 1.7x, and the core cost is about 167 us per entry, 5.4 core-hours per 100M documents. Through the engine's insert path (4M documents, 15% built at once, the rest inserted one by one, retrains at 1M and 4M entries) it is 375 us per entry of process CPU on hardware threads and 90 us per entry on the busiest thread; recall is 0.9555 against 0.9570 for a one-shot build at nprobe 96. Retrains stop at the cap, so they read the raw vectors of 5M entries once (about 15 GB of Pack frames, 0.15 KB per document at 100M).

**Rerank I/O.** With the default pools the reads per candidate grow with the Shard: 1.0, 1.9, 2.5 and 5.0 at 1M, 4M, 10M and 20M (p99 120, 228, 306 and 596 reads per query; 270 Packs at 20M), and p99 follows. With every frame table warm it is still 480 at 20M. Enlarging only `max_open_packs` (64 to 4,096) leaves 488. Enlarging only `memory.block_dir_cache_bytes` (16 to 64 MiB) gives 120 (1.0 per candidate), p50 14.0 ms against 25.5 and p99 23 ms against 33 ms at nprobe 96 and 64 (thoth-ng-v3u). The tables above use the defaults and so include this growth; with the directory pool sized, the formula's p99 at 100M falls by about 90 ms. They reranked from uncompacted (unblocked) Packs. Compacted Packs offered no frame reads until thoth-ng-dcg, which stores a compacted block raw, with a frame table, unless lz4 saves 1/8 of it: the soak's and the real set's blocks save 7.1% and 3.9%, so the projection holds for their compacted Packs; a corpus whose blocks compress by more rereads whole compressed blocks from them.

### Verdict, clause by clause (3no's rule)

| clause | limit | measured, projected to 100M | verdict |
|---|---|---|---|
| recall@10, every size, both sets and orders, after churn | >= 0.95 | 0.951 to 0.975 in all 20 cells at nprobe 32 to 96 (rerank 12); the real set needs 64 to 96 at 20M, fitted 112 to 123 of 2,048 lists at 100M | pass |
| recall under filters of 1% and 10% (V7) | >= 0.95 | 0.951 to 0.973 at nprobe 64 to 96 at 20M; 0.78 to 0.96 at the unfiltered nprobe | pass only with a wider filtered probe (thoth-ng-5qk) |
| vector p99 at 100M under load | <= 300 ms | tuned to the 0.95 floor: wall fit 46 to 134 ms, codes over 6 searchers 108 to 163 ms, one-core sum 150 to 334 ms. Tuned to 0.97: with rerank 16 wall fit 97 to 122 ms, over 6 searchers 175 to 184 ms, one-core sum 378 to 392 ms; with rerank 12 wall fit 223 to 272 ms, over 6 searchers 330 to 361 ms, one-core sum 1.4 to 1.7 s | pass over 6 searchers (the design's mode) at the 0.95 floor or with rerank 16; fails the one-core sum on the real set; fails 0.97 at rerank 12 |
| resident RAM per 100M, dead included | <= 16 GiB | 7.2 GiB (codes and ids); the rerank pools add ~1.4 GB of frame tables (12.1 B per Put) and ~0.15 to 0.35 GB of block directory | pass |
| build + upkeep CPU | <= 600 us per doc | ~167 us per entry on cores (246 to 328 us counting hardware threads), ~195 us per document | pass |
| one build thread | <= 200 us per doc | 90 us per insert on the busiest thread (4M, incremental) | pass |
| work left after ingest | <= 6 core-h | not measured: the harness has no ingest timeline. A one-shot build of 117M entries is ~5.4 core-h; inserts run on the indexing threads and retrains end at 4M entries | open |
| index writes + extra reads | <= 2.4 KB per doc | 66 B written + ~0.15 KB of retrain reads | pass |
| disk footprint | <= 1 KB per doc | 80 B per document | pass |
| throughput (reported, not judged) | - | real set: 31 to 37 queries/s on 6 cores at 0.95 with rerank 12 (164 to 191 ms CPU per query at 100M), 55 to 70 with rerank 16; soak: 112 | reported |
| no core principle amended | owner | none needed | owner |

**Reservations for the owner.**
1. *Which p99.* The harness's formula sums a query's codes on one core. C scores them on up to 6 searchers, and the design says so. Counting the codes over 6 searchers, or taking the measured wall fit, C passes with margin (at most 184 ms) at the 0.95 floor or at 0.97 with rerank 16. The literal one-core sum fails the real set (310 to 334 ms at the floor, 378 to 392 ms at 0.97 with rerank 16). The units are pessimistic too: 40 ns per code under load on hyperthreaded cores, against 15 ns on the Mac (thoth-ng-cyd). The GCP run (6ui) settles both.
2. *Rerank 16.* At the engine's rerank 12 the real set cannot reach the ADR's 0.97 tuning at a bounded cost (thoth-ng-2o5). Rerank 16 costs 160 frame reads per query instead of 120.
3. *Filters and pools.* Filtered queries need a filtered nprobe rule (thoth-ng-5qk), and the block directory pool default is outgrown past ~12M Puts (thoth-ng-v3u).
4. *Extrapolation.* Five sizes give exponents with residuals up to 1.8x (drift at 0.97: 0.27 in log10), and 20M is a fifth of 100M. The 100M run on GCP is the confirmation.

Not measured: the work left after ingest, a spill past the resident budget at 20M, and A and B. The pinned 6-core build ran at 1M and 4M only.

## Integrated: C in the engine (thoth-ng-26c, 2026-11-08)

What landed, and where it departs from the prototype:

- **List-count schedule.** A Codebook is trained with `scheduled_lists(entries)`: the largest power of two at most the square root of the Shard's Rowset entries (dead revisions included), within `vector.ivf_list_count` (256) and the new `vector.max_ivf_lists` (2,048). That is the prototype's doubling per quadrupling with one more step: 512 lists from 256Ki entries, 1,024 at 1Mi, 2,048 at 4Mi, then the cap. `VectorIndex::retrain_due` says when the installed Codebook has fewer lists than the schedule wants; the soak's trainer thread polls it and runs `train` and `install`, and the older Codebook serves each Segment until its rebuild (8jg). An engine-side trigger shared by a Collection's Shards stays thoth-ng-ds2.33. *Amended 2026-11-11 (ADR-0015, thoth-ng-ds2.33):* the Engine's Codebook trainer checks it now, for every Shard of a Collection on the Engine at once (the largest Shard's entries; the Shards' entries together since thoth-ng-s2ev.1, 2026-11-26, ADR-0015), and installs one shared version; the soak's trainer thread is gone. A retrain trains the PQ centroids again on the new sample and the rebuilds re-encode from the Packs: the prototype's re-list from codes under the first PQ codebook cost 0.004 of recall (x8s) and is not integrated.
- **Defaults.** `nprobe` 64, `rerank_factor` 16 (reservation 2: 0.97 on the real set at nprobe 96 to 128, where 12 plateaus; *amended 2026-11-09, thoth-ng-1yy:* 128 and 32, recall@10 0.983 at p99 17 ms on the real set at 10M against 0.959 at 64 and 16), `training_sample_vectors` 32,768 (16 per list at the cap). *Amended 2026-11-23 (thoth-ng-iji2):* `nprobe` is the width at top_k <= 10; a search probes `nprobe × 2^log10(k / 10)` lists above (2x at 100, 4x at 1,000, rounded, capped at the Codebook's lists), as neighbour recall@1000 at 10M on 2,048 lists was 0.946 / 0.972 / 0.987 at nprobe 128 / 256 / 512, the extra probe costing +17% at top_k 1000 against +170% at 10. A search request's vector clause may set its own `nprobe`, used as given in place of the scaled width. `vector.max_nprobe` (default 512, the top_k-1,000 width) bounds both, as the probe's cost grows with its width: at 10M a top_k-10 search took 5 ms at nprobe 128, 14 ms at 512 and 25 ms at 1,024, p99 113 / 162 / 281 ms with 12 at once.
- **Resident codes.** `memory.ann_resident_bytes` (default 32 MiB, carved from `ann_cache_bytes`, then 288 MiB from the 1.5 GiB budget's glibc headroom, thoth-ng-d9ev; 512 MiB in gate-4g.yaml) holds whole Segments' lists files, verified once at load and admitted only into the pool's free room, as rerank's frame tables are (P6): nothing is evicted for them, they leave when GC removes their file or the Shard closes, and a probe of a resident Segment reads no list and checks no CRC. A Shard past the budget keeps the files it holds and reads the rest list by list from disk, the SSD fallback the prototype measured (`BUDGET_MB`). The first search to miss a Segment's file after its publish or a reopen starts the file's load on a background thread, one at a time per Engine, and reads its lists from disk until the load is done: on the search path, every search missing a new file waited for its read, ~100 ms for a 118 MB file on plexsrv's 10M soak with an 8 GiB pool (thoth-ng-ybri).
- **Probes over the searching cores.** A query's probed `(Segment, list)` pairs, nearest first, are dealt round-robin to the caller and the Engine's rerank readers (one thread per searching core, V4; `cpu.max_searching_cores` defaults to 30% of `cpu.cores` since thoth-ng-i2l (40% from thoth-ng-8kw), so 3 on plexsrv's 12 threads rather than the 6 the prototype measured), each scoring its share into its own `k × rerank_factor` heap with the view's liveness check at admission, merged on the caller: the same answer as one thread's. The readers borrow the query's view and filter for the probe (`Readers::map` joins every item before it returns). (Amended 2026-11-18, thoth-ng-o1qu.2: the readers are their own count, `cpu.rerank_readers`, 70% of `cpu.cores` by default, no longer one per searching core; and each share, one per thread, takes the next pair none has taken rather than a count dealt up front, so a large Segment's lists or a late reader no longer hold a round back; the answer is still one thread's.)
- **Filtered probe width (thoth-ng-5qk).** A filtered probe starts at `nprobe × (1 + log10(0.1 / selectivity) / 2)`, selectivity being the filter's matches over the Rowset entries of the Segments with lists, within `nprobe` and the expansion budget: 64 at 10%, 96 at 1%, 128 at 0.1% at nprobe 64, the widths that reached 0.95 at 20M (twice that at the 1yy default of 128). V7's widening while fewer than `k` hits come back stays. (Since thoth-ng-iji2 it widens the top_k-scaled width, or a request's own `nprobe`.)
- **The first Codebook (thoth-ng-bfc).** With no Segment yet, `train` samples the sealed Packs' first Puts, so the first Codebook trains beside the Deriver's first build instead of after it, when a lagging step held both index-build shares and every Segment it built was scanned exactly until refreshed (1M soak on the Mac: first install at 1M docs before, 380k to 470k after; the gate's last-quarter vector p99 2.7 to 2.9 s before, passing after, and at 3M no exact scan after 640k docs). Segments without lists are refreshed before entries of an older Codebook (R7).
- **Unchanged.** PQ64 codes of raw vectors (ADR-0012), grouped assignment (ADR-0010), the lists format and `FORMAT_VERSION` (no format change was needed), Segment builds, merges and rebuilds, crash recovery and visibility.

Not measured yet on the engine: the 20M campaign's recall and p99 through the engine's search path (the harness measured the same algorithm behind the seam), and the spill past the resident budget under load.

## Consequences

- The soak's vector criterion becomes an absolute limit at a stated RAM size (thoth-ng-xh0): p99 ≤ 300 ms at 100M with `ann_resident_bytes` at the winner's requirement, about 9 GiB per 100M for C or A1. The gate budgets need that pool on top: 1 GiB of codes covers ~12M docs at ×1.3. The get criteria keep their growth ratios.
  *Amended 2026-11-07 (owner):* the limit is 300 ms for text, vector and hybrid, on every search of the last quarter of the docs, with no RAM precondition and no scaling for smaller runs; the search growth ratio is gone (thoth-ng-xh0).
- Text search (BM25 on common terms, f4u) is linear in N too and needs its own fix. Out of scope here.
- If A wins, V1 changes (Codebooks per Shard), `MAX_IVF_LISTS` rises, and lists files become sparse. If B wins, principles 4 and 9 are amended first.
- Top-tier Segments that never merge keep their dead revisions in every index, whichever design wins (ds2.28).

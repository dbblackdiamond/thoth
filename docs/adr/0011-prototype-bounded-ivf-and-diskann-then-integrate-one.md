---
status: proposed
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

## Consequences

- The soak's vector criterion becomes an absolute limit at a stated RAM size (thoth-ng-xh0): p99 ≤ 300 ms at 100M with `ann_resident_bytes` at the winner's requirement, about 9 GiB per 100M for C or A1. The gate budgets need that pool on top: 1 GiB of codes covers ~12M docs at ×1.3. The get criteria keep their growth ratios.
  *Amended 2026-11-07 (owner):* the limit is 300 ms for text, vector and hybrid, on every search of the last quarter of the docs, with no RAM precondition and no scaling for smaller runs; the search growth ratio is gone (thoth-ng-xh0).
- Text search (BM25 on common terms, f4u) is linear in N too and needs its own fix. Out of scope here.
- If A wins, V1 changes (Codebooks per Shard), `MAX_IVF_LISTS` rises, and lists files become sparse. If B wins, principles 4 and 9 are amended first.
- Top-tier Segments that never merge keep their dead revisions in every index, whichever design wins (ds2.28).

---
status: proposed
---
# Prototype bounded-list IVF and DiskANN behind one seam, then integrate only the winner

On one Shard, vector p99 grows linearly with N: 0.06 s at 2M, ~1.0 s at 10M on plexsrv (i7-8086K, 12 threads, 31 GB, one NVMe at ~98% utilisation during ingest; thoth-ng-3a1, 0n2). A query probes `nprobe` 24 of 256 lists per Segment, about 9% of all SQ8 codes. At 100M that is ~9M codes (~9.6 GB) per vector clause, so p99 lands around 10 s. Growing nlist under global retrains does not fit. Even capped at 4,096 lists it stays linear past the cap, and nlist ∝ N costs ~95 core-hours plus 100–425 GB of Pack reads at 100M, against settling within 1 h (0n2, 7oh, i3p). At 10M the search indexes are already 9.8 GB of IVF lists and 7.4 GB of text index, against 59 GB of Packs.

The owner's direction is to keep vector p99 bounded at 100M+ per node with a different index, and to accept a stated RAM requirement per 100M docs. Two published designs do this. This ADR compares them on paper against thoth's model and estimates their cost at 100M × 1024 dims on plexsrv. **We do not choose on paper.** Both are built as prototypes in thoth-bench behind one seam and measured on the same data and machine against a decision rule fixed beforehand. Only the winner is integrated into the engine.

## The two candidates

**A. SPFresh-style IVF with bounded lists.** SPANN (Chen et al., NeurIPS 2021) keeps centroids and a navigation index over them (SPTAG) in RAM and posting lists on SSD. It uses many small postings: centroids are 10–16% of the points, a posting holds at most 12 KB of byte vectors or 48 KB of float vectors (~100 vectors at 96–128 dims, §4.2). A vector goes into up to 8 postings when it lies near a boundary (closure assignment, ε1 = 10, with an RNG rule against redundancy), which adds ~20% more vectors (§4.3.1). A query probes only the postings whose centroid lies within (1+ε2) of the nearest one: on SIFT1M, 80% of queries need 6 postings and 99% need 114 (§3.1). The results are 90% recall in ~1 ms with 32 GB of RAM at 1B (SIFT, SPACEV), and >2x DiskANN's speed at equal recall and memory. SPFresh (Xu et al., SOSP 2023) adds LIRE: an oversized posting splits in place, an undersized one merges, and only the vectors near the split are reassigned. Only 0.4% of inserts trigger a rebalance, which evaluates ~5,094 vectors and moves ~79 (§5.2.2). Nothing is ever retrained globally. A deleted vector is a tombstone bit in a 1 B/vector version map, collected when its posting splits (§4.2.1). P99.9 stays ~4 ms, 2.41x lower than DiskANN's under updates, at 2K updates/s and 4K queries/s on one NVMe with 15 cores (§1, §5.2.2). Recovery uses snapshots plus a WAL (§4.4).

**B. DiskANN / FreshDiskANN.** DiskANN (Subramanya et al., NeurIPS 2019) builds a Vamana graph (R 64–128, L 75–125, α 1.2–2). The graph and each node's full-precision vector live in SSD sectors. RAM holds only PQ codes (32 B/point at 1B). A beam search (W = 2–8) reads a frontier of sectors per round trip and reranks the nodes it visits "for free" from the vectors stored with them. SIFT1B results: >5,000 queries/s, <3 ms mean latency, 95%+ 1-recall@1 on 16 cores with 64 GB. Building is the cost. A one-shot 1B build took 2 days and 1,100 GB of RAM on 32 vCPUs. The 64 GB build (k-means into 40 shards, each point sent to 2, union of graphs) took ~5 days on 16 cores (§4.3). In memory on 960-dim GIST1M, Vamana beat HNSW and NSG (§4.1). FreshDiskANN (Singh et al., arXiv 2105.09613) adds updates. New points go into an in-memory TempIndex (~13 GB per 30M points at 128 dims), deletes into a DeleteList that search filters, and a periodic StreamingMerge folds both into the SSD index in two sequential passes plus an insert phase of ~100 random 4 KB reads per inserted point. Merging 30M inserts into an 800M index took ~8,400 s on 40 threads, 16,277 s with 30M deletes too, and needed up to ~50 GB of working memory. Search ran ~5 ms mean, ~15 ms during a merge, with spikes to 40 ms. With α = 1, recall drifts down as deletes accumulate. SPFresh measured DiskANN needing an extra 60 GB for StreamingMerge plus 15 GB for a second in-memory index (§5.2.2).

All four papers measure 96–128 dims (SIFT and SPACEV are byte vectors). Every 1024-dim number below is an extrapolation, and it is marked as such.

## Against thoth's model

**Segments and merges.** Thoth's indexes are immutable per Segment (R3, R4), published through the manifest and rolled back by Seq range (R8, V6).
- *A* fits as **per-Segment lists under a Shard-level centroid set that only splits and merges locally**. A split retires one centroid for two children and publishes a new Codebook version as a delta. Lists already built keep naming the old version, and a probe of a child also scans the retired parent's list in those Segments (the lineage generalises thoth-ng-8jg's multi-version Codebooks). A Segment merge already rewrites every list. It moves the entries of retired lists to one of the parent's children, comparing a few centroids against the code and reading no Pack. So LIRE's in-place posting update becomes "split the centroid now, move the entries at the next merge". Nothing global is mutable, and crash recovery and R8 rollback stay as they are. Codebook deltas need periodic consolidation into a full version, like visibility runs (VG4).
- *B* has no cheap merge. Graphs over disjoint Seq ranges do not connect: DiskANN's union-of-graphs needs overlapping partitions. A per-Segment graph is rebuilt at every merge tier, about 4.7 times per doc at 100M (fan-in 8, from ~50k-doc Pack Segments up to the 64M Rowset cap). The alternative is FreshDiskANN's single graph per Shard. That is a mutable structure outside the manifest's immutable generations. It needs Shard-wide node ids (put_seq, 8 B per edge) instead of Rowset ordinals (R3), and either its own WAL or a replay of the canonical log past a graph checkpoint. An R8 rollback then means rebuilding the whole graph, which takes days at 100M.

**Visibility and Delete jobs.** Both designs filter dead candidates the way thoth already does: SPFresh's version map and FreshDiskANN's DeleteList are `SearchView::is_current` (VG6, V4).
- *A*: dead entries leave at Segment merges (R4), as today.
- *B*: dead nodes keep routing until consolidation, and recall drifts in the meantime. Upserts are a delete plus an insert, so the soak's upsert and Delete-job churn feeds the merge directly.

**PK directory.** Neither design touches it. *B*'s Shard-global ids are DocKeys or put_seqs and need no PK lookup, because liveness stays with the view.

**Memory pools.** Both designs keep codes resident, and the RAM they need grows with N. Principle 8 still holds: the pool is a budget, and an index over its budget degrades to SSD reads instead of failing. But meeting the latency target now requires a budget ∝ N.
- *A* adds a `memory.ann_resident_bytes` pool for list codes. `ann_cache_bytes` (128 MiB today) must hold ~N/1000 centroids, which is 0.1 GB at 100M in SQ8 and does not fit today's limit.
- *B* needs the same codes pool, plus a TempIndex pool and a merge working set measured in GBs. Neither fits one 80 MiB `index_build_worker_bytes` share.

**The disk-bound ingest path.**
- *A* writes lists of 68 B/doc (64 B PQ code plus a 4 B ordinal) at each build and merge tier. That is ~32 GB over a 100M ingest, against ~480 GB for today's 1,028 B/doc SQ8 lists, and it needs no retrain Pack reads.
- *B* rewrites its whole SSD graph at every StreamingMerge. Its insert phase alone reads ~400 KB per inserted doc (FreshDiskANN's ~100 × 4 KB), about 40 TB at 100M, against a device that already writes ~24 KB/doc at 98% utilisation.

## Estimates at 100M × 1024 dims on plexsrv (extrapolated)

| | A: bounded-list IVF in thoth | B: DiskANN / FreshDiskANN in thoth |
|---|---|---|
| Resident RAM | PQ codes + ordinals 68 B/doc = 6.8 GB; centroids ~100k × 1 KiB SQ8 = 0.1 GB; tree ~2% more. **≈ 7.5 GB per 100M, ≈ 11 GB with boundary replication at 1.5 copies.** | PQ codes 6.4 GB; node cache ~0.8 GB; TempIndex at 1024 dims ~4.4 KB/doc in f32 (1.4 KB in SQ8) × ~2M pending = 3–9 GB. **≈ 10–16 GB per 100M**, plus a merge working set of several GB. |
| Build and upkeep CPU | PQ encode ~24 µs (like a flat 256-list assign); tree assign ~60 µs (3 levels, beam); ~100k splits × ~10–20 ms; merge reassign ~3 µs × 4.7 tiers. **≈ 3–4 core-hours** over the ingest. | Per insertion: 2.4 core-ms (DiskANN, in memory at 96 dims: 149 s × 16 cores / 1M); 3.5 core-ms (DiskANN, 64 GB build at 128 dims: 5 days × 16 cores / 2B insertions); 11 thread-ms (FreshDiskANN merge: 8,400 s × 40 / 30M). Scaled ~4–10x for 1024 dims: 5–25 core-ms. **≈ 650–3,300 core-hours** per Segment (4.7 builds per doc), or ~800–3,600 global (TempIndex plus LTI insert). |
| Disk I/O, ingest and settle | ~32 GB of list writes; no extra Pack reads; settle adds nothing global. | Global: insert phase ~40 TB of random reads. Each merge reads the graph twice and writes it once: 8 KiB/node with f32 vectors (~800 GB per pass) or 256 B/node adjacency only (~26 GB). Per-Segment: graph writes ~120 GB, and the CPU above. |
| Per query | Route ~1–5k centroid distances (~0.5 ms). Scan ~110–220k PQ codes: 0n2 measured ~85k at 4M with ~1,000/list at recall 0.97, growing ~N^0.3, and replication may halve that (unmeasured). ~7–14M table lookups, ~7 ms on one core. **No list reads.** One parallel batch of ~40 Pack reads for rerank. **p99 ~10–20 ms idle, ~50–100 ms under ingest.** | ~100–200 node reads of 8 KiB in 25–40 sequential round trips (W = 4), ~200 full distances, ~0.4M lookups. **p99 ~5–10 ms idle, ~50–200 ms under ingest**, because every round trip queues behind ingest writes. Per-Segment: × the graphs probed. |
| Recall risk at 1024 dims | Bounded lists still scan ~N^0.3 codes on the soak data, and real embeddings have more intrinsic dimensions than its 16. At bounded probes, SPFresh reports only recall@10 0.86 (SIFT) and 0.81 (SPACEV) for 64 postings at 1B (§5.3.2). PQ with 64 B for 1024 dims needs a deeper rerank (r46). Moving entries from PQ codes at merge may land a few % in a sibling list. | The graph is robust in memory at 960 dims. Navigating by 64 B PQ at 1024 dims (64:1 versus f32) misguides the beam, so L and the read count must rise. Recall drifts with unconsolidated deletes. |

Rerank, shared by both designs: a rerank reads each candidate's whole Pack block (64–256 KiB, `read_block`) one after another in put_seq order. At 100M almost all of these reads are cold, so 40 candidates cost 2.5–10 MB and 40 serial round trips. With PQ the depth may need to be 100+. Reading only the candidate's frame (~5 KiB), in parallel, matters for both designs and is filed separately.

**On paper, A fits plexsrv and B does not.** B's build and merge costs are 1–2 orders of magnitude over the host's ~31 core-hours and its disk budget for a 100M ingest. B's advantage is recall: graphs beat IVF at high recall in high dimensions. These are extrapolations from 96–128 dims, and the per-insert costs scale with distance cost, which a 1024-dim build on SQ8 or PQ might cut several-fold. The prototypes test exactly that.

## Decision

1. **One seam, two prototypes, in thoth-bench** (`thoth-bench/src/ann/`), not in the engine. The seam is an `AnnIndex` trait with these operations:
   - `build`, `insert`, `delete`;
   - `search(query, k, is_live)`, returning candidates for one shared rerank;
   - counters for resident bytes, SSD reads, and bytes read and written.

   The trait sits over the existing pieces: r46's PQ codes (64 B, m = 64 × 256, **coding the vector, not a residual**, so a split or reassign never re-encodes), the engine's Codebook and k-means for coarse centroids, and a rerank that reads raw vectors from an on-disk file in Pack-sized blocks. `is_live` models `SearchView::is_current`. The prototypes implement:
   - *A*: bounded lists with LIRE split, merge and reassign; a stored k-means tree over centroids (ADR-0010's groups, one level deeper, updated locally at splits); optional closure replication; ε2 probe pruning.
   - *B*: a Vamana build (R 64, L 75–125, α 1.2) with PQ navigation; a sector-aligned SSD node file read with pread; beam search; and FreshDiskANN's TempIndex, DeleteList and StreamingMerge.
2. **The criteria and decision rule are signed off before any comparison run** (below).
3. **Runs**: soak vectors (`Dataset::vector`, exact truth from `soak::exact_nearest`) at 1M and 10M on plexsrv, query-only and under a background writer at the ingest's measured device rate. A churn run upserts or deletes 10% of the corpus. 100M runs only for designs whose 10M build extrapolates to ≤ 24 h on plexsrv. Vectors are regenerated from their seed, and the rerank file is the 10M one (40 GB, more than RAM), so reads stay cold.
4. **Integrate only the winner** (Segments and merges, crash and rollback tests, visibility, pools, format). This ADR is then amended to accepted with the measured numbers.

**Decision rule (draft for sign-off).** Each criterion is extrapolated to 100M from the 1M and 10M fits:
- recall@10 ≥ 0.95, and ≥ 0.94 after 10% churn without a global rebuild;
- vector p99 ≤ 100 ms under the background writer;
- resident RAM ≤ 16 GB per 100M;
- index build and upkeep CPU ≤ 5 core-hours, a third of the ~15 core-hours of indexing cores in a ~9,300 s ingest;
- index disk writes plus extra reads ≤ 10% of the ingest's device bytes (~2.4 KB/doc).

If both pass, the lower p99 under the writer wins. Within 20% of each other, A wins on integration cost. If only one passes, it wins. If neither passes, the results go back to the owner with the criterion each one missed.

**Integrating both before choosing is not worth it.** Estimates, in units the size of 8jg (one engine change with its crash tests):
- A's integration is ~3–4 units: a centroid tree and Codebook deltas with lineage; split and merge-time reassign; resident codes; replication and pruning. It reuses the list format, Codebook versioning, rerank and merges.
- B's integration is ~6–8 units: a new on-disk graph format; either per-Segment rebuilds or a Shard-global mutable index with its own recovery and rollback; StreamingMerge scheduling under the ingest throttle (ADR-0007); delete consolidation.
- The two prototypes plus the harness are ~3–4 units together.

So integrating both first costs about 10–12 units against ~6–8 for prototypes plus one integration, and throws one integration away. What only integration would reveal is contention with the engine's own I/O and merges. The background writer and the per-merge cost model cover the part of that which can decide the choice.

## Consequences

- The soak's vector criterion becomes an absolute limit at a stated RAM size, not a growth ratio. Vector p99 must be ≤ 100 ms at 100M, with `ann_resident_bytes` at the requirement the winner states (≈ 8 GiB per 100M for A), and recall@10 ≥ 0.95. The gate's 512 MiB / 1 GiB / 4 GiB budgets then need that pool on top, or fewer docs per Shard: 1 GiB of codes covers ~15M docs. The get criteria stay growth ratios.
- Text search (BM25 on common terms, f4u) is also linear in N and fails the search criterion by itself. It needs its own fix. Out of scope here.
- Codebooks become per Shard under A, since splits follow each Shard's data. That changes ds2.33's Collection-level lifecycle.
- A needs format changes: `MAX_IVF_LISTS` (65,536) is below ~100k lists at 100M, and a lists file must store only non-empty lists, because a 50k-doc Segment would hold a few entries in each of 100k lists.
- 0n2's nlist-grows-with-N rule is superseded if A wins: lists stay bounded by splits instead of retrains.

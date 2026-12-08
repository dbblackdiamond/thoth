# Hybrid Retrieval Research Proposal

Nov 4, 2026 · @Bertrand Sirodot

## Summary

One question drives the program: can retrieval accuracy stay constant as the corpus grows from 100 to 100 million documents, using exact, globally optimized retrieval over heterogeneous sparse representations? Growth is the problem wherever the index lives; in-memory HNSW decays the same way. A fixed memory budget is a requirement the solution must also meet, not the cause. Richer representations, priors, scoping and multi-vector all build on an executor that answers yes.

The first experiment is small: measure what moving an exact unified BM25 + learned-sparse index to disk costs under a per-worker memory cap, and how much per-segment document ordering recovers. A custom block-summary hierarchy is built only if plain mmap under that cap fails.

TopK already ships global hybrid scoring, exact sparse search, importance priors and sparse multi-vector encoding, so joint retrieval itself is not a differentiator. What remains open is the combination: certified execution, fixed resident memory under growth, immutable index generations, and per-query certification reporting.

## Problem

Retrieval accuracy degrades as a hybrid corpus grows for three separate reasons, and each needs a different fix.

| Failure mode | Cause | Grows with corpus size because | Who can fix it |
| --- | --- | --- | --- |
| ANN recall loss | Approximate vector index returns a subset of the true top-k | Fixed ef / nprobe at larger N explores a smaller fraction of the space | The engine: calibrate recall at build time, cap shard size, rerank exactly |
| Fusion loss | Each leg truncated to top-M, then merged (RRF or weighted) | The true joint-score winner is more often outside both top-M lists | The engine: one global threshold over one scoring function |
| Representation ceiling | A single fixed-dimension embedding can represent only a bounded family of top-k subsets | More near-duplicates and distractors compete with the answer | The representation: learned sparse, multi-vector, rerankers, dedup |

The first two are execution problems and can be driven to zero for the indexed scoring function. The third is a modelling problem; the engine can only make richer representations affordable.

Two routes address the representation ceiling. A route is a choice of semantic representation for a collection, not a separate query path or implementation: a collection is encoded with one of them at ingestion, both are indexed as sparse document vectors and served by the same executor, and they differ only in what the encoder emits and whether an exact MaxSim stage follows retrieval:

- Route A, learned sparse as the semantic leg: the dense vector is replaced by a learned sparse representation such as SPLADE. Both legs are then inverted-index postings, so the full hybrid score can be evaluated exactly.
- Route B, multi-vector via sparse encoding: a ColBERT-style multi-vector representation is kept for its token-level matching and encoded as a sparse vector (SMVE) for first-stage retrieval, with exact MaxSim scoring of the candidates. Exactness holds for the sparse encoding, not for MaxSim.

An AI memory workload adds a fourth, workload-specific driver: memories repeat, so the same fact appears many times with small variations, and most queries are implicitly scoped to an entity, episode or period. Both are addressed in Experiment 4.

## Competitive baseline: TopK

TopK is the baseline to beat, not an adjacent product. Its public documentation covers most of what this program proposes, so differentiation must be stated capability by capability. Findings below come from TopK's published docs and blog posts, not from independent testing.

| Capability | TopK documented position | Remaining differentiation |
| --- | --- | --- |
| Exact sparse top-k (100% recall) | Claimed ([docs](https://docs.topk.io/guides/sparse-vector-search)) | None |
| Global hybrid scoring, no RRF truncation | Claimed; single index returns the "actual" top-k ([True Hybrid Search](https://docs.topk.io/guides/true-hybrid-search)) | None for the idea |
| BM25 + semantic + importance prior in one ranking expression | Supported, including a bring-your-own importance score | None |
| Sparse multi-vector candidate generation | SMVE, March 2026 ([blog](https://www.topk.io/blog/20260311-smve-multi-vector-retrieval)) | None |
| First-party multi-vector model | semantic\_index backed by Iso-ModernColBERT, June 2026 | None |
| Dense leg exactness | ANN with refine stage; published recall below 1.0 against exact ground truth | Explicit per-query approximation reporting |
| Certified exact execution of a combined BM25 + sparse expression | Not established for every expression | Formal execution guarantee with bounds |
| Fixed per-worker RAM independent of corpus size | Not established | Resource isolation contract |
| Immutable, independently rebuilt index generations | No equivalent contract published | Update architecture |
| Per-query certification status | Not established | Observability |

Two consequences. First, "global scoring without RRF" cannot be the pitch; it is shipping. Second, "actual top-k" in TopK's dense path can only mean exact over the candidates the ANN surfaced, which is exactly the gap a certification status makes visible. The product wedge is the lower half of the table taken together, not any one row.

Open action: run TopK against a test corpus and check whether a combined BM25 + sparse `ORDER BY` returns documents that rank poorly under each component alone. That settles the certified-joint-top-k row empirically.

## Target architecture

One sparse executor serves every representation; the representation decides what can be certified. SPLADE and SMVE both land as sparse document vectors, so the two routes defined under Problem, Route A (learned sparse as the semantic leg) and Route B (multi-vector via sparse encoding) share the same postings, the same block-max summaries and the same pruning code. Dense vectors stay supported through a disk-resident ANN path with reported, not certified, recall.

&#91;embedded content: target architecture · 4 encoders, 1 sparse index, 1 executor, 3 outputs\]

Sparse encoders feed one posting index; the executor returns certified results for the indexed score, and hands candidates to an exact MaxSim stage when the source was multi-vector. The dense path is separate and reports its approximation.

Design rules the diagram implies:

- Scoring function: a nonnegative weighted sum, S = α·BM25 + β·sparse + γ·recency(d, t) + δ·evidence(d). Fixed per query, so block upper bounds U\_b = α·U\_b^BM25 + β·U\_b^sparse + γ·U\_b^prior + δ·U\_b^prior are valid and a block with U\_b ≤ S\_k is skipped safely. RRF and query-dependent normalization are not supported in the certified path.
- Static priors are indexed evidence streams, not post-hoc boosts. That is, not multipliers applied to an already-retrieved candidate list after the fact, which is how most engines handle recency or popularity and which can never surface a document the retrieval missed. A document with no matching terms but a high prior must still be discoverable, so priors carry per-block maxima and an ordered prior stream of their own. Under immutable generations their bounds are fixed at build time.
- Document IDs: stable logical IDs for the canonical log; physical ordinals per immutable segment, optimized for pruning and compression, with a mapping back. Global reordering is never required.
- Generations: segments are immutable; deletes and updates are tombstones applied as a filter at query time; block-max summaries never go stale.
- Filters: tenant is a collection boundary; metadata filters are bitmaps intersected during posting traversal, so a filtered query is exact within the filtered universe with no recall penalty.
- Encoder interface: the executor accepts precomputed sparse or dense representations; a managed precision profile binds a model version, its sparse encoding configuration and index parameters. The index-quality signal should be available as a training objective, following LightOn's regularized LateOn result.

## Guarantees

The engine certifies execution, never relevance. Every query response carries a certification status and, separately, a workload-level measured quality profile; a single `recall: 0.99` field with no definition is not offered.

| Claim | Can the engine provide it? | How |
| --- | --- | --- |
| Exact top-k for the indexed sparse hybrid score (BM25 + SPLADE + priors) | Yes | Valid block upper bounds, exhaustive-safe pruning, deterministic tie-breaking |
| Exact top-k within a metadata filter | Yes | Bitmap intersection during traversal |
| Top-k for the indexed score after aggressive ingestion-time pruning of sparse features | Yes for the pruned representation only | Needs bounded approximation error or an exact fallback to say more |
| Top-k under exact MaxSim when the source is multi-vector | No, estimated | SMVE is built from random projections; error is probabilistic, so the claim is (ε, δ) recall against exact MaxSim, measured empirically |
| Top-k under exact dense cosine | No, estimated | ANN recall calibrated at build time and reported per query |
| Human relevance recall | No | Reported as measured nDCG / recall on a labeled reference, per managed-model version |

Two caveats stay in the contract. Replacing dense vectors with SPLADE changes the ranking function; exactness is relative to the new one, and whether it ranks better is an empirical question (Experiment 2). And a score-approximation bound on SMVE does not translate into a top-k recall bound when documents have near-identical scores, so no formal (ε, δ) claim is made until the analysis justifies one.

## Hypotheses

Primary hypothesis (Experiment 1): at a fixed per-worker resident-memory budget, exact unified sparse retrieval over a disk-resident block-max index keeps steady-state query latency within about 2× an in-memory BMP baseline (BMP is Block-Max Pruning, the safe top-k algorithm for learned sparse inverted indexes from Mallia, Suel and Tonellotto, SIGIR 2024) at 100 million documents, at matched concurrency. Per-segment document ordering by learned-sparse similarity recovers most of the latency lost to disk residency without a custom hierarchy of resident block-max summaries.

Null hypotheses stated alongside it, each of which is a useful result:

- H0-A: plain mmap under a fixed memory cap is sufficient; a custom summary hierarchy adds no meaningful latency improvement.
- H0-B: learned-sparse document ordering does not recover enough pruning efficiency to pay for its index-construction and maintenance cost. Ordering must pay for itself in query latency, not in tighter-looking block statistics.
- H0-C: the mmap penalty is dominated by posting-list reads rather than block-max reads, so summary residency is not the lever at all.

Secondary hypotheses, tested in Experiments 2–4:

- H2: BM25 + SPLADE under one exact global threshold ranks better than BM25 + dense fused by RRF, and most of the gain comes from the representation, not from eliminating fusion loss.
- H3: SMVE-encoded multi-vector representations improve relevance over SPLADE at a storage cost that is acceptable, and the improvement holds as the corpus grows.
- H4: canonical-document deduplication and explicit scoping improve relevant-document recall on a memory workload more than any executor change does, and inferred scoping must fall back to the full corpus to avoid false negatives.

A fifth, exploratory: query characteristics (term count, semantic breadth), more than corpus size alone, determine when mmap becomes insufficient. If true, the eventual design is an adaptive summary cache keyed on query-term frequency, not a universal resident hierarchy.

## Experiment 1: disk-resident exact unified sparse retrieval under a fixed memory cap

Scope is frozen at configurations A–C; D is built only if B and C leave a measurable deficiency. The reference implementation is the PISA group's [BMP](https://github.com/pisa-engine/BMP) (Rust), extended with a unified BM25 + learned-sparse score, not a new search engine.

| Config | Index layout | Purpose |
| --- | --- | --- |
| A | Original in-memory BMP, unified score | Performance ceiling |
| B | Same structures, mmap on NVMe, `MADV_RANDOM` on summaries | OS paging cost under a memory cap |
| C | B + per-segment ordering by SPLADE-vector similarity | Recovery from locality |
| D | C + two-level block summaries, bounded resident tier | Incremental value of a custom hierarchy (conditional) |

Controls kept alongside: ingestion-order layout as the ordering baseline, and BP reordering if construction cost at 100M allows, because SPLADE's subword vocabulary and expansion weights do not reproduce BM25 term statistics exactly and the overlap should be measured.

**Corpus and queries.** MS MARCO v2 passages (about 138M, above the 100M target) encoded with a distilled SPLADE model (the corpus ships as raw text; the SPLADE encoding is ours to run and is step 1 of the critical path); TREC DL 2021/2022 judgments are available for the relevance arms later. Query sets at increasing term counts and semantic breadth, to test the exploratory hypothesis.

**Memory accounting.** Every configuration runs inside a cgroup v2 with `memory.max` at 2, 4 and 8 GiB per worker, excluding any model-inference service, including the worker's cache and all index metadata. Page cache is charged to the cgroup, so the cap is real. Measured: anonymous memory, mapped-file residency, major faults, disk reads, and CPU time in kernel. The thrash signature to watch is major faults climbing while throughput stays flat.

**Expected metadata size.** Block-max structures are sparse, not a dense term × block matrix. At 100M documents, blocks of 16 and roughly 2,000 distinct terms per block, the block-max payload is about 6.25M × 2,000 × 1.5 bytes ≈ 19 GB. A 256-document superblock tier is 1.2–7 GB depending on distinct terms per superblock (2,000–12,000), excluding alignment and auxiliary metadata. Coarser tiers also loosen bounds: different terms reach their maxima in different documents and the summed bound can exceed any real score, so compression efficiency (bytes per nonzero entry) and pruning efficiency (share of blocks eliminated) are reported separately per granularity. Size both from the real SPLADE index before designing D.

**I/O attribution.** Posting-list reads and block-max reads are instrumented as separate streams from day one. For 30–100-term expanded queries the postings are likely the bulk of the bytes; if so, summary residency is nearly irrelevant and ordering's value is postings compression and locality (H0-C).

**mmap traps controlled for.** Default readahead pulls 128 KB or more per fault and inflates random I/O several-fold, so summaries get `MADV_RANDOM`. Under concurrency, page-fault handling and TLB shootdowns are a kernel-side ceiling; if B fails the latency target with the SSD idle, the case for D is a buffer pool with its own eviction, not tighter bounds. NVMe queue depth is fixed per run (QD1 and QD32 reported separately).

**Load profile.** Cold cache and steady state, each under concurrent load; p50, p95 and p99 reported separately. The acceptance criterion is never met by warm-cache median latency.

**Acceptance criteria**

- [ ] Exact top-k equivalence against exhaustive sparse scoring, identical scores and deterministic tie-breaking, for every configuration
- [ ] 100M-document corpus under a fixed per-worker RAM budget
- [ ] Steady-state latency ≤ 2× the in-memory baseline at matched concurrency
- [ ] p99 and throughput measured under cold-cache and sustained concurrent load
- [ ] No growth in resident memory as the corpus grows from 10M to 100M
- [ ] Ordering recovers a stated fraction of the mmap gap, measured in latency, net of its construction cost

## Experiment 2: representation and fusion arms

The question is how much of any gain comes from a better semantic representation and how much from eliminating fusion loss. Four arms separate the two; a fifth is the industry baseline.

| Arm | Representation and retrieval | Question it answers |
| --- | --- | --- |
| A | BM25 + dense ANN, fused | Baseline |
| B | BM25 + SPLADE, fused, same additive weights as C | Does the sparse representation improve relevance? |
| C | BM25 + SPLADE, unified exact (Experiment 1 executor) | What does eliminating candidate truncation buy? |
| D | SPLADE alone | Does BM25 add anything once SPLADE encodes lexical matching? |
| RRF | BM25 + dense, RRF with a rank window | Conventional comparison point |

The B-versus-C control matters: both use the same scoring function and weights and differ only in candidate generation. Otherwise a gain could come from replacing RRF rather than from removing truncation. Arm D matters because SPLADE's vocabulary includes the lexical terms; if the BM25 leg adds nothing, the executor simplifies further.

Procedure: grow the corpus in steps (1M, 10M, 100M) while holding the query distribution and resource budgets constant. Evaluate with exact or high-recall scoring so the index is not credited for, or blamed for, what the representation did.

Measured per arm and corpus size: nDCG@10 and recall@k on labeled queries; top-k agreement with exhaustive scoring; candidate-set recall for the fused arms; block-pruning effectiveness; SSD read amplification; p95 and p99 latency; peak resident memory.

## Experiment 3: multi-vector via SMVE

Runs only after Experiment 1 passes, and reuses its executor unchanged: an SMVE-encoded ColBERT-style representation is just another sparse document vector. Storage cost is not a constraint for this program; query-time cost and recall against exact MaxSim are.

Arms: SPLADE (Experiment 2, arm C) against SMVE-encoded multi-vector with exact MaxSim rerank of the top candidates, at overfetch factors of 2×, 5× and 10× k. MUVERA is a dense fixed-dimensional encoding and does not enter the inverted-index executor; it is kept as a comparison representation through the ANN path.

Two results shape this experiment. SMVE approximates MaxSim through random projections, so recall against exact MaxSim is measured empirically and reported as the estimated tier, not certified. And LightOn's June 2026 result shows that MUVERA and SMVE degrade on modern late-interaction models unless the model is trained with a regularization signal from the compressed representation; so the arm is run with both an off-the-shelf model and a compatibility-trained one, and the gap between them is itself a result that informs the managed-model decision.

Measured: relevance gain over SPLADE as the corpus grows; recall against exhaustive MaxSim at each overfetch factor; query-encoding latency; index size and build time; p99 under load within the same memory cap as Experiment 1.

## Experiment 4: memory-workload retrieval

Deduplication and scoping may buy more on an AI memory workload than any executor change, and both are inputs to the executor rather than layers beside it.

**Canonical documents, preserved occurrences.** Duplicate content and repeated evidence are different things. Two memories stating the same fact are redundant for search but their timestamps decide whether the fact still holds and how often something happened. So: one canonical search document per near-duplicate group, carrying references to every underlying occurrence; the occurrences keep chronology and provenance. Occurrence count and recency then become the γ and δ priors in the scoring function, with per-block maxima so they prune safely.

**Explicit versus inferred scope.** An explicit constraint (a named entity, a date range the user gave) is a hard bitmap filter: exact within the filtered universe, no recall penalty. An inferred scope (an entity resolution or a time window the planner guessed) must support fallback or expansion, because a wrong guess excludes the answer entirely. Temporal and entity scopes come from the episodic store's structure and are passed to the search planner, not re-derived from embedding similarity.

Procedure: a synthetic memory corpus with controlled duplication rates and known entity and time structure, grown over simulated histories; queries labeled against the canonical facts. Measured: relevant-fact recall and latency with and without canonicalization; false-negative rate of inferred scoping with and without fallback; share of queries answered within the scoped partition.

## Product decisions

The engine is model-agnostic; a managed precision profile sits on top of it. Both modes share the executor and differ only in what can be promised.

|  | Bring-your-own encoder | Managed precision model |
| --- | --- | --- |
| Encoder ownership | Customer | Database provider |
| Input | Precomputed sparse or dense representations | Raw text and documents |
| Execution guarantees (exact top-k, bounded memory, filters) | Yes | Yes |
| Relevance characteristics | Customer-dependent | Benchmarked and versioned, never guaranteed |
| Model / index co-training | Not available | Supported; index quality is a training signal |
| Deployment | Any | Versioned encoder packaged for offline deployment: weights, tokenizer, licensing, runtime, GPU requirements |
| Use case | General hybrid database | Accuracy-sensitive AI retrieval |

The product wedge is the memory-bounded, continuously updatable retrieval engine with explicit execution guarantees, rich sparse representations, scoped retrieval and predictable resource behavior. The research wedge is exact top-k efficiency through hybrid-aware physical ordering and disk-resident score bounds. The first is a systems and integration problem; the second is the algorithmic contribution.

Query-time encoding for the managed mode needs GPU inference inside the deployment, with CPU inference as a slower fallback. For air-gapped customers that is a packaging requirement from day one, not a later concern. Both modes stay outside the first prototype.

Dense vectors remain a supported input through the disk-resident ANN path, so the general hybrid database objective is preserved; the precision mode is the higher-value product built on the same core.

## Risks and known traps

| Risk | Consequence | Mitigation |
| --- | --- | --- |
| TopK already executes combined BM25 + sparse expressions exactly | Certified-joint-top-k row disappears; wedge shrinks to memory bound, generations and reporting | Test their API against a corpus before the research framing is published |
| mmap fails for kernel reasons, not disk | D gets built for the wrong reason | Record CPU time in kernel, faults and reads separately; set `MADV_RANDOM`; fix queue depth |
| Postings, not summaries, dominate I/O | Summary hierarchy is irrelevant | Separate I/O streams from day one (H0-C) |
| Superblock bounds too loose to prune | A resident tier that fits in RAM but eliminates nothing | Report pruning efficiency per granularity, independent of compression |
| SPLADE-only ordering does not transfer to BM25 postings | Ordering benefit overstated | Keep ingestion-order and BP baselines |
| SPLADE trails strong dense or multi-vector models on relevance | Route A is a dead end for precision mode | Experiment 2 arm A as baseline; Experiment 3 as the fallback route |
| Off-the-shelf multi-vector models degrade under SMVE | Managed model must be co-trained, raising cost | Run both model variants in Experiment 3; decide model ownership on the gap |
| Score calibration between BM25 and sparse drifts with corpus size | A new source of accuracy decay | Weights fixed per query; drift measured in Experiment 2 across corpus sizes |
| Prior-dominated documents never discovered by term traversal | Exactness claim is false for S | Priors indexed as their own ordered stream with per-block maxima |
| Encoding 138M passages with SPLADE | Long pole for Experiment 1 | Start encoding before executor work; order of a GPU-day or two with a distilled model |
| Air-gapped deployment of the managed encoder | Precision mode unsellable to those customers | Package weights, tokenizer, runtime and GPU requirements as a versioned bundle |

## Critical path and next steps

The corpus is the long pole; the executor prototype is small by comparison. Order of work:

1. Start SPLADE encoding of MS MARCO v2 passages now; shard the output for segment builds.
2. Run TopK against a test corpus to settle the certified-joint-top-k question (Competitive baseline, open action).
3. Extend PISA BMP with the unified BM25 + sparse score and the exhaustive reference scorer; validate exact equivalence at 1M documents (config A).
4. Build the cgroup harness with separate posting and summary I/O counters, `MADV_RANDOM`, fixed queue depth, cold and steady-state runs.
5. Configs B and C at 10M, then 100M; report against the acceptance criteria.
6. Decide D from the numbers. Decide Experiments 2–4 ordering from H0-A, H0-B and H0-C.

Decisions deferred until Experiment 1 reports: summary hierarchy design, SMVE and MaxSim stage, prior streams, encoder ownership, production indexing.

## References

- Mallia, Suel, Tonellotto. [Faster Learned Sparse Retrieval with Block-Max Pruning](https://arxiv.org/abs/2405.01117), SIGIR 2024; [PISA BMP implementation](https://github.com/pisa-engine/BMP)
- Weller et al. [On the Theoretical Limitations of Embedding-Based Retrieval](https://arxiv.org/abs/2508.21038), 2025
- Dhulipala et al. [MUVERA: Multi-Vector Retrieval via Fixed Dimensional Encodings](https://arxiv.org/abs/2405.19504), 2024
- Scheerer et al. [WARP: An Efficient Engine for Multi-Vector Retrieval](https://arxiv.org/abs/2501.17788), 2025
- Spisak, Galovic. [SMVE: Multi-Vector Retrieval That Just Works](https://www.topk.io/blog/20260311-smve-multi-vector-retrieval), TopK, March 2026
- TopK docs: [True Hybrid Search](https://docs.topk.io/guides/true-hybrid-search), [Sparse vector search](https://docs.topk.io/guides/sparse-vector-search)
- LightOn. [Multi-vector retrieval now on the infrastructure you already run](https://lighton.ai/lighton-blogs/multi-vector-retrieval-now-on-the-infrastructure-you-already-run), June 2026
- Bruch, Nardini, Rulli, Venturini. Bridging Dense and Sparse Maximum Inner Product Search, ACM TOIS 2024
- Fagin, Lotem, Naor. Optimal Aggregation Algorithms for Middleware (the Threshold Algorithm), 2001
- Crotty, Leis, Pavlo. Are You Sure You Want to Use MMAP in Your DBMS?, CIDR 2022
- Chen et al. SPANN: Highly-efficient Billion-scale Approximate Nearest Neighbor Search, NeurIPS 2021; Subramanya et al. DiskANN, NeurIPS 2019

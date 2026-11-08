---
status: accepted
---
# IVF lists hold 64-byte PQ codes of the raw vectors, reranked 12 deep

Each IVF list entry held a 1 KiB SQ8 code per 1024-dim vector. On the 10M Linux soak the vector clause read about 450 MB per query, `Codebook::code_distance` was 49% of searcher CPU and the pread copy of list bytes 26%, and vector p99 reached about 1 s (thoth-ng-3a1, thoth-ng-0n2). A query probes `nprobe` 24 of 256 lists per Segment, about 10% of the Shard's codes.

The lists now hold product-quantization codes (thoth-ng-r46). A vector of `dims` is cut into `m = 64` subspaces of contiguous dimensions (16 each at 1024 dims), and each is coded as the nearest of 256 centroids, so a code is 64 bytes. A query builds one table of 64 × 256 terms per Codebook and scores a code by summing the 64 entries it picks (asymmetric distance, ADC): squared L2 terms for L2, inner products for inner product and cosine. Training runs the engine's k-means once per subspace over the same sample as the coarse centroids, after them, on the same threads and within the same worker share. `vector.rerank_factor` goes from 4 to 12, since PQ distances are coarser.

Codes are of the raw vector, never of its residual to the list centroid. The index-design ADR (0011, thoth-ng-unp) needs codes that do not depend on a list: an SPFresh-style index splits and merges lists, and DiskANN has none. Residual codes would be re-encoded on every split and could not serve a graph. On the soak's data raw codes also recalled better (below).

## Measurements

`thoth-bench/examples/ivf_recall.rs` with `PQ=32,64,128`: the soak's vectors (16 latent dims mapped into 1024, noise 0.1), 256 lists trained by the engine's k-means on 8,192 sampled rows, the engine's `Pq` and `adc`, 100 fresh queries against exact neighbours, on an M3 Max shared with other jobs. Recall@10 after rerank against raw vectors, at rerank factor 4 / 8 / 12 / 16:

| N | codes | nprobe 16 | nprobe 24 (default) | nprobe 32 |
|---|---|---|---|---|
| 1M | SQ8 (1,024 B) | 0.934 (any) | 0.972 (any) | 0.987 (any) |
| 1M | PQ 32 (32 B) | 0.804 / 0.883 / 0.911 / 0.922 | 0.822 / 0.910 / 0.942 / 0.960 | 0.828 / 0.921 / 0.956 / 0.973 |
| 1M | PQ 64 (64 B) | 0.907 / 0.931 / 0.934 / 0.934 | 0.939 / 0.965 / 0.972 / 0.972 | 0.952 / 0.980 / 0.987 / 0.987 |
| 1M | PQ 128 (128 B) | 0.934 (from 4) | 0.972 (from 4) | 0.987 (from 4) |
| 4M | SQ8 | 0.947 (any) | 0.978 (any) | 0.990 (any) |
| 4M | PQ 32 | 0.761 / 0.882 / – / 0.930 | 0.775 / 0.905 / – / 0.957 | 0.782 / 0.909 / – / 0.967 |
| 4M | PQ 64 | 0.889 / 0.939 / 0.944 / 0.944 | 0.914 / 0.969 / 0.975 / 0.975 | 0.922 / 0.981 / 0.987 / 0.987 |
| 4M | PQ 128 | 0.944 / 0.947 / – / 0.947 | 0.975 / 0.978 / – / 0.978 | 0.987 / 0.990 / – / 0.990 |

Residual PQ (codes of the vector minus its list centroid, a table per probed list) reconstructed better (mean squared error 229 against 384 at m 64) but recalled worse at every m: at nprobe 24, rerank 16, 0.881 (m 32), 0.951 (64), 0.972 (128) at 1M and 0.941 (64), 0.977 (128) at 4M. Neighbours in different lists get uncorrelated residual errors, while raw codes of near vectors err alike.

Cost on one core: scoring a code 13–15 ns at m 64 (29–31 at 128, 7–9 at 32) against 400–470 ns for SQ8, about 30x less; a query's table about 20 µs; encoding a vector (a table and an argmin per subspace) 19 µs. Training the 64 subspaces takes about 0.9 s on 16 threads.

So m 64 and rerank factor 12: within 0.003 of SQ8 at every measured nprobe and N (equal at 1M), at 1/15 of the list bytes. Rerank 16 measured the same as 12; 8 lost 0.007–0.009.

*Amended 2026-11-08 (thoth-ng-26c):* the default rerank factor is 16. On the real Cohere set recall@10 plateaus near 0.972 at 12 whatever the nprobe, while 16 reaches 0.97 at nprobe 96 to 128 for a third more frame reads (ADR-0011, thoth-ng-2o5).

## Considered options

- m 128 at rerank 4: matches SQ8, but twice the bytes and scoring CPU of m 64, and encoding was twice as slow before the table kernel was blocked. Rerank 12 costs 80 more Put reads per query than 4, small next to 1 GB fewer list bytes.
- m 32: 0.02–0.03 below SQ8 even at rerank 16.
- Residual PQ: excluded by ADR 0011, and worse here.
- Fast-scan PQ (4-bit codes, SIMD shuffles over 16-entry tables): faster again, but a different code and table layout. Not needed for the gate.
- A config knob for m: not needed. The Codebook stores its `m`, so a later trainer can choose another without a format change.

## Format and old data

The Codebook body's former reserved word is now `subquantizers u32`, and the lists footer's former reserved `u16` is `subquantizers`: 0 means SQ8 codes of `dims` bytes, the layout every Codebook and lists file had before, and 1 or more means PQ codes of that many bytes with `dims × 256` PQ centroid floats in the Codebook. `FORMAT_VERSION` is not bumped: it is global, and a bump would refuse every Pack. The old golden fixtures stay as they are and still decode; `codebook_pq.hex` and `ivf_lists_pq.hex` pin the new layout.

SQ8 data stays readable until rebuilt: an installed SQ8 Codebook keeps building and serving SQ8 lists, and the next training writes a PQ Codebook whose install makes every Segment stale, as any version change does. Until each Segment is rebuilt its SQ8 lists are probed with the SQ8 Codebook, which the manifest keeps listed (thoth-ng-8jg), so no Segment is exact-scanned in between. Refusing the old layout instead would turn every Segment into an exact scan, or a rollback, until a retrain.

## Consequences

- Per query at 10M, nprobe 24: about 1M codes probed, 68 MB of list entries instead of about 1 GB, and about 15 ms of code scoring on one core instead of about 450 ms; 120 candidates reranked from the Packs instead of 40. The `ivf_lists` footprint falls from about 10 GB to about 0.7 GB at 10M.
- Codes scanned still grow linearly with the Shard at a fixed list count (thoth-ng-0n2).
- On data whose neighbours differ by isotropic high-dimensional noise, PQ ranks candidates poorly: on the engine test's clustered data (noise 1.8 per dimension in 1024) recall@10 stays near 0.91 whatever nprobe. Real embeddings and the soak's vectors have low intrinsic dimension, where m 64 matches SQ8.
- Encoding adds about 19 µs per vector to each list build and rebuild, beside about 25 µs of list assignment at 256 lists. Merges copy codes and encode nothing.
- A Codebook of 1024 dims holds 1 MiB of PQ centroids beside its coarse centroids, within `memory.ann_cache_bytes`.
- `vector.sq8_clip_fraction` is gone: nothing trains SQ8 any more.

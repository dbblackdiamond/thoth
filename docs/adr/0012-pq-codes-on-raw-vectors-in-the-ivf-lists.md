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

*Amended 2026-11-17 (thoth-ng-o1qu.4, format change approved by the owner; nothing deployed):* codes are 4-bit, 160 subspaces at 1024 dims (`PQ_SUBQUANTIZERS`, capped at dims), scored by fast scan. At 20M on plexsrv the vector clause was the slowest of a hybrid search (p50/p99 50/79 ms, ~93 ms CPU, ~1.5M codes scored per clause), and ADC was about 55% of its CPU at 40M on the droplet: a scalar lookup per subspace from a 64 KiB f32 table, ~56–62 ns a code there.

- **Tables in bytes.** A query's f32 table is rounded to bytes (`pq::Lut`): each row keeps its own minimum as a bias and every row shares one step, the widest row's span over 255 levels (fewer past 257 subspaces, so `m` entries sum within a u16). One step keeps the byte sum linear in the f32 sum, so codes from several Codebooks still compare in one heap; a sum is off by at most `m × step / 2`. Rerank against raw vectors is unchanged, so only which candidates reach it can change. Alone, with the 8-bit codes (commit 5a1dfd2), it changed recall@10 by at most 0.001 and cut a code's scoring only 14% on the i7-10750H (36.2–37.8 to 31.1–32.0 ns, 32 KiB L1) and not at all on the M3 Max (128 KiB L1): the scalar lookups, not the table's cache misses, set the cost.
- **4-bit codes, blocks of 32.** Each subspace has 16 centroids, a code is `m` nibbles. A PQ list is its keys, then its codes in blocks of 32 (`pq::pack_block`): per subspace 16 bytes, code `i`'s nibble in the low half of byte `i` and code `i + 16`'s in the high half. A table row of 16 bytes is one register, so one load, two byte shuffles and four widening adds score a subspace for 32 codes into u16 lanes (`Lut::scan`): `vqtbl1q_u8` on aarch64; on x86-64 with AVX2 (detected at run time; a scalar loop otherwise) `vpshufb` looks up two subspaces at once and bytes widen by mask and shift into even and odd lanes, since unpacks would share the one shuffle port with the lookups. On the i7-10750H (1M Cohere, m 160, two rounds back to back) an SSSE3 kernel with unpacks scored 9.1–10.7 ns a code from cache and 10.9–12.3 streaming from memory, the AVX2 one 5.4–5.5 and 7.8, against 31–32 ns for the 8-bit scalar sum (step 1) and 36–38 for the f32 one before.
- **m 160.** 16 centroids need more subspaces than 256 did. 10M Cohere, 2,048 lists, serial, recall@10 at rerank 12 / 16 / 32 (`ivf_recall` with `PQ=`; nprobe 64, then 128):

| codes | bytes | nprobe 64 | nprobe 128 | ns per code (M3 Max) |
|---|---|---|---|---|
| 8-bit, m 64, f32 table (before) | 64 | 0.948 / 0.957 / 0.971 | 0.963 / 0.972 / 0.986 | 13.3 scalar |
| 8-bit, m 64, byte table | 64 | 0.948 / 0.958 / 0.970 | 0.962 / 0.972 / 0.986 | 14.3 scalar |
| 4-bit, m 64 | 32 | 0.808 / 0.840 / 0.896 | 0.815 / 0.849 / 0.907 | 1.18 in blocks |
| 4-bit, m 128 | 64 | 0.942 / 0.953 / 0.968 | 0.957 / 0.968 / 0.983 | 2.80 in blocks |
| **4-bit, m 160** | **80** | 0.957 / 0.962 / 0.972 | 0.971 / 0.977 / 0.987 | 3.27 in blocks |
| 4-bit, m 192 | 96 | 0.965 / 0.969 / 0.973 | 0.980 / 0.984 / 0.989 | 4.09 in blocks |

  m 160 is the fewest measured that recalls at least what the 8-bit codes did at every rerank depth and nprobe, at ~4x less scoring time per code; m 128 keeps the bytes but loses 0.003–0.006. An entry grows from 68 to 84 bytes (ordinal and code), plus at most a padded block per list (2.5 KiB at m 160); a query's table builds in ~3 µs instead of ~20.
- **Format.** Codebook flag bit 1 says 4-bit PQ (`dims × 16` centroid floats) and is set exactly when `subquantizers` is 1 or more; lists footer flag bit 1 says blocked PQ lists, likewise. A Codebook or lists file of the 8-bit codes has the bit clear and is refused (`Malformed`, naming the change): no migration, data directories from before are deleted and reindexed. SQ8 Codebooks and lists (`subquantizers` 0) keep their layout and still read. `FORMAT_VERSION` is not bumped, for the reason above; `codebook_pq.hex` and `ivf_lists_pq.hex` were regenerated, their CRCs computed independently.
- **Rerank factor stays 32.** On top of m 160, rerank 16 recalls 0.977 against 0.987 at nprobe 128 and 0.962 against 0.972 at 64 (10M Cohere, above): 0.010 lower, ten times the largest change the byte tables made (0.001), so not within noise. It halves the rerank's reads (1M soak on everest, lingering: 160 against 320 candidates, 466 against 931 KB of Pack frames per clause, vector clause CPU 10.5 against 12.9 ms); the soak's own recall@10 is 1.000 at both, saturated on its low-rank vectors. Left at 32 (thoth-ng-o1qu.4).
- **Measured in the engine.** 1M soak on everest (i7-10750H, default config), lingering after ingest, step 1 against m 160 (both rerank 32): vector clause CPU 22.6 to 12.9 ms, wall 12.6 to 6.0 ms, vector p50 10.5 to 5.7 ms; over docs 750k-1M under ingest 29.7 to 14.2 ms CPU, p50 16.0 to 8.9 ms; resident lists peak 81 to 99 MB (+22%).
- **Not done.** The coarse step (each query against every list centroid in f32, ~2M multiply-adds at 2,048 lists) stays as it is: it is a few percent of a clause. A filtered probe now scores a list's every code before dropping non-matches, which costs nothing for PQ blocks and is accepted for the SQ8 lists that remain. A merge reads each input list whole (~0.8 MB at most per list at 20M), since codes are no longer contiguous per entry.

## Considered options

- m 128 at rerank 4: matches SQ8, but twice the bytes and scoring CPU of m 64, and encoding was twice as slow before the table kernel was blocked. Rerank 12 costs 80 more Put reads per query than 4, small next to 1 GB fewer list bytes.
- m 32: 0.02–0.03 below SQ8 even at rerank 16.
- Residual PQ: excluded by ADR 0011, and worse here.
- Fast-scan PQ (4-bit codes, SIMD shuffles over 16-entry tables): faster again, but a different code and table layout. Not needed for the gate. (Adopted 2026-11-17, amendment above.)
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

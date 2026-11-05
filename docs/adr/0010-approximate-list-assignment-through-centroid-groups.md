---
status: accepted
---
# From 1,024 lists, vectors are assigned through groups of centroids, approximately

Assigning a vector to its IVF list compared it with every centroid: `nlist × dims` per vector at every build, rebuild and k-means round, about 0.12 µs per list per 1024-dim vector on one core. At 256 lists that was already half the Segment reader's CPU (thoth-ng-vef). Growing the list count with N (thoth-ng-0n2) made build CPU quadratic in N, so it waited on a sublinear assign (thoth-ng-7oh).

From 1,024 lists, `Codebook::assign` now groups the centroids by a short k-means of the centroids themselves, `sqrt(32 × nlist)` groups, and compares a vector only with the centroids of the 32 groups whose means are nearest. That is about `2 sqrt(32 nlist)` distances instead of `nlist`. A vector whose nearest centroid sits in a group it does not visit takes the nearest one it visits. The groups derive from the centroids alone. They are rebuilt deterministically when a Codebook is first used for assignment and are never stored, so the Codebook format is unchanged and older Codebooks get them too. Queries still rank every centroid (`nearest_lists`): that costs `nlist × dims` once per query, small next to the lists it probes. k-means' assignment step goes through the same groups, on the training's thread plus the free indexing cores.

Measured on the soak's vectors (16 latent dims in 1024; `thoth-bench/examples/ivf_recall.rs`, an M3 Max shared with other jobs, per vector per core; costs at 500k vectors, 16,384 at 1M; recall at 1M, 4,096 at 4M):

| lists | flat µs | grouped µs | speedup | not the nearest list | recall@10 cost, any nprobe |
|---|---|---|---|---|---|
| 1,024 | 95 | 44 | 2.1x | 1.7–2.1% | ≤ 0.001 |
| 2,048 | 220 | 71 | 3.1x | 2.6–3.2% | ≤ 0.004 |
| 4,096 | 405 | 116 | 3.5x | 3.5–3.8% | ≤ 0.005 |
| 8,192 | 1,156 | 399 | 2.9x | 4.1% | not measured |
| 16,384 | 3,195 | 641 | 5.0x | 4.9% | ≤ 0.005 |

Groups are uneven, so the cost is above the `2 sqrt(32 nlist)` distances of equal groups: the nearest groups tend to be the large ones.

## Considered options

- Visiting 8 or 16 groups: 18% and 7% of vectors off their nearest list at 1,024 lists. At 8 that cost up to 0.03 recall.
- Listing each centroid in its 2 or 3 nearest groups: misses fall faster per group visited, but the cost per miss avoided is about the same as visiting more groups.
- Exact pruning by the triangle inequality, with each centroid's distance to its group mean: in 1,024 dimensions it pruned almost nothing. It computed 939 of 1,024 centroids.
- A blocked kernel (four centroids per pass over the vector, precomputed `|c|²`): only 10–15% faster, slower at 4,096 lists. One vector streams every centroid from cache or memory either way, so the loop is bound by bandwidth, not arithmetic. It would also change exact L2 order at near ties. Not taken.
- Storing the groups in the Codebook (a format version): saves rebuilding them on load, about 0.05 s at 1,024 lists and 3 s at 16,384, at the cost of a format change. Not needed yet.

## Consequences

- A few percent of vectors live in a near but not the nearest list. Recall at a given nprobe drops by at most about 0.005 on the soak's data; data with less structure may lose more.
- The first `assign` on a Codebook of 1,024+ lists builds its groups on that thread: about 0.05 s at 1,024 lists, 0.4 s at 4,096 and 3 s at 16,384. In k-means this repeats every round on one thread.
- The groups count toward the Codebook's heap bytes (`sqrt(32 nlist) × dims × 4` plus the list ids) whether built or not, so the ANN cache budget holds them.

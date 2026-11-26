# Vector search primer: lists, nprobe, SQ8, PQ64, rerank, recall@10

A plain explanation of the terms used in the vector-index work (ADR-0010, ADR-0011, ADR-0012),
with the 10M Cohere measurement of 2026-11-06 as the worked example. The numbers below are
that measurement's settings (256 lists, `nprobe 24`, rerank 12). Since ADR-0011's C was
integrated (thoth-ng-26c, 2026-11-08) the engine's list count follows the Collection up to 2,048
lists, probes 64 of them and reranks 16 × k candidates; the mechanisms are the same.

## The problem

Each document has a vector of 1,024 numbers (4 KB). A vector search means "find the 10
documents whose vectors are most similar to the query's vector". Comparing the query with all
10M vectors means reading 41 GB per search, which is far too slow. Every term below is part of
a shortcut that does much less work and accepts that it will sometimes miss.

## IVF lists and `nprobe`: search only part of the data

- When the index is built, the vectors are grouped into 256 clusters of similar vectors, called
  *lists*. Each list has a centre point, its *centroid*. At 10M that is about 39,000 vectors
  per list.
- At search time, the query is compared with the 256 centroids, and only the closest few lists
  are searched. `nprobe` is how many.
- `nprobe 24` searches 24 of 256 lists: about 9% of the data, roughly 940,000 vectors instead
  of 10M.
- The cost: a true neighbour near the edge of a cluster may be in a list that was not searched.
  A higher `nprobe` misses less but does more work.

## `SQ8` and `PQ64`: compress the vectors so the searched part fits in RAM

Even 940,000 full vectors is 3.8 GB per search. So the index keeps a compressed copy of every
vector in memory and compares the query with those.

- **SQ8** (scalar quantization, 8 bits): each of the 1,024 numbers is rounded to one byte, so
  1 KB per vector (4x smaller). Almost lossless, but 100 GB of RAM at 100M documents, far over
  the 16 GiB budget.
- **PQ64** (product quantization, 64 parts): the 1,024 numbers are cut into 64 chunks of 16.
  Each chunk is replaced by the one-byte id of the closest of 256 typical chunk shapes learned
  from the data. 64 bytes per vector (64x smaller than the original), so 6.4 GB at 100M. The
  cost: similarity scores become approximate, so the ranking from PQ codes is a bit wrong.

## `rerank`: fix PQ's mistakes with a few exact checks

PQ narrows the list, then exact scores make the final call. With `rerank 12` and 10 results
wanted, the index:

1. takes the 120 best candidates by PQ score;
2. reads those 120 full vectors from disk (about 480 KB) and computes their exact scores;
3. returns the true best 10 among them.

A larger factor catches more of the cases PQ ranked wrongly, but each search reads more from
disk: rerank 16 means 160 vectors. Per search, not per Shard: a search of several Shards takes
the 120 best of all their candidates, PQ scores comparing across them (one Codebook per
Collection), and reads each from its own Shard.

## `recall@10`: how many of the right answers we found

- For each of the 1,000 test queries, the ground-truth files (`gt-ip-k10-*.ibin`, computed by
  brute force with `examples/vector_truth.rs`) hold the true 10 nearest documents.
- recall@10 is the share of those 10 that the index actually returned, averaged over all
  queries.
- 1.0 means it always found all 10; 0.950 means it found 9.5 of the 10 on average.

It measures the index against exact search only, not whether the results are relevant to a
person: the Cohere test queries are Wikipedia passages, not real search queries.

## Worked example: 0.950 at 10M

Measured 2026-11-06 with `examples/ivf_recall.rs` on the first 10M English rows of the Cohere
Wikipedia set (`FBIN=... PQ=64`), with the engine's settings: 256 lists, `nprobe 24`, PQ64,
rerank 12. It breaks down into two losses:

| Step | Recall left | Lost here |
|---|---|---|
| Searching only 24 of 256 lists ("SQ8" column, since SQ8 is almost lossless) | 0.979 | 0.021 to neighbours in lists not searched |
| PQ compression, even after reranking 120 candidates | 0.950 | another 0.029 |

So PQ compression costs more than searching only part of the lists, which is why rerank 16
(fixing more of PQ's ranking errors) brings it back to 0.961.

Recall@10 at 10M on that data:

| Lists | nprobe | Ceiling (SQ8) | PQ64, rerank 12 | PQ64, rerank 16 |
|---|---|---|---|---|
| **256 (engine today)** | **24** | 0.979 | **0.950** | 0.961 |
| 256 | 32 | 0.986 | 0.957 | 0.968 |
| 256 | 64 | 0.996 | 0.965 | 0.977 |
| 1024 | 32 | 0.966 | 0.941 | 0.949 |
| 1024 | 48 | 0.979 | 0.953 | 0.961 |
| 1024 | 64 | 0.985 | 0.959 | 0.967 |

## Why 0.950 is a concern

The recall target in ADR-0011's decision rule is 0.95, and this measurement sits exactly on
it, on a static, unfiltered dataset. Updates and deletes, and filters such as "only documents
from tenant X", have both lowered recall in earlier tests, so the real-world number would
likely be below 0.95. The next index design has to buy back margin: a higher rerank, more
probes, or better compression.

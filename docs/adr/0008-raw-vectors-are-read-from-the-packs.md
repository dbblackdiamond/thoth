---
status: accepted
---
# Raw vectors are read from the Packs; there is no raw-vector Projection

Every Put's f32 vectors were written a second time into `derived/vectors/*.vec`, a Projection rerank read one row at a time. At 10M documents of 1024 dims that copy was 36% of the on-disk footprint and 18% of the bytes written (thoth-ng-9ko). We dropped it. Rerank, exact scans and exact filtered comparisons read each Put from its Pack through the block cache, and training and vector list builds and rebuilds read the Packs, as every other build already does.

We measured before choosing (thoth-ng-gfb, 1M documents, about 12 GB on disk against a 1 GiB engine budget). Reranking from the Packs kept recall@10 equal and search p99 the same, 86.8 ms against 87.4 ms: ANN time is the list probe, and a cached Pack block is no slower than a Projection row read, which opened the file each time. A contiguous filter of 2,000 matches got 5x faster, a filter of 4,096 scattered matches 1.5x slower at p99 (112 ms against 76 ms).

## Considered options

- Keep the Projection as f16 or bf16: recall@10 0.9992 and 0.9918 for half the bytes. Not needed, since the Packs cost nothing in recall.
- Rerank on the SQ8 codes already in the IVF lists and read only the final k from the Packs: recall@10 fell to 0.924.
- A row-addressable vector section inside each Pack: not needed at these latencies, and it would change the Pack format.

## Consequences

- `vector.exact_filter_max_decode_bytes` is gone. It capped the Projection chunks an exact filtered search decoded; now each match costs one Put read through the bounded block cache, and `vector.exact_filter_max_docs` alone bounds the work.
- Training and exact scans read every Put through the block cache, so they can evict blocks that point reads and rerank keep hot.
- A Put that compaction dropped has no vector left. It was dead (CC2), so searches drop it.

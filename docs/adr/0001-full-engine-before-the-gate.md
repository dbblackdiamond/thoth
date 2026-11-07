---
status: accepted
---
# Phase 1 is the full engine, not the canonical-layer fence

The v0.3 design doc fences Phase 1 to the canonical log, directories, manifest and `get(pk)`, to protect the first release from slipping. We decided instead that the first gate covers the whole read and delete surface: projections, BM25 with multi-field scoring, filters, IVF/SQ8 vector search, hybrid RRF, visibility generations, delete-by-filter, canonical compaction and online schema backfill. The reason is that the premise under test, "resident memory is disconnected from corpus size", can only be falsified by the search structures; a gate on `get(pk)` alone would pass trivially. Delivery still follows the doc's ADR order, and the gate harness runs after every layer so a memory slope is attributed to the layer that introduced it.

## Consequences

- The gate workload is concurrent ingest, upserts, `get`, BM25, ANN, hybrid and periodic delete-by-filter at 512 MiB, 1 GiB and 4 GiB engine budgets, to 100M documents.
- Pass criteria are memory and correctness, not throughput: RSS under cap, near-zero per-pool memory slope against N, flat `get` p99, text, vector and hybrid search p99 under an absolute limit (300 ms by default, thoth-ng-xh0), zero write-stall seconds, zero reference-model mismatches, and an ANN recall@10 of at least 0.95 against exact neighbours (thoth-ng-88a). The soak's vectors come from a low-dimensional latent space, as real embeddings do, since no ANN index can be sublinear at high recall on high-dimensional isotropic data.

---
status: accepted
---
# Delete-by-filter resolves "live at S" with the current PK directory

A `DeleteByFilter` targets revisions live at its snapshot cut S, but the PK directory keeps no history. It does not need one. Every matching revision with `put_seq ≤ S` is deleted, dead now or not: one that was superseded or deleted after S may be dead without being excluded yet (its upsert's exclusion waits for the Segments to cover the successor), and excluding an already-excluded revision again is harmless; one with `put_seq > S` is never touched. This is exact for every case the design doc enumerates and avoids a versioned directory. Resolution uses filter indexes on Segments covering `≤ S` and scans projections for any uncovered range; resolved DocKeys are logged as `DeleteDocKeys` chunks and published as a new visibility generation.

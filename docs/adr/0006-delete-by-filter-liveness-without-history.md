---
status: accepted
---
# Delete-by-filter resolves "live at S" with the current PK directory

A `DeleteByFilter` targets revisions live at its snapshot cut S, but the PK directory keeps no history. It does not need one. A matching revision with `put_seq ≤ S` is deleted if it is not dead now; one that was superseded or deleted after S is already dead, so excluding it again is harmless; one with `put_seq > S` is never touched. This is exact for every case the design doc enumerates and avoids a versioned directory. Resolution uses filter indexes on Segments covering `≤ S` and scans projections for any uncovered range; resolved DocKeys are logged as `DeleteDocKeys` chunks and published as a new visibility generation.

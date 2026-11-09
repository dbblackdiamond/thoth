---
status: accepted
---
# Delete-by-filter resolves "live at S" with the current PK directory

A `DeleteByFilter` targets revisions live at its snapshot cut S, but the PK directory keeps no history. It does not need one. Every matching revision with `put_seq ≤ S` is deleted, dead now or not: one that was superseded or deleted after S may be dead without being excluded yet (its upsert's exclusion waits for the Segments to cover the successor), and excluding an already-excluded revision again is harmless; one with `put_seq > S` is never touched. This is exact for every case the design doc enumerates and avoids a versioned directory. Resolution uses filter indexes on Segments covering `≤ S` and scans projections for any uncovered range; resolved DocKeys are logged as `DeleteDocKeys` chunks and published as a new visibility generation.

Each chunk also carries each DocKey's Primary key (ds2.39, owner decision 2026-11-08). The writer holds a job's keys in the PK directory until its `DeleteJobDone`, then retires each key the directory still names at or below the job's DocKey, unless the job aborted: the directory stops naming job-deleted revisions, so compaction reclaims their Puts and a directory rebuilt from the log names none of them. Reading each index match's Put once for its key costs a point read per match, not a scan; the alternatives were partial job visibility to `get` (retire at each chunk) or reclaiming job-deleted Puts only in merges with the oldest Pack.

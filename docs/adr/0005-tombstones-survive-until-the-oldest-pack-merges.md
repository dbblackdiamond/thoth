---
status: accepted
---
# A DeleteById tombstone is dropped only when the oldest Pack is in the merge

Canonical compaction merges seq-adjacent Packs only, using the PK directory as its liveness oracle (inputs must have max Seq at or below `pk_directory_seq`). A superseded `Put` can be dropped in any merge, because the newer `Put` is itself the proof. A `DeleteById` cannot: an older `Put` for the same key may live in a Pack outside the merge, and a from-scratch rebuild of the PK directory from Packs would resurrect it. So tombstones are carried forward and dropped only in a merge whose input includes the shard's oldest Pack. This is the LevelDB rule; a tombstone costs a key plus 12 bytes, so carrying it is cheap.

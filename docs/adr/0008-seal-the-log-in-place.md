---
status: accepted
---
# A seal turns the active log into its Pack in place

The design doc lays a Pack out as independently checksummed compressed blocks, so a seal read the whole active log and wrote it again as LZ4 blocks. On the 10M soak (thoth-ng-9ko) that rewrite was 5849 B/doc on top of the log's 6052 B/doc, 45% of the filesystem writes, for a 3.4% LZ4 gain: 4 KiB of each ~5 KiB Put is a random-looking f32 vector. Device write bandwidth bounds the time to settled on the Linux host, so the rewrite was the largest cost we could remove.

A seal now writes no frame. The active log's header already names a new block codec id, 3, "unblocked": the Pack body is the log's frames as the writer appended them. The seal reads the frames once to cut their blocks by the usual rules (L8) and count the footer, appends the footer to the log, writes the `.dir`, and renames the log from `docs/sealing.log` to `segments/doc-N.pack`. An unblocked block has no header: it is a run of whole frames that exists only as a `.dir` entry, every frame carries its own two CRCs, and a block read keeps the whole frames from its offset up to the format's block target max (or the one oversized frame there), stopping at the next entry. So the `.dir`, the block cache, point reads, replays and compaction keep working on blocks; only how a block's bytes are found changes.

Compaction still writes blocked Packs with `pack.block_codec`: it rewrites anyway, so compressing there costs no extra write. Since thoth-ng-dcg it keeps a block compressed only if that saves at least 1/8 of it, and gives a raw block a frame table (F12), so gets and rerank read a compacted Put's frame alone too: lz4 saved 7.1% of the soak's blocks and 3.9% of Cohere wiki's, against a whole 64-256 KiB block read per get or candidate.

Not done: zstd. On soak-shaped documents (Zipfian text payload + 1024 f32), zstd-3 on 64 KiB blocks saves 12% where LZ4 saves 4%, and nearly all of it is the payload text (payload alone: zstd-3 keeps 46%, LZ4 72%). Getting it on sealed Packs needs either a rewrite, which is what this removes, or compression before the log append, which is a payload encoding (F7 allows a new `payload_encoding`) rather than a Pack layout; it is left as a follow-up.

## Consequences

- A sealing log may end in a footer, or part of one, after a crash between the footer and the rename; open accepts at most a footer's bytes past the last Batch and the next seal cuts them. Damage to the Batches cannot pass as such a tail, because the sealing log's Seqs must meet the active log's (M4).
- The rename crosses directories. A filesystem may keep both names until both are synced; open then finds the Pack covering the sealing log's Seqs and removes the sealing name.
- With no block headers, a single frame is found through the `.dir`: it also holds each unblocked block's frame table (F12, thoth-ng-i4l), so rerank reads a block's table, then the frame, instead of walking the block's frame headers one dependent read at a time.
- A sealed Pack is ~3.5% larger than its LZ4 copy was (~0.2 KB/doc, ~1.5% of the 9ko footprint), until compaction rewrites it.
- An active log whose header names another codec cannot be sealed in place: the seal refuses it, failing the writer. The format is not declared stable, so there is no migration.

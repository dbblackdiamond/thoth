---
status: accepted
---
# Postings are stored in impact tiers and scored by MaxScore, so a query skips most of a common term's blocks

The owner chose f4u's option 1 on 2026-11-06 (thoth-ng-j39). f4u measured block-max WAND over ADR-0003's postings on MS MARCO v2 (plexsrv, one Shard): a query decodes 80-95% of its terms' postings blocks at 1M-10M passages, so latency grows with N (dev p99 serial 12.6 ms at 1M, 105.5 ms at 10M, ~3 us per decoded block). The decoding does not come from loose block bounds (exact per-block maxima only took it from 0.86 to 0.83) or eager skipping (0.86 to 0.81). It comes from moving a common term's cursor onto each candidate document of a rarer term: nearly every block of the common term holds one. This ADR changes the postings layout and the query algorithm so that a common term's low-impact postings are read only for candidates whose score can still enter the top k.

## Decision

1. **Layout.** A term's payload is `blocks | tail` (F14).
   - A **tier** is a subset of the term's postings, disjoint from the others, in ordinal order over blocks of its own (`block_size` postings, its last block holds the rest). Blocks keep ADR-0003's encoding: LEB128 `ordinal | tf | len`, the first ordinal absolute.
   - The blocks of all tiers follow each other in the order they fill, so the writer still streams each block as it fills and holds one open block per tier.
   - The tail is `tiers u8 | (count u32 | points u32 | (tf u32 | len u32) × points) per tier | (tier u8 | last_ordinal u32 | max_tf u32 | min_len u32 | len u32 | crc32c u32) per block, in payload order | tail_len u32`. At most 4 tiers; an empty tier is not stored.
   - A tier's **frontier** is the `(tf, len)` of its postings that no other of its postings beats on both counts (a higher `tf` in a field no longer). `tf` and `len` strictly increase along it. BM25's tf part grows with `tf` and shrinks with `len` for every `k1 >= 0`, `b` in `[0, 1]` and average length, so the tier's highest tf part under any query's statistics is at one of these points. The frontier is exact. The reader recomputes it only when it decodes a whole term (writers and file verification). Query reads trust it under the tail's CRC.
   - The lexicon entry's CRC now covers the tail. Each skip entry still holds its block's CRC.
   - A reader takes the payload's last `tail_read_len` bytes in one read: room for the skip entries plus 4 frontier points per tier. If `tail_len` says the tail is longer, it reads again. For a rare term the guess is the whole payload.

2. **Tier split rule** (engine, `TermWriter` in `search/build.rs`). Only the term's own postings decide, so a merge writes the file a rebuild over the same Rowset writes (thoth-ng-7nx).
   - The first 8 blocks' worth of postings (1,024 at the default 128) wait as a sample. A term no longer than that is one tier, so the long tail of rare terms keeps one tier.
   - A longer term is cut by the sample's BM25 tf parts, with the configured `k1` and `b` and the sample's mean field length as the average. Tier 0 holds the postings at least as impactful as the sample's top 1/32. Tier 1 holds those down to its top 1/4. Tier 2 holds the rest. Each posting, the sample's included, goes to the first tier whose cut it reaches.
   - shortcut: the cut points come from the first 1,024 postings (ingest order). Upgrade to cuts from a pass over the whole term if tier sizes drift on corpora whose early documents differ from later ones.

3. **Query: MaxScore over tiers** (Turtle and Flood, 1995), with block bounds on the probes (`maxscore` in `search/exec.rs`). It runs Segment by Segment in DocKey order into one heap, as before.
   - Every stored tier of every query clause is a list. Its bound is `weight × max tf part over its frontier`. A block's bound is `weight × min(bm25(max_tf, min_len), the tier's)`. Both are inflated by 1e-9 against rounding, as in B4.
   - A clause holds a document in at most one tier, so a document that only some lists hold scores at most the sum, over clauses, of each clause's strongest bound among those lists. Lists sort by bound. The longest prefix whose such sum is at most the heap's threshold is **non-essential**: no document only it holds can enter. Plain MaxScore would sum every list's bound. Counting a clause once lets a common term's middle and weak tiers be non-essential for the price of the middle one. The threshold only rises, so lists only become non-essential.
   - The candidates are the essential lists' documents, in ordinal order. The essential lists give a candidate's partial score. Each other clause adds its strongest non-essential bound to the candidate's estimate.
   - The non-essential lists are probed highest bound first, so each clause's tiers are probed strongest first. A probe happens only while the estimate beats the threshold, and only if the bound of the block that could hold the candidate (read from its skip entry, nothing decoded) beats it too. A miss lowers the clause's part of the estimate to its next weaker tier's bound. A tier whose blocks all end before the candidate is a miss, decided without reading.
   - The previous WAND moved every lagging cursor to each pivot. That is the decoding f4u measured.
   - The layout follows two-tier designs with a correctness guarantee: Ntoulas and Cho, SIGIR 2007, "Pruning policies for two-tiered inverted index with correctness guarantee", and Daoud et al., IP&M 2016, "Fast top-k preserving query processing using two-tier indexes". Impact-ordered evaluation is Anh and Moffat, SIGIR 2006, "Pruned query evaluation using pre-computed impacts". The essential/non-essential split and the probe order are MaxScore's, as Lucene's MaxScore scorer uses them. Unlike score-at-a-time impact ordering (Lin and Trotman, ICTIR 2015, "Anytime ranking for impact-ordered indexes"), every tier stays in document order. Results stay exact, and the merge, filter and visibility code still sees documents in ordinal order.
4. **Why exact.** A document is pruned only while at least one list's inflated bound is still in its estimate. The estimate is at least its true score times (1 + 1e-9), so a pruned document's score is below the threshold, and the threshold is the k-th best score so far. Candidates come in ordinal order within a Segment and Segments in DocKey order, so the heap's tie rule (B4) is unchanged. A fully scored document's score is the sum of its clauses' contributions in clause order, the same additions as before. Pruned and exhaustive runs therefore agree bit for bit, and with the f4u scores. With pruning off, every list is essential and every document of every list is scored.

5. **`FORMAT_VERSION` stays 1, and the text payload changes in place (INVARIANTS F2's standing exception, as ADR-0012 and ADR-0013 did).**
   - The text index is a per-Segment derived file. Bumping the global version would refuse every Pack and file to change this one.
   - An old text index fails loudly, never misreads. Its last 4 bytes, read as `tail_len`, are a skip entry's CRC: it either exceeds the payload or covers bytes whose CRC is not the entry's. Either way the query fails with `Corrupt`.
   - Data directories holding text indexes written before j39 are deleted and re-ingested, not opened. The engine has no rebuild-on-format-change path. The golden `text_index.hex` was regenerated by hand, its CRCs computed independently.

## Considered options

- **f4u option 2 alone**: MaxScore over the untiered postings. A common term's single list has the bound of its strongest posting, so it stays essential or is probed for most candidates. It does not help a query of one very common term.
- **Tighter block bounds** (exact per-block maxima, Lucene's impacts). f4u's oracle cut decoding only from 0.86 to 0.83.
- **Score-at-a-time impact-ordered postings** (JASS-style). Early termination is either approximate or reads most postings to prove exactness, and ordinal order is lost for merges and filters.
- **Tiers cut at fixed impact values** at the Segment's average length. A merge does not know its live documents' average length until it has streamed every term, so its file would differ from a rebuild's.
- **Tiers stored contiguously per tier.** This needs one tier buffered or spilled while the other streams. Interleaving the blocks costs one tier byte per skip entry instead.

## Consequences

- Measured on plexsrv with `text_queries` and f4u's corpus, one Shard. Results are identical to f4u's at every N and on every set: MRR@10, nDCG@10, R@100 and R@1000.
- The query decodes far fewer blocks. Decoded fraction at 10M: dev 0.86 to 0.29, DL21 0.90 to 0.31, DL22 0.86 to 0.30. Dev serial at 10M: mean 20.4 to 16.9 ms, p50 13.2 to 7.8 ms.
- The tail did not improve. p99 serial at 10M: dev 105 to 123 ms, DL21 142 to 209 ms, DL22 110 to 148 ms. The target was about 30 ms.
- CPU now goes to the candidate loop: in a dev serial profile, `maxscore` takes 40%, `Cursor::advance` 17% and decoding 22%. Every document of an essential list is a candidate, and long questions have about 18 tier lists. That is thoth-ng-wfa.
- Index size grows 9-13% (text index bytes at settle): 1M 114 to 129 MB, 3M 341 to 384 MB, 10M 1,064 to 1,156 MB. Ingest-to-settled time is unchanged within run noise.
- Rare terms (one tier) add a 1-byte tier count, one frontier of a point or two, `tail_len`, and 1 byte per skip entry. Tiered terms add one partial block per extra tier.
- Builds and merges read each input term's tiers in ordinal order, one open block per tier.

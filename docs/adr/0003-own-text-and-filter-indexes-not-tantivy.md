---
status: accepted
---
# Build the BM25 and filter indexes ourselves instead of on Tantivy

Tantivy would deliver BM25 queries in days. We rejected it because it memory-maps its term dictionaries and columns, so its memory is page cache the engine can neither budget nor measure, and because it owns segment lifecycle and merge timing, which breaks the shared-rowset rule that ANN lists and filter bitmaps intersect by ordinal within one Segment. We build block-max WAND postings, a paged front-coded lexicon (decoded pages are binary-searched; an in-memory `fst` per page cost too much per cache miss, thoth-ng-q9o), Roaring equality bitmaps and sorted numeric docvalues under the engine's own cache budgets. Multi-field scoring follows Tantivy's model anyway: per-field BM25 summed with per-field boosts; BM25F is a later definition kind. Postings carry no term positions yet; a per-field flag reserves them.

## Considered options

- Tantivy behind the index trait as a throwaway to get queries running sooner. Rejected for the first gate because its memory could not be reported per pool; it remains the reference implementation for recall and ranking comparisons.

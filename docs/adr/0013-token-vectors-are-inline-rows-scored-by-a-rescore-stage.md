---
status: accepted
---
# Token vectors are rows of an inline vector, in a schema kind of their own, scored by a rescore stage after fusion

Single-vector embeddings stay the focus. The owner wants token-level (ColBERT-style) embeddings addable later without re-architecting: they should keep relevance from decaying as the corpus grows, with no cross-encoder (thoth-ng-nre). Today every layer assumes one vector per field per Revision:
- the Put's inline vector is `field_id u16 | dims u32 | dims × f32`, with no row count or element type (`record.rs:50-56`, read at `record.rs:483-495`);
- `IndexKind` has Text, Filter and Vector (`search/mod.rs:72-84`), and ingest's `vector_rules()` are `(field, dims)` (`schema.rs:171`, enforced at `log/mod.rs:483-503`);
- `canonical_vector` takes exactly one vector per field (`vector/mod.rs:126`), and builds, exact scans and rerank all use it;
- IVF entries are `(ordinal u32, code)` with strictly increasing ordinals, one per document (`ivf.rs:580`, `ivf.rs:810`);
- a Query is text + one `Vec<f32>` + filter, and RRF fuses each clause's top_k straight to top_k (`search/mod.rs:151-168`, `search/exec.rs:139-143`, `hybrid.rs:11`). A Hit carries one score that does not say what it is (`search/mod.rs:237`).

This ADR fixes the shapes. Plumbing beads nre.2–nre.5 implement them and leave single-vector behaviour, results and performance unchanged. MaxSim (nre.7), compressed encodings (nre.8) and a token first stage (nre.9) come later.

## Decision

1. **Schema.** `IndexKind::MultiVector { dims, metric, max_vectors, encoding }` sits beside `Vector`, with `definition_hash` tag 4. Tags 1–3 are unchanged (`search/mod.rs:128-138`), so no existing definition id moves. A field is single or multi, never both: the schema refuses a field carrying both kinds, and a Collection that wants both declares two fields. Changing dims, metric, kind, `max_vectors` or `encoding` makes a new Index definition, as today. `vector_rules()` become shape rules `(field, dims, rows range)`: exactly 1 row for Vector, `1..=max_vectors` for MultiVector.

2. **Storage and wire shape.** Token vectors stay inline in the Put, outside CBOR (ADR-0002). They are read from the Packs like single vectors, with no Projection (ADR-0009). Each field still has one inline vector:
   `field_id u16 | element u8 | rows u32 | dims u32 | rows × dims values`, row-major.
   - A single vector is 1 row.
   - `element` 2 is f16 (IEEE 754 binary16), the only one accepted now, for single and token vectors alike. 1 (f32) stays reserved so its code never takes another meaning, and decoders refuse it. 3 (int8) is reserved for nre.8. 0 is never valid.
   - Ingest takes f32 vectors and stores them rounded to the nearest f16; a value outside f16's finite range is refused, not saturated. Readers widen rows to f32, so scoring, rerank, exact scans and training compute in f32 as today. Query vectors are never stored and stay f32.
   - **In memory too (amended 2026-11-13, owner; thoth-ng-qqr9):** wherever a stored vector is held in memory (a decoded Put or Revision, the Puts a build's feed batches hand over, a rerank candidate, a training's sample read), it is held as f16 and widened to f32 one row at a time, into a reused buffer, only to compute. What is computed stays f32: prepared (cosine-normalized) rows, including an IVF build's pending rows awaiting their lists, centroids and query vectors. A decoded Put used to hold its vectors widened, so a 64 MiB all-vector record held 191 MiB once decoded; it now holds 64 MiB.
   - Each inline vector grows by 5 bytes, and its values halve: 4,102 → 2,059 B at 1024 dims.
   - `InlineVector` exposes `rows()`, `dims()` and `widen_row_into(i, buf)` (row `i` widened to f32 into `buf`), and every reader goes through them, so a new element type changes one decode.

   Residual codes are **not** an element type yet. Decoding them needs a trained Codebook, which is derived state that leaves once its Segments are rebuilt (ADR-0012, GLOSSARY). A Put that decodes only against a Codebook would make canonical data depend on derived data. nre.8 chooses one of two options, and the owner signs off:
   - derived per-Segment code files, with the raw rows staying in the Put;
   - an element that names a Codebook version, which is then kept for as long as any Pack refers to it.

   **`FORMAT_VERSION` stays 1, and the Put layout changes in place.**
   - `FORMAT_VERSION` is one global value in every file header, checked at open (`header.rs:5`, `header.rs:106`). A bump would refuse every Pack, Rowset, index file and Codebook, though only the Put changed, and would rewrite every headed golden fixture. ADR-0012 declined a bump for the same reason.
   - The engine is pre-gate, with no data to keep, so the old layout needs no reader.
   - An old Put fails loudly instead of misreading. Its dims' low byte lands in `element`: that byte is 0 for any multiple of 256 dims and 0x80 for 384, and both are refused.
   - Data directories written before nre.2 are deleted, not opened. `scan_frames` truncates an undecodable frame at the end of the active log as a torn tail (`scan.rs:80-83`).
   - This is INVARIANTS F2's standing exception: until the format is declared stable, layouts change within version 1 and their fixtures are regenerated by hand. After that, a layout change bumps the version.

3. **Limits.** `MAX_VECTOR_ROWS = 512` per inline vector, a new constant in `limits.rs`.
   - BERT-style encoders stop at 512 tokens, and ColBERTv2's usual configurations truncate documents at 180–300. Longer documents are chunked by the client, as passages are today.
   - At 128 dims, 512 rows of f16 fill 128 KiB, half of `BLOCK_TARGET_MAX_BYTES` (`limits.rs:26`). A 300-token Put (77 KB) shares a block with others. A frame over 256 KiB becomes a raw block of its own (F11, `log/pack.rs:79`), which is compressed only once ds2.38 chunks large records.
   - The worst case for one field, 512 × 16,384 × 2 B = 16 MiB, is under `MAX_RECORD_BYTES` (64 MiB, `limits.rs:10`), which still bounds the whole Put. Decoders check rows and dims before sizing anything.
   - Frame reads (es5, `log/read.rs:252`) read and CRC-check a candidate's whole frame. Rescoring a window of 100 candidates at 100 tokens × 128 dims in f16 therefore reads about 2.6 MB per query (est.).
   - In a Collection that also has a multi-vector field, single-vector rerank reads grow from about 3 KiB to about 29 KiB per candidate, roughly 3.5 MB per query at 120 candidates (est.). Collections without one pay nothing. **Superseded by the 2026-11-22 amendment below:** a reader of one field now reads and checks the frame's head and that field's values only.

4. **Query: clauses → fused candidates → optional rescore → top_k.**
   - Fusion yields a window, by default `top_k`, so results without a rescore are unchanged.
   - `Query.rescore: Option<Rescore>`, with `Rescore::MaxSim { definition, query_vectors, window }`, scores the window exactly. `definition` is the `MultiVector` `IndexDefinition`, live in the pinned schema; `query_vectors` are rows of its dims, row-major (1..=`MAX_VECTOR_ROWS` rows); `window` is within `top_k..=text_index.max_top_k`. The shape is checked (nre.4). nre.7 scores it: per query row the best similarity among the document's rows by the definition's metric (dot, cosine, or minus squared L2), summed; a candidate without rows it can score is dropped, since its fused score is of another kind (INVARIANTS B9).
   - It reads rows through the rerank frame-read path, generalised to a field's rows: `SearchView::read_rows(keys, field_id, f)` hands `f` each candidate's whole inline vector of the field on the rerank readers. Single-vector rerank reads through it too, so MaxSim adds no new I/O path.
   - Each Hit says which score it carries (`Hit.kind: ScoreKind`): `Bm25`, `Rrf`, or `Unscored` for a filter alone; nre.7 added `MaxSim`. No query returns a bare distance: a vector clause alone is RRF over its one list, as before.
   - The candidates come from approximate clauses, so MaxSim results are *estimated* in the research proposal's sense, never certified.
   - The proposal's Route B would be one more clause feeding the same stage: a sparse SMVE encoding of the token vectors as first stage, then exact MaxSim. This ADR neither adopts nor excludes it, because the owner has not decided on the proposal.

5. **Index.**
   - **At first:** a MultiVector definition has no first-stage index. It has no builder and no per-Segment files, and it is Active without any Segment carrying it (nre.3).
   - **Later (nre.9):** a token-level index is IVF-family, PLAID-style, with lists over token centroids and entries `(ordinal, row)`. It is never a graph: at ~10B entries per 100M, ADR-0011's graph costs rule one out.
   - **What 26c must leave room for (nre.5):**
     - builders receive a document's vectors as rows, 1 for Vector;
     - the lists footer names an entry shape (single: ordinal; multi: ordinal + row u16), and single-vector files keep their size. Done in nre.5: the footer's `dims u32` became `dims u16 | entry_shape u8 | reserved u8` (shape 0 single, 1 multi), so single-entry files keep their bytes, and multi keys `(ordinal, row)` strictly increase in a list (INVARIANTS F13);
     - search returns per-document candidates, so a multi-entry index deduplicates before visibility and rerank.
   - 26c shapes its own seam this way rather than retrofitting today's IVF, if it replaces IVF. A Route B sparse first stage would need one entry per document and no row.

6. **Scale and RAM (estimates).**

   | Encoding (100 tokens × 128 dims) | Per doc | Per 100M |
   |---|---|---|
   | f32 (not stored; for comparison) | 51 KB | ~5.1 TB |
   | f16 (stored, item 2) | 25.6 KB | ~2.6 TB |
   | residual codes (32–36 B/token, if stored per item 2) | ~3–5 KB | ~0.35 TB |

   - A rescore-only design holds no resident RAM: rows pass through the bounded block cache, for the window only.
   - MaxSim with 32 query rows is about 0.4M multiply-adds per candidate, ~20–40 ms per 1,000 candidates on one core.
   - A token first stage holds about 10B entries at 100M, est. 40+ GB resident at ~4 B per entry. That is 2.5x ADR-0011's 16 GiB per 100M, so the owner decides it separately, before nre.9.

## Considered options

- **f32 storage** (the first draft of this ADR). Twice the bytes on disk, in Pack writes and in every rerank or rescore frame read, for precision embeddings do not need. **Amended 2026-11-07 (owner):** f16 for all stored vectors, single and token. **Amended 2026-11-13 (owner):** f16 also wherever they are held in memory, widened per row to compute (item 2).

- **Token vectors as N single-vector fields, or N Puts per document.** Rows would lose their document, and ordinals would multiply.
- **Token vectors in the CBOR payload.** Every rescore read would decode CBOR, against ADR-0002's inline-vector rule.
- **A token Projection or side file.** ADR-0009 dropped the raw-vector Projection for its footprint, and this one would duplicate 25–51 KB per document.
- **One field that is both single and multi.** Ingest could not tell which shape rule a row count obeys. Two fields cost nothing.
- **Bumping `FORMAT_VERSION`.** See item 2.

## Consequences

- Every inline vector is about half its f32 size on disk, in the Packs' writes and in each frame read: 4,102 → 2,059 B at 1024 dims (11 bytes of header, 2 per value).
- Results change slightly: every stored vector is rounded to f16, so distances, rerank order and recall move a little. The f16 rounding error (relative ≤ 2^-11 per value) is expected to be small against embedding noise; recall@10 is measured against the f32 results before the change is accepted. Measured (thoth-ng-7ze, `ivf_recall` with `F16`, 10M Cohere, PQ64, 2,048 lists, serial, f32 ground truth): recall@10 at rerank 12/16 is unchanged to three decimals at nprobe 64, 96 and 128 (0.948/0.957, 0.956/0.966, 0.963/0.972), and so at 1M.
- Pre-nre.2 data directories (soak runs) must be deleted and re-ingested, and so must every one written with f32 (`element` 1) before the f16 change: its Puts are refused.
- In a Collection that also has a multi-vector field, single-vector rerank reads the whole frame (item 3). Reading only part of a frame needs per-section CRCs, a later format question. Done: see the amendment below.
- 26c (ADR-0011's integration) waits on nre.5.

## Amendment 2026-11-22 (owner; thoth-ng-nre.11): a reader of one field reads and checks only its part of the Put

Measured with nre.6's soak field (32–128 rows × 128 dims f16), single-vector rerank read each candidate's whole ~27 KB frame: `fs_read_bytes_per_search` 3.6–3.9 MB with the field against 0.43–0.65 MB without it (Mac, 1M). The owner approved a format change before the format is declared stable.

- **Layout (F7).** Each vector entry gains `crc32c u32` over its values, a `head_crc32c u32` follows the entries (covering `tag..` the last entry), and the values move after the head: every single-row vector's, then every other's, each group in record order. The entries keep record order, so a Put round-trips unchanged. The frame CRC still covers the whole body: a whole decode, a block read and recovery (`scan_frames`, torn tails) check exactly what they checked before.
- **Readers.** `PutHead` decodes the head from a prefix of the frame (length CRC, head CRC) and hands out one field's vectors, each checked by its own CRC. Rerank and a rescore (`SearchView::read_rows`) and exact scans' and trainings' sample reads (`read_samples`) read a frame over 8 KiB as its first 4 KiB (head and single-row vectors), then up to the field's end if it lies further; a frame of 8 KiB or less is read whole, as before. Gets and payload reads read the whole frame. Damage in a part a reader skips is left to the reads that use it; damage in a part it uses fails it, falling back to the block read, which reports it.
- **Not an offset index in the `.dir` (the i4l-style alternative).** Section offsets per frame in the frame table would cost every Collection 4+ B per Put in the `.dir` and in `memory.frame_table_cache_bytes`, including those without token rows; the head in the frame costs 4 B per vector and 4 per Put in the Pack, and the 4 KiB first read reaches it. Its cost: a field past the first 4 KiB (token rows) takes a second read.
- **`FORMAT_VERSION` stays 1** (INVARIANTS F2's exception, as in item 2): `record_put.hex` and `record_put_rows.hex` are regenerated with independently computed CRCs; a Put written before fails its head CRC or structure and is refused, so earlier data directories are deleted, not opened.
- **Measured** (Mac, 1M, gate-16g, medians of the ticks over 750k–1M documents; Mac timing is noisy and the host was loaded by other work): with the token field, `fs_read_bytes_per_search` 3.88 MB → 0.94 MB, vector p99 10.0 → 4.7 ms; without get threads 3.92 → 0.85 MB. Without the field, 0.65 → 0.60 MB (0.65 MB without get threads): unchanged. The rest of the gap is the block cache's hit ratio (22–34% with the field, 47–63% without), not the bytes per miss (4 KiB against ~3.4 KB).
- **For MaxSim (nre.7).** A cold candidate whose frame exceeds 8 KiB costs two reads (the 4 KiB head, then up to its token field's end); bytes before the field in value order (the single-row vectors, an earlier token field) are read too. What `read_rows` reads is cached under the frame's key and serves a later reader only if it holds that reader's part.

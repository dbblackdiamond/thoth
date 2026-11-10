# Hybrid Search Engine — Storage Engine & Document Store Design

**Version:** 0.3  
**Date:** October 27, 2026  
**Status:** Working design; disk format and consistency contracts not yet frozen  
**Basis:** v0.2 of this document, revised after review.

> **Change summary (v0.2 → v0.3).** Three structural changes and a set of clarifications. (1) The document-locator and vector-locator directories are removed: canonical files and raw-vector projection files are **seq-ranged** (each covers a disjoint `put_seq` range and is written in `put_seq` order), so `DocKey → location` is a manifest range lookup plus a per-file sparse block directory keyed by `first_put_seq`. Compaction merges only seq-adjacent files. (2) **One rowset per index segment, shared by every index definition** on the shard; new or changed field indexes are backfilled onto existing rowsets, and an index merge rebuilds all definitions of the merged segment in lockstep. Cross-rowset joins become an asserted-never fallback. (3) An explicit **Phase-1 scope fence** and a single `derived_checkpoints` structure in the manifest. Also: incomplete batches are always the log suffix and are truncated; the visibility worker's dependency on the PK directory is explicit; the persisted DocKey form is 12 bytes; a maximum rowset size is added; the PK directory is an LSM with per-run bloom filters.
>
> **Change summary (v0.1 → v0.2).** This revision preserves the original Rust, disk-first, multi-tenant hybrid search architecture and its detailed file-format direction. It makes the canonical log the **only synchronous durable mutation write**; turns flat vectors, primary-key and locator directories into asynchronous projections; decouples physical document locations from stable document-revision identities; makes document compaction independent of all search-index rebuilding; separates **index generations** from **visibility generations**, composed by an immutable manifest; and executes delete-by-filter as an independent, snapshot-bound background job. It also clarifies batch atomicity, tail reads, index coverage, memory budgets, and the IVF-to-SPANN/SPFresh migration.

## Goals and non-goals

The engine is a Rust hybrid BM25 + vector search database in which the corpus size determines required **storage**, not required **resident memory**. Memory is a bounded resource that improves buffering, cache hit rates, indexing parallelism, and query concurrency. SSD bandwidth, CPU, cache locality, index selectivity, and shard fan-out still constrain throughput and latency as the corpus grows.

Requirements:

- Get by primary key; filtering; BM25; nearest-neighbour; and combinations, including hybrid retrieval.
- Batch ingestion, upserts, delete by ID, and delete by filter.
- Multiple tenants and collections/databases per tenant in the storage architecture, even if an initial product limits each tenant to one collection.
- Dynamically growing and shrinking clusters, with movable shards and redistribution of data and request load.
- A normal **search indexing freshness target of ≤30 seconds** under the system's rated sustained workload. Durable point reads of acknowledged mutations must not depend on that indexing delay.
- Immutable canonical document records and rebuildable derived search structures. Raw vectors may exist both inline in canonical documents and in a dedicated projection.
- Predictable, enforced RAM bounds, including during backfills, deletes, compactions, recovery, and shard relocation.

Non-goals of this document: full control-plane consensus design, public query language, and detailed block-cache implementation. Engine-facing contracts for those systems are included; they will be specified independently.

### Phase-1 scope fence

Every derived structure below is justified on its own; together they are the reason a first release slips. Phase 1 is exactly: the canonical log with `BatchStart`/`BatchCommit` and the committed prefix; the operation directory for retry deduplication; seq-ranged canonical files and sealing; the PK directory and committed-tail overlay; the manifest, snapshots and GC; and `get(pk)` as the only read. The Phase-1 gate is sustained ingest and exact `get(pk)` under a fixed RAM cap as data grows past 100M documents, with crash tests at every publication step. Projections, rowsets, BM25, filters, ANN, visibility generations and delete-by-filter land behind that gate, in the order of the ADR list at the end.

## Core principles and invariants

1. **One authoritative synchronous mutation write.** Client ingestion appends a framed batch to the **canonical document log**; group fsync and the configured replication commit policy precede acknowledgement. No synchronous PK index, vector file, projection, tombstone file, or search-index update occurs on this path. Background workers may append *their own authoritative mutations*—such as resolved deletion batches—through the same log API.
2. **Authoritative state = compacted canonical state + committed log tail.** The original append history need not be kept forever. Canonical compaction can replace old files with a logically equivalent authoritative snapshot, while maintaining the committed mutation suffix needed for replay, backfills, and pinned readers.
3. **Identity, location, visibility, and discovery are separate.** A document revision's stable `DocKey` never changes merely because its payload or flat vector moves. Location is derived from the DocKey's `put_seq` and the manifest's seq-ranged file list, never stored per document. Liveness and search indexes have independent lifecycles.
4. **Indexes are derived views.** BM25, filters, ANN, projections, the PK directory, rowset tables and acceleration tombstone bitmaps can all be rebuilt from authoritative canonical state. Their independent generations are immutable once published.
5. **Document compaction never implies search-index rebuilding.** Search indexes reference stable DocKeys (directly or through index-local ordinal tables), never authoritative physical document locations. Search-index merging never requires rewriting canonical documents.
6. **Deletion work does not block indexing.** Delete-by-filter commits a snapshot-bound command, is resolved by dedicated workers, and publishes a new visibility generation. The normal indexer does not wait for deletion resolution.
7. **Generation composition is atomic per shard.** Index workers publish index generations; visibility workers publish visibility generations. A serialized manifest publisher composes them, always rebasing against the latest committed manifest so updates cannot overwrite one another.
8. **RAM is an enforceable budget, not a function of N.** Large result sets, vocabulary, ANN routing data, tail state, and background working sets are paged, streamed, spilled, throttled, or refused; no required allocation scales with corpus size.
9. **Published artifacts are immutable and crash-safe.** Stage, sync, atomically publish via manifest, then garbage-collect when no reader, job, or replica pins the old version.

### Data flow

```mermaid
flowchart TD
    C[Client batch] --> L[Canonical append-only log]
    L --> D[Group fsync / quorum commit]
    D --> ACK[ACK]
    L --> T[Bounded committed-tail overlay]
    L --> P[Async PK directory]
    L --> F[Async field and vector projections]
    L --> IX[Async BM25 / filter / ANN indexer]
    L --> DW[Independent delete-by-filter worker]
    DW -->|resolved DocKey tombstones via same log| L
    IX --> IG[Index generations]
    DW --> VG[Visibility generations]
    P --> READ[Get by ID]
    T --> READ
    F --> IX
    IG --> M[Manifest publisher]
    VG --> M
    M --> Q[Snapshot-pinned search]
```

The arrows from workers to disk artifacts describe **asynchronous derived maintenance**, not additional synchronous client writes.

## Hierarchy, stable identities, and logical rowsets

The hierarchy remains `tenant → collection → shard`. A shard is the unit of placement and replica leadership. Collection state, field dictionaries, schema definitions, codebooks, and resource budgets are collection-scoped, not tenant-global.

| Identifier | Suggested type | Scope and meaning |
| --- | --- | --- |
| `tenant_id` | `u64` or UUID | Global, never reused |
| `collection_id` | UUIDv7 | Globally unique; present in every file header, path, routing key, and replication message |
| `shard_id` | `u32` | Current logical shard placement/routing identity |
| `origin_shard_id` | `u32` | Immutable shard lineage identifier attached to committed Put records; preserved across moves/splits |
| `seq` | `u64` | Monotonic mutation sequence within the origin shard's ordered log; includes non-Put operations |
| `DocKey` | `(collection_id, origin_shard_id, put_seq)` | Globally unambiguous, immutable **revision** identity; not equivalent to external PK. Persisted inside a shard as `(origin_shard_id u32, put_seq u64)` = 12 B; `collection_id` is implied by the container |
| `rowset_id` | `u64` | Immutable logical set of indexed Put revisions, independent of canonical file boundaries; one per index segment, shared by all index definitions |
| `ordinal` | `u32` | Index-local position within a rowset; stable for that rowset, not a physical document ordinal |
| `segment_id` | `u64` | Physical canonical document file identity; may change during compaction. Every canonical file covers a disjoint `put_seq` range recorded in the manifest |
| `manifest_id` | `u64` | Shard-local immutable publication generation |

An upsert with an existing external PK creates a **new DocKey**; the old revision remains physically present until garbage collection but is no longer current. A shard relocation preserves the same origin identifiers. A shard split must define routing and sequence allocation for the resulting children without renumbering existing DocKeys; the catalog records split lineage and placement epochs.

### Three mappings, one of them free

```text
External PK  ──► current DocKey / deleted state     [PK directory, derived LSM]
DocKey       ──► physical file + block             [manifest seq ranges + per-file block directory; no per-document structure]
Index-local ordinal ──► DocKey                      [immutable rowset table]
```

- **PK directory** answers which committed revision is current for an external ID.
- **Location** is computed, not stored: every canonical file (and every raw-vector projection file) covers a disjoint `put_seq` range and is written in `put_seq` order. Resolving a DocKey is a range lookup in the manifest's file list (a few hundred entries, resident), then a binary search of that file's sparse block directory keyed by `first_put_seq`, then one block read. Compaction merges only seq-adjacent files, so the ranges stay disjoint and no locator directory, locator root or locator compaction exists. Deleted records leave holes inside a block's range, which the block scan skips.
- **Rowset table** allows compact `u32` postings and Roaring bitmaps to refer to stable DocKeys; the rowset is *not* tied to a physical document segment.

**Shared-rowset rule.** A shard has one rowset per index segment, and every index definition (BM25, filters, docvalues, ANN) on that segment uses that rowset's ordinals. A new or changed field index is backfilled *onto existing rowsets*; it never gets a rowset of its own. An index merge produces a new rowset and rebuilds every definition of the merged segment in lockstep, Lucene-style; dropping dead entries during a merge is the same event. Bitmap and posting intersection is therefore always ordinal equality in steady state. The executor keeps a DocKey-join fallback for mixed rowsets, but it is a correctness path only: tests assert it does not fire under normal operation.

### Illustrative shard directory

```text
/data/{tenant_id}/{collection_id}/{shard_id}/
  CURRENT
  MANIFEST-000217
  docs/
    active.log                     # canonical active mutation log
    segments/doc-000123.pack       # sealed/compacted authoritative files, each a disjoint put_seq range
    segments/doc-000123.dir        # sparse block directory: first_put_seq -> offset
    dicts/dict-{version}.zstd
  derived/
    ops/                           # disk-backed op_id directory for retry dedupe
    pk/                            # disk-backed PK directory (LSM, bloom per run), async
    rowsets/rowset-{id}.map        # ordinal -> DocKey, immutable, one per index segment
    projections/field-{id}/        # columnar forward store, seq-ranged files
    vectors/field-{id}/            # dense/sparse raw vector projections, seq-ranged files
  indexes/
    {index_id}/gen-{id}/           # BM25, filters, IVF, etc.
    vector/{field_id}/             # SPANN routing + partition base/deltas
    codebooks/cb-{version}/
  visibility/
    base-{id}.bin
    runs/delete-{id}.bin          # immutable DocKey tombstones / overlays
  jobs/
    checkpoints/                  # recoverable derived progress metadata
```

This is a **logical** file layout. Production implementations should pack small files and budget open readers/file descriptors. Every file contains its owning collection/shard identity and a format version.

## Canonical document store

The canonical store consists of an active append-only mutation log plus immutable, possibly compacted authoritative document files. Canonical compaction is an **asynchronous rewrite of physical representation**; it does not change document content, DocKey, revision ordering, or search-index identity.

### File structure and framing

For an initial format, use a fixed segment header followed by independently checksummed compressed blocks and a seal footer. All numeric widths, offsets, and endianness are finalized in the format crate with golden fixtures before the disk format is declared stable.

```text
Segment header (proposed 64 B):
  magic 4 | version u16 | header_len u16 | tenant_id u64
  collection_id u128 | origin_shard_id u32 | segment_id u64
  first_seq u64 | flags u32 | reserved u32 | crc32c u32

Block header (24 B):
  compressed_len u32 | uncompressed_len u32
  first_put_seq u64 | dict_id u32 | crc32c u32
  <compressed, record-framed bytes>

Seal footer:
  record_count | last_seq | block_count | min_seq | max_seq
  footer_len | magic "PDSE"
```

The block header carries `first_put_seq` rather than a physical ordinal, so the per-file sparse block directory is keyed by `put_seq` and resolves a DocKey directly; `dict_id` is explicit. Block target: 64–256 KiB uncompressed, with an oversized record occupying its own bounded block. An active block is not acknowledged until the **containing complete batch** is durably committed.

Compression can begin with LZ4 or zstd, subject to point-read latency benchmarks; per-collection zstd dictionaries must be immutable, versioned, and retained while any referenced file exists. A small sparse block directory enables offset-based reads without whole-segment decompression.

### Logical record types

```text
BatchStart      op_id, expected_count, payload_hash / framing metadata
Put             pk, seq, typed payload, inline vector(s)
DeleteById      pk, seq, mutation metadata
DeleteByFilter  job_id, predicate AST, frozen schema interpretation, snapshot cut
DeleteDocKeys   job_id, DocKey set, idempotent chunk id
DeleteJobDone   job_id, outcome digest / completed target ranges
BatchCommit     op_id, actual_count, batch checksum, final seq
```

`Put` creates a DocKey from its origin shard and `seq`. Batch delimiters, deletes and job markers also have mutation sequence numbers but do not create DocKeys. `DeleteByFilter` targets **live revisions as of its recorded snapshot cut**, not all documents created before the command regardless of intervening updates. The delete command and resolved deletion records are part of the same authoritative mutation vocabulary.

`Checkpoint` and replication commit metadata may exist in the physical protocol, but must never be mistaken for a self-authenticating quorum certificate. Quorum commit status is determined by the shard replication protocol and its persisted committed prefix.

A sparse per-file block directory records `(first_put_seq, block offset)` per block, about 12 B per block. It is itself disk-backed and cached under a fixed budget; a point read resolves a DocKey to one block, not an entire segment. Physical block positions are never exposed as identities and must not be mistaken for the stable **index-local** ordinals in rowset tables.

### Payload encoding

Use a self-describing binary map `field_id → typed value`, including nested maps/arrays. A stable append-only field dictionary maps `field_name → field_id` and is versioned per collection. Schema defines *how* a field is indexed, not whether old bytes remain interpretable. Removed fields are orphaned, not renumbered.

Inline vectors are canonical. Dedicated flat vectors are **asynchronous derived projections**, never a second synchronous write. A vector dimension change requires new compatible vector values, not merely a schema pointer update.

### Batch atomicity and idempotency

`BatchStart` **alone is not a commit boundary**. A batch becomes visible only when a valid `BatchCommit` and all framed records are present inside the committed log prefix. Batches are appended by a single serialized writer per shard, so an incomplete batch is always the log suffix: on crash recovery it is **truncated**, and `seq` allocation resumes from the last committed record. There is no second rule.

- Group fsync may durably commit multiple complete batches together.
- Acknowledge only after the local durability policy or replica-quorum commit policy is satisfied.
- On restart, reconstruct the committed prefix before serving reads or replaying derived projections. A checksum-valid but non-quorum-committed follower suffix is not authoritative.
- The client-supplied `op_id` is durably deduplicated for a **documented retention window** using a disk-backed, rebuildable operation directory and bounded cache. Store payload hash and result so the same ID with different content is rejected. Outside that window, exactly-once retries are **not** promised.
- Acknowledged batches are atomic for the shard; distributed batches across different shards require a separate multi-shard transaction protocol (not provided here).

### Provisional format and API limits

The original revision proposed the following limits; they remain **candidates** until tested on representative workloads and frozen in the versioned format crate.

| Constraint | Candidate limit | Reason |
| --- | ---: | --- |
| Primary key size | 512 bytes | Bounded PK parsing, logs and directory keys |
| Canonical record (payload + inline vectors) | 64 MiB | Bounded largest block and compression buffer |
| Client batch | 64 MiB or 10,000 records | Bounded group-commit and retry bookkeeping |
| Fields per collection | 4,096 active fields | Reserve `u16` field IDs for lifetime/orphaned names |
| Vector fields per record | 16 | Avoid unbounded vector projections per record |
| Vector dimensions | 16,384 | Explicitly bounded vector-row and distance buffers |
| Compression block target | 64–256 KiB | Limit point-read decompression cost |
| Canonical segment target | 256 MiB–1 GiB or age threshold | Sequential throughput with bounded index-publication lag |
| Index/rowset fragmentation | Merge before query fan-out becomes excessive | Tune threshold (originally 64 index segments) |
| Rowset size | 64 M DocKeys | Ordinals are `u32`, but rowset tables and bitmaps should stay cache-friendly |

Implementations must distinguish **maximum sizes** from **RAM reservations**. A 64 MiB record is legal only when the worker can stream or reserve the necessary bounded buffers; segment size must never dictate required indexer memory. Thoth streams: a block over the 256 KiB block target max is raw and holds one frame, which the open scan, the seal and compaction check and copy in block-sized pieces, so a pool that reads blocks reserves one block read (512 KiB), not a maximal record; only ingest holds a whole 64 MiB batch (INVARIANTS F11, C2; thoth-ng-ds2.13).

### Sealing and authoritative compaction

Seal on size **or age**, leaving enough of the 30-second target for asynchronous projection, indexing, and publication. Sealed data is immutable and may be indexed without a write lock.

Canonical compaction:

1. Pin an authoritative input snapshot and its live-document/retention requirements.
2. Select **seq-adjacent** input files only. Stream their live canonical records into new immutable files in `put_seq` order using fixed-size working buffers, so each output file covers a disjoint `put_seq` range. Preserve each Put's DocKey.
3. Write each output file's sparse block directory. No replacement BM25/filter/ANN index and no locator structure is built.
4. Publish the new canonical file references, with their seq ranges, through one manifest generation.
5. Retain old files while snapshots, active backfills, pending delete jobs, or replicas still require them; only then garbage-collect.

The canonical source of truth after compaction is the new equivalent authoritative document state **plus the committed log suffix after its checkpoint**. Compaction must retain or encode any logical information necessary to replay current PK state, pending jobs, and liveness; it must not discard historical revisions still needed by snapshot-bound operations.

## Derived directories, field projections, and raw vectors

All structures in this section are asynchronous and recoverable from canonical state. They can have their own checkpoints and physical compaction policies, none of which require rebuilding the search indexes.

### Primary-key directory and exact point reads

A disk-backed LSM with a bloom filter per run maps `(tenant, collection, external_pk) → current DocKey | deleted`; the append-heavy write pattern favours an LSM over an immutable B-tree, and the directory is rebuilt from checkpoints routinely. This avoids a newest-to-oldest search through every historical document segment. A memory-bounded committed-tail overlay tracks newer `Put` and `DeleteById` mutations before the directory catches up. Point reads consult the tail first and then the persisted directory.

If the tail exceeds its configured RAM budget, spill it to immutable sorted runs with a bounded lookup cache or apply admission-control/backpressure; it may never grow unboundedly simply because indexing has stalled. This derived directory can be rebuilt from canonical checkpoints plus subsequent committed mutations.

### Document location by seq range

There is no location directory. A reader pins a manifest, finds the canonical file whose `put_seq` range contains the DocKey, binary-searches that file's sparse block directory and reads one block. Compaction publishes new file references with new ranges; it does **not** change external IDs, DocKeys, rowset tables, postings, or ANN entries.

Point and search result materialization should batch range lookups and physical document reads by file and block. Do not perform a full payload read for every search candidate; fetch final ranked results after liveness checks.

### Field projections

A schema-neutral, column-oriented forward store is built from the canonical log: field catalog, typed values, offsets, and presence/null/invalid/multivalued encoding. Builders backfilling a new index read only the relevant field's projection where complete and fall back to canonical payloads for uncovered ranges. Projections have independent coverage watermarks and can be compacted by DocKey without affecting search-index identity.

Default policy to benchmark: eager projection of scalar and text fields, with large nested blobs excluded or selected explicitly. Query-time docvalues can share a physical encoding with forward projections where appropriate; avoid an unnecessary third complete copy of every field.

### Raw vector projection

Inline vectors remain canonical. A separate raw-vector store supports exact distance calculation and ANN reranking. Two formats should be supported:

- **Dense:** fixed-stride vector rows in `put_seq` order where most documents populate the field; a row is located by `put_seq - first_put_seq` within a seq-ranged file.
- **Sparse:** packed vector rows with a presence bitmap (keyed by `put_seq` offset) and rank/select or offset directory for optional vector fields, avoiding zero-filled rows for absent vectors.

Raw-vector files are seq-ranged exactly like canonical files, so the reranker resolves a DocKey by manifest range lookup plus per-file directory, with no vector-locator structure. Vector compaction merges seq-adjacent files and republishes ranges; it does not rebuild ANN partitions.

## Asynchronous indexing and schema evolution

An independent index definition is identified by `(field_id, index_kind, definition_hash)`—including analyzer, metric, normalization, and relevant encoding options. Each index has its own lifecycle and contiguous searchable watermark/coverage map.

Logical state: `REGISTERED → BACKFILLING → CATCHING_UP → READY → ACTIVE → RETIRED` with resumable `PAUSED` and `FAILED`. Physical generations are separately `BUILDING → PUBLISHED → RETIRING → GC`.

### Logical rowsets and indexing

A rowset is an immutable, bounded logical set of committed Put DocKeys in `put_seq` order and maps its compact `u32` ordinals to those keys. One rowset exists per index segment and **every** index definition on that segment uses it (the shared-rowset rule above), so BM25 postings, filter bitmaps and ANN rowset-local structures intersect by ordinal equality. Index workers process canonical records and/or projections in fixed-memory chunks and publish immutable postings/docvalue files without modifying documents.

Rowsets and index files merge independently of the canonical document store. An index merge produces a new rowset for the merged segment and rebuilds all definitions on it in lockstep; dropping entries excluded by visibility is part of the same merge. Existing readers retain their old tables through snapshots. A new index definition backfills onto existing rowsets by iterating each rowset table and the field's projection. The DocKey-join path across mixed rowsets remains in the executor only as a bounded fallback that tests assert is not taken in steady state.

### Online field-specific backfill

Changing an indexed field does not rebuild unrelated fields. A new field index is built by:

1. Pinning a committed source snapshot `S` and schema interpretation.
2. Scanning that field's projections, or canonical records for missing projection coverage, with bounded workers.
3. Capturing live changes after `S` in a separate stream.
4. Publishing immutable partial build artifacts with durable range checkpoints.
5. Reconciling historical coverage with the delta stream, validating revisions and liveness, then transitioning to READY.
6. Activating only after all required shards report sufficient complete coverage via a collection/catalog activation epoch.

The new index remains unavailable for complete-result queries until its coverage is complete for the advertised snapshot. During rebuild the old active definition continues to serve queries; a query may optionally use index-plus-scan over uncovered ranges, or receive `not ready`. Partial results require an explicit flag. The ≤30-second normal search-freshness target applies to **active index tails**, not the time required for a historic backfill.

For 100M–1B documents, backfill parallelism is bounded by per-worker RAM and global I/O/CPU reservations, not an attempt to load complete field columns into memory.

### Indexing and visibility have separate watermarks

Maintain at least:

- `committed_seq`: committed canonical log prefix per shard;
- `projection_seq` / projection coverage by field;
- `index_seq` and coverage by index definition and physical generation;
- `visibility_seq` and a visibility-generation dependency set for committed direct mutations and completed filter deletion jobs.

All of these live in one `derived_checkpoints` structure in the manifest, so the planner and recovery read every watermark from one place. A simple `min(index_seq)` is insufficient: query execution must also confirm range coverage and correct visibility for the chosen read snapshot. BM25-only queries need not wait for ANN indexing. Hybrid queries pin mutually compatible component generations or explicitly report their freshness differences.

## Independent visibility generations and delete-by-filter

This section supersedes the earlier model in which `DeleteByFilter` is executed in ordered indexer replay and updates a per-document-segment deletion bitmap in the indexer's generation.

### Three generation concepts

| Generation | Owns | Published by |
| --- | --- | --- |
| **Index generation `I`** | BM25 postings, filter indexes, ANN partitions, rowset maps and index-specific statistics | Asynchronous index builders |
| **Visibility generation `V`** | Current/superseded/deleted DocKey exclusions; completed snapshot-bound delete jobs; optional per-rowset bitmap accelerators | Visibility workers, which consume direct mutations (`DeleteById`, and the predecessor of each upsert, found through the PK directory) as well as completed delete jobs; hence `visibility_seq ≤ pk_directory_seq` |
| **Manifest generation `M`** | An immutable, consistent composition of selected `I`, `V`, seq-ranged canonical files and derived checkpoints | Single serialized per-shard manifest publisher |

A generation is a **logical immutable reference set**, not a copy of all underlying data. New `V` generations normally add immutable tombstone runs and reuse previous base runs. Background consolidation bounds overlay depth and query cost.

```mermaid
flowchart LR
    IX[Indexer] --> I43[I43]
    IX --> I44[I44]
    DW[Deletion worker] --> V8[V8]
    DW --> V9[V9]
    I43 --> M1[M101 = I43 + V8]
    V8 --> M1
    I44 --> M2[M102 = I44 + V8]
    V8 --> M2
    I44 --> M3[M103 = I44 + V9]
    V9 --> M3
```

All updates are **rebased on the current manifest** by the publisher. An index completion must not accidentally revert a newly published visibility generation, and vice versa.

### Delete-by-filter execution

1. Append a `DeleteByFilter` **command** to the canonical log with `job_id`, deterministic typed predicate AST, frozen schema/analyzer interpretation, and per-shard target snapshot cut `S` (normally the committed prefix before this command).
2. A deletion worker independently opens the snapshot at `S`. The ordinary indexer continues normally; it does not execute or wait for the predicate.
3. Resolve matching **live DocKeys at S**, using complete relevant filter indexes plus a scan of unindexed ranges, or waiting for the necessary filter coverage **within the deletion worker only**. Later Put revisions are never deleted merely because their primary key matched at S.
4. Append idempotently chunked `DeleteDocKeys(job_id, chunk_id, keys)` mutations through the **same canonical log**, then `DeleteJobDone` once coverage and completeness have been verified. This preserves deterministic recovery even after historical files are reclaimed.
5. Build a new **visibility generation** containing the resolved exclusion set and its job-completion marker, using immutable compressed runs and optional rowset-local bitmap projections.
6. Publish `V_new` via the manifest publisher combined with the *currently active* index generations. The indexer never rebuilds its own generation just because deletion occurred.
7. Garbage collection and eventual index dead-entry removal proceed later and independently.

For example, a delete command at `seq=200` evaluated at `S=199` deletes a matching live revision at `seq=100` but does not affect a matching new revision at `seq=201`, even if the worker finishes at `seq=1000`.

Resolved keys are logged in the persisted 12 B form; a delete matching half of a billion-document shard logs about 6 GB of `DeleteDocKeys` chunks, so log retention and replication bandwidth must budget for large deletes. The delete worker must pin historical data needed to evaluate S until the resolved DocKey set is authoritative. If the source's filter index lags S, the worker cannot silently ignore uncovered data. Deletion batches are idempotent across retries and restarts; job completion must not publish until every required shard range is covered.

### Visibility and publication semantics

- **Delete-by-ID:** The committed log and latest tail state make exact `get(id)` reflect an acknowledged direct deletion. Search exclusions come from the pinned visibility snapshot plus a bounded committed tail overlay where a stronger read option requests current exclusions.
- **Upsert:** New Put creates a new DocKey; its predecessor becomes invisible to current-state reads, even if stale index postings still mention it. The newest revision may be missing from search until indexed—this is documented eventual search visibility.
- **Delete-by-filter accepted:** The command/job is durable, but matching documents may remain visible until the completed visibility generation activates.
- **Delete-by-filter completed:** Every matching revision at the command's snapshot cut has a durable resolved deletion record and is excluded for **newly opened queries** after its visibility generation is activated.
- **Pinned older queries:** May finish against their old snapshot; strict immediate erasure/revocation is a separate stronger policy.
- **Per-shard atomic activation:** One manifest transition changes the visible set atomically for new shard reads; no partial delete job is advertised as complete.
- **Cross-shard atomic activation:** Requires a catalog-level prepare/activate epoch and coordinated query routing. Without it, completion and visibility are per shard and a multi-shard deletion can be briefly partially visible. Do not claim cluster-wide atomicity by default.

When a large delete is being resolved, ordinary indexing and ingestion continue, subject only to shared CPU/SSD quotas. Huge deletion sets do **not** create or copy complete physical index generations.

### Visibility performance and correctness

Visibility must be applied during candidate production or by bounded continuation—not only to the final unfiltered top-K. Otherwise highly ranked dead candidates can produce incorrect/incomplete results, especially in ANN.

Use compressed DocKey tombstone runs for authority at the derived layer and optionally convert them to index-local Roaring bitmaps for hot rowsets. If rowset IDs differ, translate through DocKeys. Every search captures a compatible manifest and, where required by the chosen consistency level, a bounded committed-tail exclusion cut. Candidate validation should be batched, cache-aware, and avoid payload materialization.

## Vector index: IVF/PQ prototype, SPANN/SPFresh-style target

The original two-stage approach is retained, with one qualification: **stable DocKeys do not make conventional IVF partitions physically convertible to SPANN partitions without repartitioning**. Treat IVF and SPANN as separate replaceable implementations over the same canonical raw-vector and visibility contracts. Build both against the same shard in experiments if necessary.

### Initial IVF/PQ index

- Store versioned coarse centroids, optional centroid ANN routing structure, and PQ/SQ8 codebooks per vector field.
- Use bounded-memory external assignment/build jobs and immutable posting lists whose candidates resolve to DocKeys (directly or through their own immutable rowset).
- Probe selected lists, push down compatible filters, apply visibility, compute approximate distances, rerank bounded candidates against raw-vector projections, merge shard top-K.
- A highly selective filter can trigger exact distance computation over its candidate DocKeys instead of ANN.
- Coarse routing structures and large dictionaries **must not be unconditionally resident**; bound cache pages and admit routing work under a per-node/per-shard budget.
- Codebook versions are explicit; incompatible codes require re-encoding from raw vectors when appropriate, not silent concatenation.

Illustrative codebook layout:

```text
indexes/codebooks/cb-{version}/{field_id}/
    coarse.bin       # representatives + optional navigational graph
    pq.bin           # PQ/SQ8 parameters
```

For PQ with `m` subquantizers and 256 centroids each, an ADC distance table uses `m × 256 × sizeof(f32)` bytes per query (e.g., **64 KiB when m=64**, before additional working buffers). Tune IVF list count, code size, `nprobe`, rerank factor and cache usage experimentally; no formula based solely on `sqrt(N)` guarantees bounded latency at arbitrarily large N.

### Target shard-level SPANN/SPFresh-inspired index

One logical vector index per field per shard, independent of canonical document segment boundaries:

```text
indexes/vector/{field_id}/
  routing/
    root.dat
    pages/*.dat
  partitions/
    p-0001/{base.dat, delta-001.dat, ...}
    p-0002/{base.dat, delta-001.dat, ...}
  partition-manifest-{generation}
```

- SPANN-style balanced partitions, representative routing and deliberate boundary replication support recall with SSD-resident posting lists.
- Fresh vectors are asynchronously routed to bounded buffers and flushed as immutable per-partition delta files; no synchronous ANN update occurs during ingestion.
- SPFresh-style LIRE-inspired maintenance locally splits/merges/reassigns partitions through **copy-on-write** replacement files and atomic generation publication.
- This copy-on-write adaptation is an **engineering hypothesis**, not a claim that the original SPFresh research proves equivalent write amplification or p99 performance. Benchmark it against in-place maintenance under update load.
- The routing layer itself grows with partition count if fully materialized. Use a budgeted hierarchical/paged router or cap active shard sizes and active cached routers. A fixed RAM budget is mandatory even at 1B+ vectors.
- Boundary duplicates are deduplicated by DocKey and filtered through the same visibility view as all other search candidates.
- A SPANN rebuild/repartition is a new vector index generation, built online from raw-vector projections while the previous ANN generation continues serving reads.

ANN partition maintenance, raw-vector compaction, and canonical document compaction are three **independent** jobs.

## BM25 and filtering

- **BM25:** immutable term dictionaries with disk-backed/pageable FST or equivalent lexicon; compressed postings and frequencies (e.g., 128-document blocks), field lengths, skip/block-max scores for WAND/MaxScore. The term lexicon is not required to fit entirely in RAM. Distributed IDF is based on asynchronously aggregated per-collection statistics or a documented approximation.
- **Filters:** compressed equality postings/Roaring bitmaps for selective categorical fields; disk-backed sorted/zone/range structures for numeric/date fields; field statistics guide selectivity-aware planning.
- **Ordinal model:** direct bitmap/posting intersection is valid only when all inputs refer to the same logical rowset. Across independently rebuilt indexes, intersect via stable DocKeys or bounded translation, not numerical equality of ordinals.
- **Execution memory:** use streaming posting iterators and chunked bitmap operations; avoid blindly materializing a corpus-sized candidate bitmap for every query. Selectively push visibility and filters into BM25/ANN scanning.
- **Index garbage collection:** deleted revision entries can remain in physical indexes until the next merge, which produces a new rowset and rebuilds all definitions on it. Visibility correctness must not depend on immediate physical removal.

## Read path and consistency

A shard query pins an immutable manifest containing seq-ranged canonical file roots, specific required index generations and a visibility generation. The query planner verifies index coverage and read semantics before execution.

| Request | Execution |
| --- | --- |
| `get(pk)` | Consult latest committed tail overlay, then the PK directory; resolve the DocKey by manifest seq range and the file's block directory; fetch one record block; verify revision visibility |
| Filter | Use relevant rowset-local postings or disk-backed range iterators; stream candidates, apply visibility |
| BM25 | WAND/MaxScore with bounded candidate heap; apply filter and visibility before completion |
| Nearest neighbour | Filter-aware ANN or selective exact search; visibility-aware candidate expansion; raw vector reranking |
| Hybrid | BM25 and ANN candidate retrieval over compatible snapshots; score fusion (RRF initially); fetch final payloads only |
| Delete-by-filter | Durable job acceptance first; generation activation/completion later |

### Explicit visibility contract

- **Durable point-read correctness:** after an acknowledged shard batch, an exact PK lookup reflects its committed Put/upsert/DeleteById, even if the persistent PK directory lags, by consulting committed tail state.
- **Search freshness:** normal inserts become searchable when appropriate index generations cover them, targeted within 30 seconds at rated load. Query results expose effective per-index/per-shard freshness.
- **Current-revision exclusion:** search must not return superseded/deleted DocKeys that the selected visibility snapshot excludes; stronger `latest-exclusions` reads consult the committed tail exclusion state through an explicit captured cut, at the cost of a tail scan per query; it is opt-in, never the default. There is no promise of seeing newly inserted unindexed revisions in the same result set.
- **Delete-by-filter:** a submitted job does not imply immediate exclusion. A completed and activated visibility generation excludes the job's snapshot-defined DocKeys for new queries on that shard.
- **Snapshot scope:** shard-local generations are atomic; cross-shard query results are not a globally serializable snapshot unless a future distributed snapshot protocol supplies one.
- **Candidate exhaustion:** if deleted/highly filtered candidates dominate top-K, continue probing within budget, return fewer results with an explicit `incomplete` indicator where appropriate, or use a documented exact fallback. Do not silently claim complete top-K on exhausted ANN budgets.

### The unindexed tail

The tail is logically bounded by the lag of derived PK/index/visibility projections, **not inherently by 30 seconds**: a failed worker can lag for hours. Therefore keep a strict memory bound, spill to sorted runs when necessary, and use backpressure/admission control where the configured lookup/freshness guarantees cannot be met. The tail is rebuilt from the canonical committed prefix after the last durable derived checkpoint. `refresh=true` can optionally brute-force a bounded tail, but must observe its query memory/I/O limits.

## Manifests, generation composition, and garbage collection

**A derived file is either referenced by a committed manifest, being staged for future publication, or garbage.** The active canonical log is separately governed by its committed-prefix protocol. A background writer creates complete immutable files, syncs them, publishes all referenced final filenames, and only then advances the manifest pointer.

### Manifest publication

```text
CURRENT                  # atomic pointer to manifest
MANIFEST-000217          # immutable complete shard state, versioned + CRC
MANIFEST-000216          # retained while pinned by readers/jobs/replicas
```

Safe ordering:

1. Write staging artifact files; sync file contents, including any required directories.
2. Move them to their final immutable names; sync containing directories.
3. Write and sync a new manifest that references **existing final filenames** and incorporates the **latest** published independent updates.
4. Atomically replace `CURRENT` and fsync its parent directory.
5. Retire obsolete files only after snapshot/job/replica pins are released.

A **single per-shard publisher** (or CAS-and-rebase equivalent) serializes manifest edits. Independent workers provide *proposed deltas*; they do not write an old full-manifest snapshot over a newer one. A full manifest should be used while its bounded size remains practical; otherwise consider an immutable manifest tree/delta representation, keeping the same atomic root publication.

### Illustrative manifest structure

```text
manifest_id
committed_canonical_checkpoint / active_segment
canonical_segments[]              # authoritative physical files, each with [first_put_seq, last_put_seq]
pk_root, ops_root
rowsets[]                         # rowset id -> immutable DocKey map, one per index segment
projections[]                     # field coverage and seq-ranged file roots
vector_projections[]              # seq-ranged raw-vector files per field
derived_checkpoints               # committed_seq, pk_directory_seq, projection_seq[], index_seq[], visibility_seq
index_definitions[]:
  index_id, active_generation, coverage[], index_seq, files[]
visibility:
  visibility_generation_id
  base_root, delta_runs[], effective_mutation_cut
  completed_delete_job_ids / durable job marker references
vector_partition_roots[]
retention_pins[] / durable GC barriers
```

The manifest links immutable index and visibility generations; it does not imply all fields share the same index watermark. Durable job progress and catalog activation state require their own explicit checkpoints and recovery logic.

### Snapshot lifetime and GC

Readers, online index backfills, snapshot-bound delete jobs, and replica bootstrap tasks all pin the canonical/index/visibility artifacts they require. GC takes the union of all live roots before removing files. Physical document compaction publishes replacement canonical files with their seq ranges; it **does not** create a new BM25/filter/ANN generation. Visibility-run compaction publishes a new visibility representation with equivalent exclusions; it does not rewrite search indexes.

For cross-shard schema-index activation, a catalog epoch waits for complete shard preparations before advertising the new index definition. Cross-shard atomic delete activation is an optional stronger protocol, not an automatic consequence of per-shard manifests.

## Crash recovery and replication boundaries

Recovery operates over the authoritative committed state **before** rebuilding or mounting derived structures.

| Failure | Required recovery behavior |
| --- | --- |
| Torn/incomplete active block | Stop at first invalid record/block; truncate or ignore invalid tail, respecting committed batch boundaries |
| Missing `BatchCommit` | Do not expose a partially appended batch, even if earlier records have valid CRCs |
| fsync succeeded, ACK lost | Recover committed batch and dedupe retry by `op_id` within the documented window |
| Follower has locally durable, uncommitted suffix | Reconcile/discard using replicated committed prefix and leader term; CRC validity does not establish quorum commit |
| Crash during projection/index/visibility build | Keep prior published generation; drop or resume staging files from checkpoints |
| Crash during deletion job | Reconstruct accepted job/chunks from canonical log, resume idempotently; do not publish half-resolved visibility as complete |
| Crash during canonical compaction | Manifest still references old authoritative files unless the replacement files and their seq ranges were atomically published |
| Crash during `CURRENT` replacement | Accept only a valid old or new committed manifest root; ignore unreferenced outputs |
| Crash during GC | Recompute reachability from all live roots and retention pins before deleting anything else |

Startup order: load valid manifest; establish replicated committed prefix (or local durable prefix); recover complete batches; recover committed-tail overlay; mount derived roots compatible with canonical checkpoints; begin serving point reads; resume index, visibility, compaction and GC workers. Search is enabled only for index/visibility combinations with verified coverage.

The shard leader ships **canonical log mutations** as the authoritative replication stream; it may also ship verified immutable derived index/visibility artifacts as optimizations. The catalog/cluster consensus system must not be confused with document-write quorum tracking. Leadership fencing epochs prevent stale writers after relocation.

## Memory budgeting and I/O scheduling

All pools are hard-budgeted; all large work is chunked and has a bounded spill/fallback path. Node budgets further subdivide by tenant → collection → shard, with protections against one large tenant evicting every other tenant's hot data.

| Pool | Bounded by | Special concern |
| --- | --- | --- |
| Ingest and batch compression | Explicit group/record size and buffer count | No per-document secondary write |
| PK/tail overlay and dedupe cache | RAM budget + disk spill/expiry | Keeps acknowledged get-by-ID correct during lag |
| Index builders and schema backfills | Fixed worker memory × admitted workers | Independent of canonical segment size |
| Delete-by-filter workers | Fixed iterator buffers and output batches | Must not starve normal indexing |
| BM25/filter dictionary blocks | Cache budget | Vocabulary may grow with N: no always-resident FST mandate |
| ANN routing and candidate buffers | Global routing/cache/query budget | Shard × field × partition count can grow |
| Query candidate/filter operations | Per-query reservation and global concurrency cap | Stream rather than materialize huge bitmaps |
| Canonical/visibility/index compaction | Background I/O and worker limits | Enforce temporary free-space reserve |
| OS page cache, fds and kernel buffers | Operational memory/file-handle budget | Memory mapping alone is not a RAM guarantee |

Increasing RAM allows more cache, concurrency and buffers until CPU/SSD/replication/indexing capacity saturates. The engine must expose indexing debt, delete-job lag, projection lag, active shard count, p95/p99 read latency during writes, RSS, SSD IOPS and write amplification.

For an initial I/O implementation, prefer positioned reads/writes and an engine-owned block cache; benchmark `io_uring`, `O_DIRECT`, and thread-per-core later. Per-tenant token buckets and reserved lanes prevent delete/backfill/relocation traffic from starving foreground reads and writes, without indefinitely starving maintenance.

## Multi-tenancy and clustering

- Collection identifiers are globally unique; routing uses `(tenant_id, collection_id, pk)`.
- An over-provisioned ring of virtual shards is assigned to physical nodes by an epoch-versioned placement map. A shard can move without changing DocKeys or rewriting postings; a later split preserves origin lineage.
- Online relocation copies a pinned canonical+derived manifest state, streams the committed log suffix, verifies file hashes, transfers leadership under fencing, switches routing, and then retires old copies.
- A newly joined node can coordinate queries immediately, but cannot perform local shard searches until it has the shard files or an accessible remote storage tier.
- Replica leaders may build and ship immutable index and visibility artifacts to followers; followers validate coverage and participate in searches only when their pinned generations are eligible.
- Per-tenant quotas govern RAM, SSD I/O, CPU, indexing/deletion concurrency, storage and build/compaction debt. Shard reassignment balances bytes **and** ingest/query pressure, not just document counts.
- Catalog-level activation epochs are required for **collection-wide** schema-index changes and optional all-shard delete-by-filter visibility; per-shard manifest publication alone is insufficient.

## Engineering approach and testing

1. **Filesystem behind a testable trait.** Implement real and fault-injecting backends. Test torn records, corrupt checksums, incomplete batches, rename/fsync ordering, and crashes during every publication phase. Simulate failed fsync; no software can guarantee durability if a device dishonestly reports flush completion.
2. **Format crate with golden files.** Freeze record types, fixed header byte layouts, endianness, checksums, version flags, and migrations through fixtures and compatibility tests.
3. **Reference model and property tests.** Random batches, retries, upserts, direct deletes, filter deletes, schema changes, compaction, crash/restart, and shard split/relocation against an in-memory logical model.
4. **Invariant-focused tests.** After arbitrary document relocation, search-index files and rowset ordinal maps are byte-identical; canonical files always have disjoint seq ranges; every index definition on a segment references the same rowset id. After arbitrary index compaction, canonical documents remain unchanged. Independently published `I` and `V` never regress one another in the manifest.
5. **Deletion race tests.** Start delete at S; concurrently upsert matching PK, rebuild its filter index, split a shard, and crash before/after `DeleteJobDone` and visibility activation. Ensure only revisions live at S are targeted and activation is atomic at the promised scope.
6. **Benchmark harness first.** Measure ingestion and exact reads under fixed RAM while growing from small data through 100M+ documents. Add concurrent BM25/ANN, backfills, deletion jobs, compactions and relocations. Test RAM caps and SSD I/O starvation, not just idle-case throughput.
7. **Runtime.** Tokio for network/control, bounded CPU pools for tokenization, compression and index building. Core crates may include `bytes`, `zstd`/`lz4`, `crc32c`, `fst`, `roaring`, `blake3`, and `proptest`. Keep `unsafe` confined to audited low-level I/O where needed.
8. **Repository `INVARIANTS.md`.** Put the core principles above alongside precise committed-prefix, DocKey, rowset, snapshot, deletion-job, and manifest-publication invariants. Require tests for changes to any one of them.

## Decisions locked, remaining questions, and next design topics

### Decisions from this revision

- The **canonical log is the only synchronous durable mutation write**; dedicated raw-vector files, the PK and op directories, visibility artifacts, and all search indexes are asynchronous derived state.
- **BatchCommit**, committed-prefix verification and durable dedupe semantics are explicit; `BatchStart` alone is insufficient.
- **Stable DocKeys** represent document revisions and survive physical relocation, compaction, shard movement and split lineage.
- **Logical index rowsets** supply compressed ordinals without binding postings to document-file offsets.
- **Canonical and raw-vector files are seq-ranged**; location is computed from the manifest, and compaction merges only seq-adjacent files. There is no locator directory. Compaction never touches BM25/filter/ANN index generations.
- **One rowset per index segment, shared by every index definition**; backfills attach to existing rowsets; merges rebuild all definitions in lockstep.
- **Phase 1 is fenced** to the log, op directory, seq-ranged files, PK directory, tail overlay, manifest/GC and `get(pk)`.
- **Index generation `I` and visibility generation `V` are independent** and composed atomically by manifest generation `M`.
- **Delete-by-filter is an independent snapshot-bound job**, not a blocking action in the indexer's ordered processing loop.
- Resolved DocKey deletions are made authoritative through the same canonical log and published as a new visibility generation; physical index cleanup is deferred.
- Field indexes are versioned independently by definition hash and can be backfilled online from field projections.
- IVF/PQ is a replaceable prototype; SPANN/SPFresh-style immutable partition maintenance is the long-term vector direction subject to benchmarking.
- Memory limits apply to vocabulary, full filter results, ANN routers, query fan-out, log tails and background workers—not just caches.

### Open engineering questions

- [ ] PK directory LSM parameters: run sizes, bloom bits per key, read and compaction amplification.
- [ ] Rowset table layout and the merge policy that keeps rowsets at or below the maximum size.
- [ ] Stronger search-read policy for committed direct deletes/upserts before a new visibility generation publishes.
- [ ] Quorum committed-prefix and dedupe recovery protocol across leadership changes.
- [ ] Cross-shard snapshot cuts and optional atomic delete-by-filter activation.
- [ ] Visibility-overlay representation, consolidation thresholds, and worst-case delete density.
- [ ] Field-projection policy; dense versus sparse raw-vector storage threshold.
- [ ] PQ versus SQ8; SPANN paged-routing recall/p99 and copy-on-write LIRE write amplification.
- [ ] Exact max segment size, max rowset size, active-segment age and durability group-commit policy.
- [ ] Disk free-space reservations and throttling policies during large deletes, backfills and rebalancing.

### Next detailed component designs

1. **ADR-001 — Canonical log, batch atomicity, committed prefix and retry deduplication.**
2. **ADR-002 — Stable DocKey, PK directory, seq-ranged location, shared logical rowsets, and exact tail reads.**
3. **ADR-003 — Index/visibility generation composition, manifest publication, snapshots, and GC.**
4. **ADR-004 — Delete-by-filter snapshot resolution, durable DocKey outcomes, and atomic visibility activation.**
5. Block cache, query executor, per-index coverage/backfill, vector routing under fixed RAM, and cluster placement/replication.

## Research and reference implementations

The following are background references, not dependencies or guarantees of the proposed architecture:

- **SPANN** — SSD-oriented approximate nearest-neighbour indexing with balanced partitions and boundary replication (NeurIPS 2021).
- **SPFresh** — Incremental rebalancing of disk-based vector indexes through localized updates (SOSP 2023). This design's immutable copy-on-write adaptation requires independent validation.
- **Tantivy / Lucene** — Rust/full-text and mature postings, BM25, and merge designs.
- **FoundationDB Record Layer** — Resumable online index-building and range coverage during ongoing writes.
- **LSM-tree design patterns** — Bounded memtables, immutable runs, compaction and persistent key/locator directories.

---

*This document defines the current engine architecture and consistency intentions. Numerical thresholds are tuning candidates, not measured performance guarantees. Components labeled as open questions must be settled before disk-format compatibility is promised.*

# Invariants

Rules the engine relies on for correctness. Every invariant names the tests that guard it; a
change to an invariant changes those tests in the same commit. Vocabulary follows `GLOSSARY.md`.

## Core principles (design doc, "Core principles and invariants")

1. The Canonical log is the only synchronous durable mutation write.
2. Authoritative state is compacted canonical state plus the committed log tail.
3. Identity, location, visibility and discovery are separate: a DocKey never changes when its bytes move; location is computed from `put_seq` and the manifest's seq-ranged file list.
4. Indexes, Projections, the PK directory and Rowsets are derived and rebuildable; published generations are immutable.
5. Document compaction never implies search-index rebuilding.
6. Deletion work does not block indexing.
7. Index and Visibility generations are composed atomically per Shard by one serialized Manifest publisher.
8. RAM is an enforced budget, not a function of N.
9. Published artifacts are immutable and crash-safe: stage, sync, publish via manifest, then GC once unpinned.

Later beads add the committed-prefix, Rowset, Snapshot, Delete job and Manifest-publication invariants below.

## On-disk format (`thoth-format`)

**F1. Fixed widths, little-endian, versioned.** Every multi-byte integer is little-endian with a fixed width. Every file opens with the 64-byte `FileHeader` carrying `FORMAT_VERSION`, owning tenant, collection, origin shard and segment id. Decoders reject any other version (`UnsupportedVersion`). Guarded by: `tests/golden.rs` (all), `a_file_header_rejects_bad_magic_bad_crc_unknown_version_and_short_input`.

**F2. Golden fixtures pin every layout.** `thoth-format/tests/golden/*.hex` are hand-annotated byte layouts. Decoding a fixture yields the expected value and encoding that value reproduces the fixture byte for byte. Changing a layout means bumping `FORMAT_VERSION` and adding fixtures; existing fixtures are never edited to match new code. Guarded by: `tests/golden.rs`.

**F3. Magic per file kind.** Pack header `PDSH`, block directory `PDSD`, seal footer `PDSE` as the Pack's last 4 bytes. An active (unsealed) log never ends in a valid footer. Guarded by: `a_file_header_rejects_…`, `a_seal_footer_rejects_…`, `an_unsealed_pack_has_no_valid_footer`.

**F4. Every byte is under a CRC32C.**
- File header: CRC over bytes `0..60`.
- Log frame: CRC over the `len` field and `tag | seq | body`, so a corrupt length is caught too.
- Block: CRC over block-header bytes `0..20` and the compressed bytes, so a header cannot be paired with the wrong body.
- Seal footer: CRC over bytes `0..40`.
- Block directory: CRC over the entry count and entries, plus its own file header CRC.

Guarded by: `every_single_bit_flip_in_a_frame_is_rejected` and the per-object rejection tests in `tests/failures.rs`.

**F5. Frame decode order makes recovery decidable.** `LogRecord::decode` checks, in order: the length bound (`RecordTooLarge`, before any read), presence of the whole frame (`Truncated`), CRC (`BadCrc`), then content (tag, limits, trailing bytes). Hence every strict prefix of a valid frame is `Truncated`: recovery treats `Truncated` at the log tail as a torn write to cut, and anything else as corruption. Guarded by: `every_strict_prefix_of_a_frame_is_truncated`, `a_corrupt_length_beyond_the_frame_limit_is_rejected_before_reading`.

**F6. Frame layout.** `len u32 | crc32c u32 | tag u8 | seq u64 | body`; `len` counts `tag..body`. Tags: BatchStart 1, Put 2, DeleteById 3, DeleteByFilter 4, DeleteDocKeys 5, DeleteJobDone 6, BatchCommit 7. Every record has a Seq; only a Put's Seq becomes a DocKey. A BatchCommit's own Seq is the Batch's final Seq. The same frames fill Pack blocks.

**F7. Canonical record framing.** A Put body is `pk_len u16 | pk | vector_count u8 | (field_id u16 | dims u32 | dims × f32)* | payload_encoding u8 | payload_len u32 | payload`. Vectors sit outside the payload (ADR-0002). `payload_encoding` 1 is CBOR; a new encoding is a new value, not a format break. Unknown values are rejected. Guarded by: `record_put.hex`, `an_unknown_payload_encoding_is_rejected`.

**F8. Payloads are one CBOR map keyed by `u16` field id.** Anything else, including text, negative or out-of-range keys and trailing bytes, is `InvalidPayload` or `TrailingBytes`. Guarded by: `a_payload_must_be_one_map_keyed_by_u16_field_ids`, `put_payload_fixture_is_the_cbor_the_payload_codec_writes`.

**F9. Limits are enforced on both sides.** The encoder never writes what the decoder would refuse, and on refusal leaves its output buffer untouched. The decoder enforces the same limits on untrusted bytes and bounds every allocation by bytes actually present. The limits are in `thoth_format::limits`:

| Limit | Value |
| --- | ---: |
| Primary key | 512 B |
| Canonical record (payload + inline vectors) | 64 MiB |
| Frame body | record + 64 KiB |
| Block | 256 KiB target max + one maximal frame |
| Client batch | 64 MiB or 10,000 records |
| Active fields per collection | 4,096 |
| Vector fields per record | 16 |
| Vector dimensions | 16,384 |
| Block target | 64–256 KiB |
| Rowset | 64 Mi DocKeys |
| Op id | 128 B |

Guarded by: every `*_is_refused*` test, `a_huge_doc_key_count_is_truncated_not_an_allocation`, `a_block_directory_rejects_corrupt_entries_and_impossible_counts`, `decoding_arbitrary_bytes_never_panics`.

**F10. DocKey persists as 12 bytes:** `origin_shard_id u32 | put_seq u64`. The collection is implied by the containing file. Guarded by: `doc_key_round_trips_golden_bytes`.

**F11. Pack layout.** `FileHeader(PDSH) | (BlockHeader | compressed bytes)* | SealFooter`. The block header is `compressed_len u32 | uncompressed_len u32 | first_put_seq u64 | dict_id u32 | crc32c u32`. The footer is `record_count u64 | last_seq u64 | min_put_seq u64 | max_put_seq u64 | block_count u32 | footer_len u32 | crc32c u32 | "PDSE"`, where `[min_put_seq, max_put_seq]` is the Pack's range in the manifest. Header flags bits 0..8 name the block codec, with 0 meaning uncompressed. Other bits are reserved and written as 0.

**F12. Block directory keyed by `first_put_seq`.** `.dir` is `FileHeader(PDSD) | entry_count u32 | (first_put_seq u64 | offset u64)* | crc32c u32`, strictly increasing in `first_put_seq`. `locate(seq)` returns the last block starting at or before `seq`. Whether `seq` is inside the Pack at all is the manifest's range check. Entries are 16 B, not the design doc's "about 12 B": offsets are `u64` so no Pack size limit is baked into the format. Guarded by: `block_directory_round_trips_golden_bytes`, `block_directory_locates_the_block_whose_range_holds_a_put_seq`.

## Filesystem (`thoth-engine::fs`)

**S1. The engine reaches the disk only through `Fs`.** No `std::fs` in engine code, so `FaultFs` can fail, tear or crash any operation.

**S2. `create` never clobbers.** It fails with `AlreadyExists`, and `open` requires existence. Staging files therefore cannot silently overwrite published ones. Guarded by: `real_fs_create_refuses_to_clobber_and_open_requires_existence`.

**S3. Durability needs an explicit sync.** `sync_data`/`sync_all` issue `F_FULLFSYNC` on macOS and `fdatasync`/`fsync` on Linux. A rename, create or remove is durable only after `sync_dir` on the parent. `rename` atomically replaces its target. Guarded by: `real_fs_rename_replaces_the_target_atomically`.

**S4. Fault semantics.** Ops are counted per `OpKind`, 1-based, from `FaultFs` creation, and each fault fires once. `fail_at` returns `Injected` without performing the op, and the fs keeps working. A failed sync makes nothing durable. `crash_at` and armed `crash_point`s cut the power. After a power cut, every op on the fs and on handles opened through it is `Crashed`. Guarded by: `thoth-engine/tests/fs.rs`.

**S5. A power cut keeps only durable state.**
- File bytes become durable on `sync_data`/`sync_all` of that file.
- A directory entry (create, rename, remove) becomes durable on `sync_dir` of its parent, and only that parent.
- Files that existed before the `FaultFs` first touched them are durable. Paths it never touched are left alone.
- `recover()` cuts the power if it is still on. It rewrites every touched path to its durable state once, then returns the underlying fs.
- Unsynced bytes are dropped. With `with_partial_writes(seed)`, a seeded random prefix of each file's unsynced appended bytes survives. Unsynced overwrites and truncations are always undone.
- `tear_append` models an in-order device flush: the file's bytes up to the tear survive, synced or not.
- Known gap: directories count as durable as soon as `create_dir_all` returns.

Guarded by: `thoth-engine/tests/fs_durability.rs`, including the property `recovery_is_a_prefix_consistent_subset`. A file exists after recovery iff a dir sync followed its create. Its bytes are a prefix of what was written and at least what was synced. Without partial writes, they are exactly what was synced.

## Configuration and memory (`thoth-engine::config`, `telemetry`)

**C1. Every threshold is an `EngineConfig` field.** Engine logic takes no tuning numbers from literals. Format limits (F9) are constants, not config. Config may tighten them, never exceed them.

**C2. Pools fit the budget.** The sum of every `Pool` budget, counting each frozen memtable and each index-build worker, is at most `memory.engine_budget_bytes`. Every pool is non-zero, and ingest holds one maximal batch. Guarded by: `the_pool_sum_counts_frozen_memtables_and_every_index_worker`, `validation_rejects_each_kind_of_nonsense`.

**C3. Sealing leaves room for freshness.** `log.seal_age < search.freshness_target`.

**C4. Pool bytes are observable.** Each pool reports `thoth_pool_bytes{pool}` and `thoth_pool_budget_bytes{pool}` through the `metrics` facade. Reading a `MetricsSnapshot` never resets a value. Guarded by: `tests/telemetry.rs`.

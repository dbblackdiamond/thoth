---
status: accepted
---
# PK and op directories run on fjall, and the committed tail is its memtable

Everything else in the engine is built in-house, so an off-the-shelf LSM is the surprise. The PK directory and operation directory are rebuildable derived state with a point-lookup-only access pattern, so we use fjall (pure Rust, bloom filters per run, bounded block cache, keyspaces) rather than writing runs, blooms and compaction ourselves. The design doc describes a committed-tail overlay and a separately lagging PK directory; we collapsed them: the overlay is the LSM memtable, a spill is a flush to L0, and `pk_directory_seq` is the Seq covered by durable runs. Memtables rotate at their byte budget with a short queue of frozen ones; a write stall exists only as a last-resort valve, and the gate asserts it never fires.

Amended (2026-10-27, ds2.3): fjall is used directly, with no trait in front of it. The PK and Operation directories each wrap one fjall keyspace in a small module (`log::pk`, `log::ops`), which make every fjall call; elsewhere only `fjall::Error` appears, inside `LogError`.

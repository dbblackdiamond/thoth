---
status: superseded
---
# A Shard is replicated by an In-sync set kept in the Catalog, not by a Raft group of its own

Superseded by [ADR-0019](0019-replication-by-a-raft-group-per-shard.md) (owner, 2026-12-22).

A Shard's Primary Replica ships its Canonical log to its Secondary Replicas and acknowledges a Batch once every Replica of the Shard's In-sync set holds it durably. The In-sync set is part of the Catalog. Only a Catalog change removes a failed Replica from it or names another Primary Replica, and each change of Primary Replica raises the Shard's Primary term, under which the Replicas refuse the old one (`docs/design/clustering-design.md` section 9, the scheme of PacificA and of Kafka's in-sync replicas). The Canonical log stays the only log of a Shard.

## Considered Options

- **A Raft group per Shard.** A Batch is acknowledged by a majority, so one slow Replica does not stall writes, and a Shard replaces its own Primary Replica without the Catalog. Rejected: it needs three copies to survive the loss of one where the In-sync set needs two; it makes the Canonical log a Raft log, or puts a second log beside it; and a few hundred Shards would each run their own elections and heartbeats.
- **Asynchronous copies.** The Primary Replica acknowledges after its own sync and the others follow. Rejected: a change of Primary Replica can lose acknowledged writes, which the client contract forbids.

## Consequences

- A failed Secondary Replica stalls its Shards' writes until the Catalog has removed it from their In-sync sets, and a failed Primary Replica stalls writes and gets until the Catalog names another: about 5 and 15 seconds as starting targets.
- A Shard cannot change its In-sync set or its Primary Replica while the Catalog cannot change, that is while the voters have no majority.
- With `min_in_sync` 1 an In-sync set can shrink to the Primary Replica alone, and the Shard then has one copy of its newest writes. `replicas` 3 with `min_in_sync` 2 has no such window.
- If every in-sync Replica of a Shard is lost, the Shard is unavailable. Making a Replica that was catching up the Primary Replica can lose acknowledged writes and is an explicit operator call.
- A Replica that returns after a change of Primary Replica may hold Batches that were never acknowledged and that the new Primary Replica lacks. It cuts its log back to where the two agree before it copies again, so nothing may be derived from a Batch before it is committed.

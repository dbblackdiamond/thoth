---
status: accepted
---
# The Catalog is replicated by openraft

A cluster's Nodes agree on the Catalog through a Raft group among themselves (`docs/clustering-design.md`, decision of 2026-11-26: no Kubernetes API, no external store). We use the `openraft` crate for it, pinned exactly, and do not write Raft ourselves. Its log store, state machine, snapshots and network are traits the application implements, so every write goes through the engine's `Fs` seam and every message through our transport seam; it has non-voting members, membership changes and snapshots; and the owner has run it on another project.

## Considered Options

- **tikv's `raft`**: no I/O, no timers and no transport of its own, the caller drives `tick()`, which fits deterministic simulation by construction. Rejected for the code it leaves us to write (the driver loop, replication and snapshot plumbing) and because its last release was in March 2023.
- **Our own Raft**: rejected; a consensus implementation is the last thing to write when a tested one exists.

## Consequences

- openraft's timers run inside it, on a runtime trait. The first clustering task is to show that a seeded simulation of three Nodes over `FaultFs`, a stepped clock and the in-memory transport, with crashes and partitions, replays identically. If it cannot, the simulation tests of the Catalog are weaker than the engine's, and that is the known price of this choice.
- openraft is before 1.0 and its API still breaks between releases (0.10.0 followed 38 alphas). The version is pinned with `=`, as every dependency is, and an upgrade is a task of its own.
- Only the Catalog goes through it. A Shard's writes are replicated by the In-sync set through the Canonical log and never through a Raft log.

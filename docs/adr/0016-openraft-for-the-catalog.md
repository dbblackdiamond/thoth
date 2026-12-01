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

## Measured: a seeded simulation replays (thoth-ng-yyyx.2, 2026-11-30)

**It replays, and the price named above is not paid.** `thoth-server/tests/raft_replay.rs` runs three Nodes of `openraft` 0.10.2 in one process, each over its own `FaultFs`, through the in-memory transport (5% of messages lost, each held up to 20 ms), in tokio's paused time on one thread. One seed draws everything: the messages' fates, power cuts at an operation of a Node's coming writes (with a random subset of its unsynced directory entries kept), each Node's restart time, partitions and heals, the writes and the Node each is sent to, and openraft's election timeouts. A run of 30 virtual seconds, then healing until all three Nodes apply the same entries, records each change of a Node's state, term, Leader and last applied entry, each cut, restart, partition and acknowledged write, at its virtual instant. Run twice, seeds 1 to 3 give the same record and the same entries, and so did seeds 1 to 12 in a one-off sweep. Each run also holds Raft to its promises: one Leader per term, every Node's applied entries a prefix of the longest, no entry applied twice, no acknowledged write lost. openraft's own storage suite passes on the same log store and state machine.

**What openraft does on its own.** It never touches a disk: the vote, the log and the snapshots go through its storage traits, which `thoth-server/src/raft.rs` writes through `Fs` (`raft-log` and `raft-snapshot`, each written whole as the catalog writes its versions). It reads the time only from its runtime's `Instant`, tokio's, and waits only on its runtime's sleeps, so in paused time its heartbeats and elections run on the virtual clock; `SystemTime` appears only in its log lines. Its one random draw, the election timeout, comes from the runtime's `thread_rng()`, which `openraft_rt::deterministic_rng` takes from a seed carried by each task: a `Raft` is created inside `Runtime::scope(seed, ..)`, and creating one outside a scope panics. The stepped clock is tokio's paused clock, not the engine's `ManualClock`: openraft has no `Clock` seam, and needs no wall time.

**What was not deterministic, and is fixed.** tokio's `watch::Receiver::changed()` waits on one of eight `Notify`s chosen by tokio's thread RNG, which only `Builder::rng_seed` seeds, an API behind `--cfg tokio_unstable`. openraft wakes each Leader's replication to each Node through a watch, so those tasks woke in another order each run, sent their messages in another order, and the messages drew other fates: runs parted a few virtual seconds in. `Runtime` (`thoth-server/src/raft/runtime.rs`) is tokio with that seed, and a watch whose receivers are woken through a single `Notify`, in the order they wait. Building the workspace with `--cfg tokio_unstable` was rejected: a build-wide flag for a test, which a `RUSTFLAGS` set in CI silently replaces.

**What a simulation must keep.** One thread, paused time, every task spawned inside a seed's scope (openraft's spawns derive one; a test spawns through `Types::spawn`), and nothing in the simulated code that orders by an unseeded draw: no tokio `watch`, no `tokio::select!` without `biased;`, no order taken from a std `HashMap`, no `spawn_blocking`. A dependency upgrade can bring such a source back; this test is what catches it, at the first virtual instant where two runs part.

**What it does not cover yet.** The in-memory transport answers or fails at once, so the network ignores openraft's RPC deadlines; the HTTP/2 transport must honour them. A cut lands at an operation of a Node's writes, chosen ahead by the driver, not at every operation in turn as the engine's crash tests do. Membership changes, non-voters and reads are not exercised. The state machine was a stand-in until the Catalog was applied from the log (thoth-ng-yyyx.7); the simulation now writes Catalog changes, each a create, and checks the Collections every Node applied.

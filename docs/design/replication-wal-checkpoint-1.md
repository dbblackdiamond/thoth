# Checkpoint 1: the replication core

The first of the three decisions in `replication-wal-design.md`, section 12 (bead `thoth-ng-5eyq.24`). The replication core now runs in one process, without a Server:
- the Engine applies committed Batches only;
- the Replication WAL;
- a Replication group of three Data Replicas;
- exact gets through a Read barrier;
- recovery from the Replication checkpoint;
- Op id expiry by replicated time.

The question is whether this core is simpler and sounder than the In-sync design (`feat/ha`), enough to build the cluster on it.

Branch `feat/new-ha-prototype` at `29151cc9`, 44 commits from `main`, and `c9892404` for the one bug the whole-core run found (.32).

## Seeds and bugs

**Seed runs.** Each run has 150 steps over three Data Replicas. Failures drawn:
- partitions, both ways and one way;
- a Primary Replica cut off;
- lost, delayed and reordered messages;
- restarts;
- power cuts: between steps, with writes in flight, and inside a Replication WAL sync;
- clocks hours apart;
- catch-ups of more than one message's worth of entries;
- expiry waves under different retention periods;
- a stalled Engine writer.

After every step, every Replica's records, every write's answer and every get are checked against an independent model.

| Sweep | Seeds | Failed |
|---|---|---|
| .23, before and after its review | 10,000 twice | 0 |
| .4, before and after its review | 2,000 twice | 0 |
| .5 | 2,000 | 0 |
| .7 | 2,000 | 0 |
| The whole core, at `29151cc9` | 10,000 | 1: seed 6646, bug .32 (4 h 44 min on 14 threads) |
| After .32's fix, at `c9892404`: seeds 5,000 to 6,999 | 2,000 | 0 |

**Bugs filed**, as child bugs of the epic:

| Class | Open | Closed | Beads |
|---|---|---|---|
| commit-decision | 0 | 0 | |
| speculative-data | 0 | 0 | |
| stale-read | 0 | 1 | .31: a retry of a committed Batch refused by a later vector registration on a Primary Replica behind on the original; present since .1, fixed in .7 |
| catch-up | 0 | 0 | |
| liveness | 2 | 1 | .28: a Primary Replica past its leader lease refuses writes while openraft still reports it Leader (for .6). .30: a hand-over to a Data Replica just restarted or power-cut never completes (for .18). .32: a Data Replica cut off for close to an election timeout deposed a healthy Primary Replica when the link healed, because openraft's Pre-Vote was off; fixed in `c9892404` |
| new | 1 | 0 | .29: openraft keeps a Primary Replica removed from the Data Replicas leading (for .10) |

None of the bugs loses an acknowledged write:
- .28, .29 and .30 are openraft behaviours the cluster beads must route around.
- .32 was the core's own, one configuration setting, found by the 10,000-seed run. It is fixed: Pre-Vote is on, a test that fails without it shows a cut-off Data Replica rejoining without an election, and seed 6646 passes.

**Defects caught at review.** Each bead's independent review also found defects in the bead's own code, all fixed before its merge, each with a test shown to fail without its fix:
- .1: 5
- .2: 4
- .3: 5
- .4: 8
- .5: 9
- .7: 5, one of them .31

They are counted in each bead's time and not filed.

The worst ones:
- .3's state machine hung when a follower caught up 64 or more entries at once.
- .5 published a Replication checkpoint with policy version 0.
- .7 judged a retry against a lagging Applied position (.31).

**For comparison.** The In-sync design's epic (`thoth-ng-6xc9`) filed 61 bugs among its 118 beads in 7 days and stopped unfinished.

## Time against the estimate

The estimate is `replication-wal-estimate.md`; its days are days of work. Times are an agent's wall clock from claim to merge, gates and seed sweeps included.

| Bead | Estimate (days) | Took |
|---|---|---|
| .1 Committed-Batch application | 0.75 | about three quarters of a day, with the recovery model's fixes |
| .2 Replication WAL | 0.5 | 40 min, then review |
| .20 Spike: many Replication groups | 0.25 | 35 min, then review |
| .21 Model: recovery | 0.25 | 31 min |
| .22 Model: freshness | 0.5 | 105 min |
| .16 Estimate | 0.25 | same day |
| .3 Replication group of three | 1–2 | about 2 h |
| .23 Harness simulation | 0.5–1.5 | about 7 h |
| .4 Exact gets | 0.25–0.75 | about 3.5 h, beside .5 |
| .5 Recovery | 1–2 | about 7 h |
| .7 Op id expiry at every site | 0.25–0.75 | about 8 h (5.5 h, then 2 h 40 min of review fixes) |

**Totals.** Estimated at 5.5 to 9.5 days of work, the core took two calendar days (16 and 17 December). About a quarter to a half of each later bead's time was gates and seed sweeps.

**Why this doesn't recalibrate the cluster beads yet.** The core is the part openraft makes easiest, and it runs in one process. The beads that integrate across the Server (.6, .13) are where the In-sync design's bugs surfaced, and nothing so far has tested them.

## The change to the Engine

The Engine changed by 899 lines added and 41 removed in `thoth-engine/src`, with 1,452 lines of new Engine tests:

| File | Added | Removed | What |
|---|---|---|---|
| `log/mod.rs` | 496 | 7 | Open as replicated, reopen from the Replication checkpoint, reconcile it with the Canonical log |
| `log/writer.rs` | 189 | 9 | Apply a committed entry, publish the Replication checkpoint with each manifest |
| `manifest.rs` | 126 | 1 | The Replication checkpoint in the manifest, and the mark of a replicated Shard |
| `log/ops.rs` | 53 | 21 | Op id lookup and sweep by replicated time |
| `log/engine.rs`, `log/compaction.rs`, `visibility/mod.rs` | 35 | 4 | Compaction, the directory rebuild and Delete jobs by replicated time |

`thoth-format` added 235 lines: the Replication checkpoint's versioned, CRC-checked encoding.

A Shard without a Replication group still encodes byte for byte as on `main`. Every existing suite passes, including through the in-memory transport.

**Invariants added in `INVARIANTS.md`:**
- **RS1.** Every Replica applies a committed entry alike: the same Seqs, commit time and Op id outcome.
- **RS2.** A Replica hands its Engine its group's committed entries only, in their order, each once its own Replication WAL holds it.
- **RS3.** A get answered by a Shard's Primary Replica reads every write acknowledged before the get was sent.
- **RS4.** A Replica reopens at the Applied position its evidence establishes, or doesn't serve and names what is missing.

SC7 (retries) changed to match.

**Size.** The branch adds 11,081 lines of Rust:
- 3,471 in product code;
- 7,610 in tests: the Replication WAL, the group, recovery, expiry, gets and the simulation.

The In-sync branch had added 29,125 (8,455 and 20,670) by the time it stopped. That isn't a like-for-like count: it also held cluster work this branch hasn't started.

## Shortcuts left

The branch adds 19 `shortcut:` markers and has lifted none of its own.

**Product code (9):**

| Where | The limit | Lifted by |
|---|---|---|
| `thoth-engine/src/log/mod.rs:1256` | No Shard snapshot is restored yet | .8 |
| `thoth-replication/src/group.rs:79` | No Shard snapshot, so the Replication WAL is never purged and a Replica catches up entry by entry | .8 |
| `thoth-replication/src/wal.rs:432` | Every entry the Replication WAL keeps is also held in memory | .8 |
| `thoth-replication/src/group.rs:207` | Each Replication group has a write budget of its own, where on `main` a Node's Shards share one | .15 |
| `thoth-replication/src/group.rs:449` | A Primary Replica cut off from its group answers its pending writes only at a later term | .6 |
| `thoth-format/src/replication.rs:36` | The Shard incarnation is always 0 | .26 |
| `thoth-replication/src/wal.rs:308` | Damage past the last sync, where the filesystem kept a later page, refuses the whole log | .27 |
| `thoth-replication/src/wal.rs:787` | A segment's seal syncs block the calling task | .15, if they stall a runtime many groups share |
| `thoth-replication/src/wal.rs:825` | Purged segments' removals block the calling task | .15, as above |

**Tests (10):**

| Where | The limit | Lifted by |
|---|---|---|
| `tests/harness/mod.rs:237` | The Engine's writer runs on the real clock, so its seals and manifest publications don't repeat from a seed | .13 |
| `tests/harness/mod.rs:739` | Compaction always follows a manifest publication, so the simulation can't catch compaction at the live H (an Engine test does) | .13 |
| `tests/simulation.rs:59` | No power cut inside a Canonical log sync (the crash tests cover it) | .13 |
| `tests/simulation.rs:70` | The simulated Shard has no indexes | .14 |
| `tests/simulation.rs:816` | An Engine stall costs real time only, so it never causes an election or a timeout | .14 |
| `tests/recovery.rs:276` | No power cut after a Replication WAL purge | .8 |
| `tests/harness/mod.rs:877` | Stopping a member waits without bound | when a stop races a stuck apply |
| `tests/simulation.rs:1123` | Catch-up waits at most 120 s of virtual time | when a longer catch-up needs it |
| `tests/simulation.rs:1466` | One in ten of a catch-up's expired Op ids is probed | when a seed runs fast enough to probe all |
| `tests/simulation.rs:1529` | A seed past its time limit is left running until the process ends | when long runs exhaust threads or disk |

## What it shows, and what it doesn't

**For going on:**
- Each piece came in small and testable, behind one boundary: the Engine sees committed Batches only.
- The simulation and crash tests found no lost write, no uncommitted data in the Engine and no stale get. One stale-read defect (.31) was caught at review.
- The one bug the simulation found in the core (.32) was a liveness bug with Raft's standard remedy, Pre-Vote: one setting and a sentence in section 11, now fixed.
- No finding changes the design's structure. .28, .29 and .30 are rules for .6, .10 and .18.

**Not shown yet:**
- The cluster layer (.6 and its simulation .13) is where the In-sync design's bugs mostly surfaced. Checkpoint 2 is the real comparison.
- The cost at scale isn't measured:
  - every Shard copy runs a full Engine with 2 to 4 threads;
  - the 1 s heartbeat costs about 6% of a core per 1,000 Shards.

  .15 measures both on Linux.

## Decision

**Go on to the cluster beads** (owner, 2026-12-18): the design stays as it is. .32 was fixed before the decision was recorded. .6 starts next, carrying .28's rule (route by the lease), .32's (the Node transport carries Pre-Vote) and the step-down rule from section 11.

# Effort estimate: replication with a separate WAL, through stage 3 and through release

**16 December 2026** · bead `thoth-ng-5eyq.16` · the design is `docs/design/replication-wal-design.md`; its section 12 asks for this estimate. The decision report (`thoth-ng-5eyq.17`) revises it with what the prototype took.

## The unit, and what it rests on

A day here is a working day at the pace this project has kept for the last three weeks: the owner deciding and reviewing, agents writing code and tests in parallel. It is not an engineer-day. Two records measure that pace:

| Record | Scope | Time | What it delivered |
|---|---|---|---|
| Epic `thoth-ng-yyyx` (clustering stages 0, 1a, 1b) | The Catalog's Raft group, Placement, routing between Nodes, Moves with bootstrap, catch-up, hand-over and abort, drops, recovery | 11 working days (27 November to 10 December 2026) | 129 beads closed, 30 of them bugs; `main` grew by 46,000 lines |
| Epic `thoth-ng-6xc9` (stage 2, the In-sync design) | Replication on `feat/ha` | 7 days (9 to 15 December 2026), unfinished | 75 of 118 beads closed, 61 of the 118 bugs; 32,000 lines; 43 beads open when it stopped |

The beads of this epic are coarser than either record's: most carry ten acceptance criteria and a simulation that will find bugs. So a bead is estimated from what it builds and what it resembles, and a share for the bugs the simulations find is added apart, from stage 2's record of about one bug for each implementation bead, each fixed in a quarter to half a day.

The first day measured that pace for this epic (next section) and the remaining beads are estimated from it. The calendar total is shorter than the sum of the days because independent beads run in parallel. The critical path is the replication core (.3, .23, .5, .7), the first checkpoint, the cluster (.6, .18, .13), the second checkpoint, then search (.10, .11, .12, .14) and the report. The snapshot beads (.8, .9) and the Codebooks (.19) run beside it.

## What the first day measured

On 16 December the first six beads were done: the Engine's apply path (.1), the Replication WAL (.2), the heartbeat spike (.20), the two TLA+ models (.21, .22) and this estimate. They had been estimated at 2.75 to 4.25 days of work; they took about 2.5, run in parallel within one calendar day. An agent took 31 to 105 minutes of its own time for each self-contained bead; review and merging took about as long again.

Reviews, models and the spike found 14 defects: five in .1 (one from the recovery model), four in .2, two in the design from each model, and one from the spike (the design's failover time, 15 s where it is 45 to 59 s). Each defect in code was fixed with a test shown to fail without its fix, each in the design in the design, all before the merge: none reached the branch. That is the evidence the bug line rests on: about two defects for each bead, caught before the merge at a quarter of a day each, and costlier ones from the simulations (.23, .13, .14), which have not run yet.

So the remaining beads are estimated lower than at first where they are self-contained and specified (the WAL, the models and the Engine's part came in at the low end), and unchanged in shape where they integrate across the Server (.6, .13), which the first day did not test.

## Through stage 3: each bead

| Bead | What it builds | Days | What it rests on |
|---|---|---|---|
| .1 Committed-Batch application in the Engine | The apply path in the writer, the entry id in `BatchCommit`, Op id expiry by replicated time at lookup and sweep, the manifest's mark | 0.75 | Done on 16 December in about three quarters of a day: a first version, then a review and the recovery model found five holes (a compaction that left the Shard unopenable, a sweep at the live time, catch-up by the Node's clock, groups never tested, the mark kept in memory), all fixed before the merge |
| .2 Replication WAL | An append-oriented openraft log store with shared group sync, power-cut tests | 0.5 | Done in 40 minutes of an agent's time (830 lines and 1,070 lines of tests, openraft's storage suite and 573 power cuts), then a review |
| .20 Spike: many Replication groups | A throwaway measurement of idle cost and elections | 0.25 | Done in 35 minutes of an agent's time, the matrix included; reviewed and recorded in under an hour |
| .21 Model: recovery | TLA+ of one Replica across the two logs | 0.25 | Done in 31 minutes of an agent's time; it found two violations in the design and one in .1's sweep |
| .22 Model: freshness | TLA+ of Confirmations, Read barriers, deposed Primary Replicas | 0.5 | Done in 105 minutes of an agent's time on a loaded machine (21 models, the largest 26 million states); it found two gaps in the design's section 6 |
| .16 This estimate | | 0.25 | Done on 16 December, revised with the first day's figures |
| .3 A Replication group of three in one process | The state machine over an Engine Shard, the in-memory network, the seeded runtime shared, the ingest budget | 1–2 | openraft is already integrated for the Catalog (`thoth-server/src/raft.rs`, 2,100 lines), the WAL and the Engine's apply path are done, and the spike built many groups over the seeded runtime; a state machine over the Engine is new. Started 16 December |
| .23 Harness simulation | Seeded failures over one group in paused time, a model of what a client may read | 0.5–1.5 | Stage 2's cluster simulation was 3,100 lines; this one runs in one process, with no Server |
| .4 Exact gets | A Read barrier per get or pending batch, waiting for application | 0.25–0.75 | openraft's `get_read_linearizer` does the quorum round; the wait on the Applied position is new |
| .5 Recovery | The Replication checkpoint with the Manifest, the reopen that reconciles it with the log and the WAL, a model-based test | 1–2 | Manifest publication and log recovery exist (L4, M1); the model (.21) fixes the rules first |
| .7 Op id expiry at every site | Compaction, the directory rebuild, snapshot restore, `delete_job_submitted` on replicated time | 0.25–0.75 | .1 already moved lookup and sweep; four sites remain |
| .24 Checkpoint 1 | The owner's decision | 0.25–0.5 | |
| .6 The cluster | `data_replicas`, the Catalog's desired voters, every reader of `primary_replica`, `primary_term` and `in_sync` given an answer, routing by hints, Raft messages over the Node transport | 2–3.5 | The largest bead: fourteen readers to change (listed in the bead), and stage 2's equivalent (`coordinator/replicas.rs` and the Catalog's changes, 3,300 lines) took most of its week |
| .18 Lifecycle | Drop, planned stops with leadership transfer, a member that cannot open | 0.75–1.5 | Drop and planned stops exist for Replicas of one copy |
| .19 Codebooks | The trainer from the placement, install on every copy | 0.5–1 | The trainer and install exist; the rule is decided (owner, 16 December) |
| .13 Cluster simulation | Four Nodes, seeded failures, a reference model, 100 seeds | 1–2 | Grows from .23's model |
| .25 Checkpoint 2 | The owner's decision | 0.25–0.5 | |
| .8 Shard snapshots | Export with its Raft position, install into an empty placement, WAL purge | 1–2 | Stage 1b's `Shard::export` and import exist (MV1, MV2); openraft's snapshot hooks are new here |
| .9 Replica generations | Staging, durable selection, switching live handles | 1–2 | Nothing like it exists; the host swap touches `CollectionHost` and `ShardHost` |
| .10 Search-only Replicas | `search_replicas`, learners added, rebuilt and removed | 0.75–1.5 | openraft's `add_learner`; the rest reuses .6 and .8 |
| .11 Bounded freshness | Probes, the mapping from read position to view, eligibility, routing, the pagination token | 1.5–2.5 | All new; the model (.22) fixed the rules, five of them added to the bead |
| .12 Quorum-loss policies | The default error, partial results, stale results flagged | 0.5–1 | `allow_partial` exists; a new option and flag |
| .14 Stage 3 simulation | Searches judged by the freshness rule, five Catalog voters | 0.75–1.5 | Grows from .13 |
| .15 Measures | The section 12 measures on Linux over NVMe | 1–2 | Needs the Linux machine; the bench exists (`thoth-bench`) |
| .17 Decision report | | 0.5–1 | |
| Bugs the simulations find | 15 to 30 bugs | 4–10 | Stage 2: about one bug for each implementation bead; the first day's defects were caught at review and are counted in each bead's days |

**Total through stage 3: 21 to 42 days of work, 2.5 of them done. 15 to 30 calendar days, one of them done, most likely about 20.** The calendar is the critical path, 11 to 22 days from .3 to the report, with the bugs on it (3 to 7 days, most from the simulations, which are on it) and the first day; the other beads fit beside it.

## Beyond stage 3, through release

| Item | Days | What it rests on |
|---|---|---|
| Stage 4: scaling indexed copies from five to twelve and back under load, promoting two learners to voters | 3–5 | openraft's membership changes; the tests and load are most of it |
| Stage 5: availability under load (two of five voters lost, Delete jobs, Schema changes, saturated ingestion) | 2–4 | Mostly tests and the fixes they bring |
| Moves of replicated Shards (add a learner, promote it, remove the old voter, transfer leadership) | 2–3 | Stage 1b's hand-over stays for Shards of one copy |
| Turning a live Shard of one copy into a group (fence, drain, cut, bootstrap, durable record) | 2–4 | Close to a Move's cut-over |
| Delete jobs through the Raft history, their identity and progress across failover | 2–3 | The Visibility worker resolves jobs today; the submission path changes |
| Schema activation across copies (a minimum of indexed copies, rechecked) | 1–2 | `Collection::activate` exists |
| The second backpressure control (leader indexing lag, learners never throttling) | 1–2 | The throttle exists (ADR-0007) |
| Changing `data_replicas` and `search_replicas` on a live Collection | 1–2 | On stage 4's membership work |
| Rolling upgrade, golden fixtures for each new encoding, the cluster-level gates (`Catalog::at_least`) | 1.5–3 | The pattern exists for every earlier change |
| ADRs (superseding ADR-0017), operator documentation, the API reference | 1.5–3 | |
| Replacing a voter lost for good | 1–2 | One membership change after catch-up |
| Draining and removing a Node that holds copies | 1.5–2.5 | `Catalog::removable` stays a Catalog check |
| The Catalog's recovery call taking lost Nodes out of desired placements | 0.5–1.5 | The recovery call exists (RG1, RG2) |
| Lossy recovery of a Shard under a new incarnation (a lost majority, and a reset) | 2–4 | `ResetShard` exists; the incarnation fence is new |
| A leader rebalance after rolling restarts | 0.5–1.5 | Only if the measured skew asks for one |
| Codebook retraining across copies | 0.5–1.5 | On .19 |
| Hardening (`thoth-ng-5eyq.26`): every shortcut lifted or kept by decision, each refused operation built or kept refused | 2–4 | The list grows as the prototype runs |
| Bugs these find | 10–38 | 40 to 80 percent on the items above, as stage 2 and stage 1's record |
| Stage 6, distributing built Segments (optional, not in the totals) | 3–6 | Only if measurement asks for it |

**Total beyond stage 3: 35 to 86 days of work, 20 to 45 calendar days, most likely about 30.** Not recalibrated: these items are not specified to the beads' level yet, and the first day's pace was measured on specified beads. **Total through release: 56 to 128 days of work, 35 to 75 calendar days, most likely about 50.**

## Where it could be wrong

- **The bugs.** The range is widest there. Stage 2 found more bugs than it built features; this design is meant to find fewer, and the prototype's bug count by class is the evidence the decision needs. The checkpoints (.24, .25) revise this estimate with the bugs found so far.
- **The cluster bead (.6).** Fourteen readers of fields a replicated Shard does not keep, each needing an answer; stage 2's bugs came from that layer.
- **The two models.** They ran: four design gaps, each fixed in the design and handed to the bead that builds it (.5, .11). A gap the simulations find in their place would cost more.
- **Measures on Linux (.15).** They need the machine; a figure that does not hold (an exact get's quorum round, the idle cost of many groups) can change the design, not only the estimate.

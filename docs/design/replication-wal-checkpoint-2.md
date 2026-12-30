# Checkpoint 2: the cluster

The second of the three decisions in `replication-wal-design.md`, section 12 (bead `thoth-ng-5eyq.25`). Checkpoint 1 (`replication-wal-checkpoint-1.md`) judged the replication core in one process. Stage 2 then built the cluster on that core:
- **.6:** a Collection of `data_replicas` 3 serving writes and gets through any Node, with routing by the lease;
- **.8:** Shard snapshots and Replication WAL purges;
- **.18:** drops, planned stops and rolling restarts;
- **.19:** Codebooks on every Data Replica;
- **.9:** Replica generations, with Shard snapshots over the Node transport;
- **.13:** the cluster simulation over all of it.

The question is whether the cluster layer, where the In-sync design (`feat/ha`) found most of its bugs, holds up well enough to start stage 3: Search-only Replicas (.10), the freshness rule (.11) and the policies at quorum loss (.12).

Branch `feat/new-ha-prototype` at `bebdc7d6`, 118 commits from `main`.

## Seeds and bugs

**The cluster simulation (.13).**
- **Setup:** four Nodes on one in-memory network. Two Collections, each of 2 Shards × 3 Data Replicas. Five clients write, delete and get through random Nodes.
- **Steps, one every 200–800 ms:**
  - partitions, both ways and one way;
  - a Node, a Shard's Primary Replica or the Catalog's Voters cut off;
  - messages lost (1–20%) and delayed (up to 200 ms);
  - crashes, power cuts and planned stops, each held 1–10 s;
  - a stalled Engine writer;
  - a Collection dropped and created again;
  - a Data Replica kept away until its group purges past it.
- **Checks against a reference model:**
  - no acknowledged write lost, and no two writes committed at one Shard and Seq;
  - every get exact from any Node, a client's reads never going back, and a 404 explained only by a delete committed before the get was answered;
  - one Primary Replica per term, read from every Replica's committed vote;
  - no uncommitted entry in an Engine, terms compared;
  - before each drop and at the end, every Replica alike over every key any Replica holds, with each Replica's Op id records matching;
  - every request, stop, start and recovery bounded.
- **Each check was shown to fail with a planted fault:**

| Planted fault | Caught |
|---|---|
| Lost acknowledged write | 4/4 |
| Stale get (no Read barrier) | 4/4 |
| Wrong 404 | 4/4 |
| A Shard refusing every get | 4/4 |
| No election after a loss | 4/4 |
| Two Primary Replicas in one term (forced) | 3/4; the seed missed had too few term changes for the fault to arise |
| Uncommitted data in an Engine | 4/4 |
| Diverging Replicas | 4/4 |
| A document under a key no client wrote | 4/4 |
| A Shard snapshot install skipping an entry | 12/12 |

**Seed runs in stage 2:**

| Run | Seeds | Failed |
|---|---|---|
| Cluster simulation, final code of each of .13's three rounds | 100 × 3 | 0 |
| Cluster simulation, intermediate runs | 100 × 2 | 0 |
| One-group simulation, .8 | 2,000 | 0 |
| One-group simulation, .18 | 2,000 | 0 |
| One-group simulation, .9 (after a fix to the simulation's model) | 2,000 | 0 |

The failures found during development, before those runs, are the bugs below and the simulation's own gaps.

**Bugs, by class.** Eleven are filed in the epic, four found by the core work and seven by the cluster work:

| Bug | Class | Found in | Where the defect was | Status |
|---|---|---|---|---|
| .28 A Primary Replica past its lease refuses writes while its status still names it | liveness | core (.23) | openraft behaviour; routing by the lease in .6 handles it | closed |
| .29 A Primary Replica removed from the Data Replicas keeps leading | new | core (.4) | openraft behaviour; .10 must hand over first | open, P3 |
| .31 A retry refused after an election | stale-read | core (.7) | this epic's code, from .1 | closed |
| .32 A Data Replica cut off deposes the Primary Replica when it rejoins | liveness | core (10,000-seed run) | this epic's config: Pre-Vote now on | closed |
| .30 A hand-over to a just-restarted Replica is refused | liveness | cluster (.18) | openraft 0.10.2; our hand-over sends a heartbeat first (.33 reports it upstream) | closed |
| .34 A refused Shard snapshot install is fatal to openraft | liveness | cluster (.8) | openraft behaviour; refused at the transport instead | closed |
| .35 The Replication WAL grows while a Data Replica is unreachable | new | cluster (.8) | this epic's design: no purge past an unreachable Data Replica | open, P3 |
| .36 A not-open Shard of a dropped Collection keeps its Node not ready | liveness | cluster (.18) | predates the epic, on `main` | closed |
| .38 A drop sent again through another Node answers 500 | new | cluster (.13) | predates the epic, on `main` | closed |
| .40 A Shard snapshot over the Node transport releases the purge before its transfer ends | catch-up | cluster (.13) | this epic's code, from .9 | closed |
| .41 A Replica waiting on a disk job panics as its Node stops | new | cluster (.13) | this epic's code, from .8 | closed |

- **By class:** liveness 5, new 4, stale-read 1, catch-up 1.
- **None in the commit-decision or speculative-data classes.**
- **None lost an acknowledged write or served a stale get.**
- **The cluster work's seven bugs:**
  - **3 in this epic's code or design:** .35, .40 and .41.
  - **2 openraft behaviours:** .30 and .34.
  - **2 predate the epic:** .36 and .38.
- **The one catch-up bug (.40)** cost extra transfers, not data. A Replica installed a snapshot already behind and was sent another, 3 to 4 times per fall-behind. After the fix, 112 of 119 Replicas installed once. Of the 7 that installed twice, 3 had fallen behind again and 4 had lost the answer to the transfer's end.

**For comparison.** The In-sync design had filed 61 bugs among 118 beads when it stopped, mostly in the cluster layer. This epic has filed 11 among its 42 beads, 29 of them closed, with the cluster layer and its simulation done.

**Gaps in the simulation itself**, each fixed and listed in .13's comments. The independent review found eight weak checks, and the planted faults exposed five more. The main ones:
- a late delete could excuse a wrong 404;
- failed gets were skipped silently;
- a Shard could stay unavailable for the whole run;
- two Primary Replicas in one term was only sampled.

## Time to resume after losing a Primary Replica

From the final 100-seed run, with the loss as the only step running (writes; gets in brackets):

| Loss | Min | Median | Max |
|---|---|---|---|
| Crash | 4.9 s (5.0) | 12.2 s (12.6) | 24.3 s (25.4) |
| Cut off | 2.4 s (3.6) | 9.3 s (11.7) | 36.0 s (42.2) |
| Planned stop | 0.49 s (1.5) | 2.0 s (6.2) | 15.8 s (16.4) |
| Power cut | 3.4 s (3.4) | 11.8 s (14.4) | 28.0 s (28.1) |

- **With other steps running,** the medians are 4.7 to 10.6 s for writes and 9.1 to 11.1 s for gets, with maxima up to 69 s.
- **Conditions:** these are under the simulation's own load (6 to 7 busy cores of 16) and up to 200 ms of message delay, so they are an upper side. Over a quiet in-memory transport, .6 measured 7.5 to 7.7 s after a Node was killed, and .18 measured a longest write pause of 0.8 s in a rolling restart.
- **Against the heartbeat decision:** the median after an unplanned loss is close to the ~7 s the heartbeat spike (.20) predicted at a 1 s heartbeat with a 3 to 4 s election timeout, plus routing and client retries. .15 measures it on Linux over the real transport.

## Time against the estimate

Days are days of work, from `replication-wal-estimate.md`. Times run from claim to close, gates and seed sweeps included.

| Bead | Estimate (days) | Took |
|---|---|---|
| .6 The cluster | 2–3.5 | 3 h |
| .8 Shard snapshots | 1–2 | 9 h |
| .18 Lifecycle | 0.75–1.5 | 9 h |
| .19 Codebooks | 0.5–1 | 5 h |
| .9 Replica generations | 1–2 | 13.5 h (5.5 h of it sweeps) |
| .13 Cluster simulation | 1–2 | about 19 h over three rounds, most of it seed and gate runs |

- **Totals.** Estimated at 6.25 to 12 days of work, stage 2 took three calendar days, 18 to 20 December. The two stages together took five calendar days, against 11.75 to 21.5 days estimated.
- **Where the time went.** Simulation and gate runs dominated the later beads. A 100-seed cluster run takes 66 to 82 min, and a 2,000-seed one-group sweep 2.5 to 4 h.

## The change, in size

The branch adds 26,153 lines of Rust and removes 243.

| Crate | Product | Tests |
|---|---|---|
| `thoth-format` | +235 | +52 |
| `thoth-engine` | +1,202 / −81 | +1,607 |
| `thoth-replication` (new) | +4,839 | +8,768 |
| `thoth-server` | +2,853 / −374 | +6,832 |

- **Product code:** about 9,100 lines. **Tests:** about 17,300.
- **Against the In-sync branch:** it had added 29,125 lines (8,455 product, 20,670 tests) when it stopped, and its cluster work wasn't finished. This branch now holds its cluster work too, so the counts are close to comparable. The product code is about the same size, with 3,400 fewer lines of tests.
- **Invariants:** RS5 to RS7 were added in stage 2, for purges, Shard snapshot installs and what a Replica serves and votes on. That makes seven for replication.
- **Shards without a Replication group** still encode byte for byte as on `main`, and every existing suite passes, through the in-memory transport too.

## Shortcuts left

The branch adds 41 `shortcut:` markers: 28 in product code and 13 in tests.

**Product code, by the bead that lifts them:**

| Lifted by | Count | What |
|---|---|---|
| .26 (after the decision) | 19 | Release skew: 6 messages and Catalog changes a Node of an earlier release can't read. Placement: a replicated Collection takes no Move, alter, reset or Delete job by filter yet, and a Data Replica doesn't move off a Node. Edges of shutdown and group formation: the last Node of a full shutdown, two Nodes stopping at once, a group whose initializing Node is down at the create, a Replica found lost staying not open. Shard snapshots: one time bound for every Shard size, no backoff when a receiver keeps refusing. Codebooks sampled from the first Data Replica that answers. Retention counted in entries. openraft reading a committed range whole into memory. The Shard incarnation always 0. |
| .10 Search-only Replicas | 3 | Only a Data Replica is sent a Shard snapshot; the whole snapshot is staged before import; the Manifest records a Pack's log length alone |
| .15 Measures | 2 | A write budget per Replication group, where on `main` a Node's Shards share one; a budget refusal answered at once |
| .11 Freshness | 1 | A Replica not eligible for a search is waited out to half the bound |
| .27 WAL repair | 1 | Damage past the last sync refuses the whole Replication WAL |
| none named | 2 | A Replication WAL segment's seal syncs, and its purged segments' removals, block the calling task (.15 measures whether they stall a runtime many groups share) |

**Tests (13):**
- 4 name .26, including crashes that let a Node's threads end on their own rather than killing them, and fjall's Database not losing writes at a power cut;
- 2 name .14, which adds indexes and searches to the simulation;
- 1 names .42: a missed catch-up is counted, not a violation, until the simulated disk stops serializing every operation;
- 6 have no bead. They are bounds and sampling in the one-group simulation and its harness, carried from stage 1.

## What it shows, and what it doesn't

**For going on:**
- **The cluster layer held.** It is where the In-sync design's bugs mostly surfaced. Here the cluster work found three bugs in this epic's code or design (.35, .40, .41), none losing a write or serving a stale read. Two more predate the epic, and two are openraft behaviours, each handled in our code.
- **The boundary held.** Every bug stayed in its layer: the Engine still sees committed Batches only, and no bug needed the Engine changed.
- **The checks are trustworthy.** The oracle was reviewed independently, and every check was shown to fail with a planted fault.
- **Stage 2 kept to its estimate's shape:** small beads, each with tests that fail when its fix is undone.

**Not shown yet:**
- **Searches.** Neither simulation runs indexes or searches yet. Search-only Replicas, the freshness rule and the quorum-loss policies are stage 3, with the simulation that covers them (.14).
- **Real network and disks.** Everything ran over the in-memory transport on one Mac. Resume times, idle cost (100 idle groups cost about 0.2% of a core per Node in-memory), threads per Node (2 to 4 per Shard copy) and the per-group write budget are .15's to measure on Linux.
- **Placement changes.** A replicated Collection can't move, alter or reset yet. Those are .26's, after the decision, and they are a sizeable piece of work for production.
- **One liveness check is held back.** "A Replica behind the purge catches up within 60 s while no fault is active" is counted, not enforced, until the simulated disk is fixed (.42). In the final run, 46 of 47 Replicas caught up in time; the one miss was the simulated disk.
- **Two Primary Replicas in one term** is caught 3 times in 4 when forced. The missed seed had nothing to catch: Pre-Vote and randomized timeouts rarely put two candidates in one term.

## Decision

**Go on to stage 3** (owner, 2026-12-20): the design stays as it is. .10 (Search-only Replicas) and .11 (freshness) start next, in parallel. .10 carries .29's rule: hand the Primary Replica over before a Data Replica is removed. .12, .14 and .15 follow.

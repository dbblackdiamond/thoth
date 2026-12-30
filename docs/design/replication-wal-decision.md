# Decision report: the replication prototype

The third and last of the decisions in `replication-wal-design.md`, section 12 (bead `thoth-ng-5eyq.17`). The prototype built stages 1 to 3 on `feat/new-ha-prototype`:
- **Stage 1:** replicated writes and exact gets.
- **Stage 2:** recovery and the cluster.
- **Stage 3:** independent search, meaning Search-only Replicas, the freshness rule and the policies at quorum loss.

Checkpoint 1 (`replication-wal-checkpoint-1.md`) judged the core, and checkpoint 2 (`replication-wal-checkpoint-2.md`) the cluster. This report judges the whole against the epic's five conditions. The owner decides from it whether to switch.

Branch `feat/new-ha-prototype` at `35ab1919`, 178 commits from `main`.

## The answer, in short

All five conditions held on the evidence below:
- 100-seed and 40-seed cluster sweeps, 2,000 to 10,000-seed sweeps over one group, two TLA+ models, and power-cut and crash tests at each step of each protocol.
- No bug in the `commit-decision` or `speculative-data` classes, the two classes where the In-sync design's worst bugs were.
- No acknowledged write lost, no stale exact get, and no unflagged search past the Freshness bound in any run.

The cost is real but expected:
- **Writes and gets:** on one host shared by four Nodes, about 2.8 times the latency of one copy, with 25 to 48 % of its throughput.
- **Disk:** about 1.65 times one copy's bytes written per Replica.
- **Failover:** about 7.5 s without writes after a Primary Replica's Node crashes.

Two liveness bugs found by the measurements (.55, .56) were routing and admission fixes, not design changes. Both are fixed and were re-measured on plexsrv on 2026-12-24: a hung Primary Replica's Node now holds writes and gets 7.2 s, as a crashed one does, and with a Shard's majority lost no search is refused 429.

**Recommendation: switch.** Adopt this design and build release on the prototype. Keep the 1 s heartbeat. Fix .55 and .56 first (done, 2026-12-24), then work through the hardening list (.26).

## The five conditions

The seed numbers are the simulations' own: cluster seeds count from 1 (`THOTH_CLUSTER_SIM_FIRST_SEED`), one-group seeds from 0 (`THOTH_SIM_FIRST_SEED`).

### 1. Identical Seqs, outcomes and membership on every Replica through crashes and retries: held

- **One-group simulation** (`thoth-replication/tests/simulation.rs`):
  - **What runs:** 150 steps over three Data Replicas, with partitions, restarts, power cuts (between steps, with writes in flight, inside a Replication WAL sync), clocks hours apart, expiry waves and a stalled Engine writer.
  - **What it checks after every step:** every Replica's records and Op id records against an independent model.
  - **Seeds:**
    - 10,000 twice in .23;
    - 2,000 in each of .4 (twice), .5, .7, .8, .18 and .9;
    - 10,000 over the whole core at `29151cc9`, with one failure, seed 6646, which was liveness bug .32 and is fixed;
    - 2,000 after the fix (seeds 5,000 to 6,999);
    - 2,000 in .11 and .12, and 500 in .42.

    Apart from seed 6646, none failed.
- **Cluster simulation** (`thoth-server/tests/cluster_simulation.rs`, four Nodes):
  - **What it checks:** before each drop and at the end, every Replica alike over every key any Replica holds, its Op id records matching, and one Primary Replica per term, read from every Replica's committed vote.
  - **Plants:** diverging Replicas were caught in 4 of 4 seeds.
  - **Seeds:** 100 (seeds 1 to 100) at each bead's final code: three rounds of .13, then .10, .11, .12, .42 and .14 twice. Every failure was a timeout under machine load or a harness race; none was a check of this condition.
- **Engine and restart tests:**
  - .1's property test and RS1: a committed Batch gets the same Seqs and outcome on every Replica.
  - .3's restart test: a restarted Replica matches one that never restarted, with clocks 45 minutes apart.
  - .7: Op id expiry by replicated time at every site.
  - .31: a retry across an election gets one outcome.
- **Recovery model** (.21, `spec/recovery`): checked before .5 was coded. It found two violations in the design and one in .1's sweep, all fixed before the merge.

### 2. No acknowledged write lost within the failure model: held

- **The Replication WAL:** 573 power cuts in .2's tests, plus openraft's storage suite.
- **Recovery (.5):**
  - a power cut at each step of the Replication WAL sync, the Canonical sync, the directory publication and the Replication checkpoint publication, on the Primary Replica and on a follower;
  - a Membership change, a blank entry and a duplicate after the last Batch;
  - a range compacted away.

  Each reopens with every acknowledged write present once, at its original Seqs.
- **Both simulations:** an acknowledged write is never lost. The plant was caught in 4 of 4 seeds, and over the seed runs above no acknowledged write was lost.
- **On plexsrv (.15):** a Node killed, hung or power-cut and a Data Replica brought back by a Shard snapshot lost no write.

### 3. No stale exact get: held

- **How gets work (.4):** every get takes a Read barrier of its own, confirmed by a majority in a round sent after the get arrived. It is answered only once its Replica has applied through it.
- **Both simulations** check every get exactly from any Node. A 404 is accepted only after a delete committed before the get was answered. Planted faults were caught: a stale get (no Read barrier) 4 of 4, a wrong 404 4 of 4.
- **.4's own tests:** a Primary Replica cut off from its majority refuses every get sent after the cut.
- **Related bugs:**
  - **.31** (`stale-read`): a retry was refused after an election. It was an Op id outcome, not a get, and was fixed in .7.
  - **.45:** openraft authorizes a Read barrier before the term's no-op commits. The review showed no stale answer was possible, and it is fixed for the model's sake.

### 4. No unflagged search past the Freshness bound, including from a cut-off former Primary Replica with a Search-only Replica: held

- **The freshness model** (.22, `spec/freshness`, 21 models): checked before .11 was coded. It found two gaps in section 6, each fixed in the design and in .11.
- **Stage 3 cluster simulation (.14):**
  - **Setup:** each Collection has a Search-only Replica, and every search is judged against the model under the freshness rule (bound 3 s, probe 200 ms, margin 100 ms).
  - **Pair cuts:** a Primary Replica is cut off together with the Search-only Replica while a majority commits elsewhere. Of the pair searches past the bound, 0 were answered unflagged:

    | | Four Nodes, seeds 1–100 | Five Catalog Voters, seeds 1–40 |
    |---|---|---|
    | Flagged | 5,755 | 1,713 |
    | Refused | 1 | 5 |
    | Left out | — | 127 |
    | Unflagged | 0 | 0 |
  - **Unflagged answers:** the longest any of them missed a write was 2.821 s (four Nodes) and 2.827 s (five Catalog Voters), within the 3 s bound.
  - **Plants:** each check was shown to catch a fault planted on purpose (table on .14).
- **On plexsrv (.15):** with the default bound of 30 s, the Confirmation age at view selection was 3.0 s at p50 and 5.8 s at p99.
- **Open:** .48. A Replica whose Primary Replica halted keeps answering under its older Confirmations until they expire. That stays within the bound, so it doesn't break this condition.

### 5. A failed Shard snapshot install leaves a recoverable Replica generation: held

- **.9's tests:** a power cut at each step of staging, persisting, selecting and publishing reopens on exactly the generation the durable selection names, never a mix of the two, with every acknowledged write still reaching the Replica.
- **Cluster simulation:**
  - **Installs:** 188 Shard snapshot installs in the last 100-seed run, in 50 of 50 seeds that drew one, and interrupted installs in 15 of 15.
  - **Install-step plants:** an install skipping an entry was caught in 12 of 12 seeds.
  - **Text-index plant:** an installed Replica's text index dropping entries was caught in 1 of the 2 seeds that installed a snapshot.
- **On plexsrv (.15):** a Data Replica past the purge caught up by a Shard snapshot in 27.7 s, and in 26.8 s after an interrupted install. During an install the filesystem's used bytes rose by up to 8.74 GB, twice the 4.38 GB staged.

## Bugs, by class

Every child bug of the epic, by its `bug-class` label. Stage 2's bugs (the In-sync design) are not counted beside them.

| Class | Closed | Open | Total |
|---|---|---|---|
| commit-decision | 0 | 0 | 0 |
| speculative-data | 0 | 0 | 0 |
| stale-read | 1 | 0 | 1 |
| catch-up | 2 | 0 | 2 |
| liveness | 11 | 3 | 14 |
| new | 5 | 3 | 8 |
| **All** | **19** | **6** | **25** |

| Bug | Class | Found by | Where the defect was | Status |
|---|---|---|---|---|
| .28 A Primary Replica past its lease refuses writes while its status names it | liveness | .23 | openraft behaviour; routing by the lease (.6) | closed |
| .29 A Primary Replica removed from the Data Replicas keeps leading | new | .4 | openraft behaviour; no path removes a Data Replica yet | open, P3 |
| .31 A retry refused after an election | stale-read | .7 | this epic's code (.1) | closed |
| .32 A Data Replica cut off deposes the Primary Replica on rejoining | liveness | 10,000-seed run | this epic's config: Pre-Vote now on | closed |
| .30 A hand-over to a just-restarted Replica refused | liveness | .18 | openraft 0.10.2; heartbeat first (.33 reports it) | closed |
| .34 A refused Shard snapshot install fatal to openraft | liveness | .8 | openraft behaviour; refused at the transport | closed |
| .35 The Replication WAL grows while a Data Replica is unreachable | new | .8 | this epic's design | open, P3 |
| .36 A not-open Shard of a dropped Collection keeps its Node not ready | liveness | .18 | predates the epic | closed |
| .38 A drop sent again through another Node answers 500 | new | .13 | predates the epic | closed |
| .40 A Shard snapshot releases the purge before its transfer ends | catch-up | .13 | this epic's code (.9) | closed |
| .41 A Replica waiting on a disk job panics as its Node stops | new | .13 | this epic's code (.8) | closed |
| .43 A Search-only Replica restarted empty panics openraft's core (debug), never catches up (release) | catch-up | .10's review | openraft 0.10.2; handled in our code | closed |
| .45 The Read barrier authorized a probe before the term's no-op committed | new | .11, from the freshness model | openraft behaviour; no stale answer possible | closed |
| .46 The search round read the asking Node's id by parsing an address | liveness | .11 | predates the epic | closed |
| .47 A search could run past nine tenths of its deadline | liveness | .11 | this epic's code (.11) | closed |
| .48 A Replica whose Primary Replica halted answers under older Confirmations until they expire | new | .11 | this epic's code (.18); within the bound | open, P3 |
| .49 `allow_partial` left a Shard out at its first unreached Replica | liveness | .12 | this epic's code (.11) | closed |
| .50 A 503 past the bound could cite another Shard's refusal | new | .12 | this epic's code (.11) | closed |
| .51 Cluster seed 52 timed out under load | liveness | .12's sweep | machine load; 3 of 3 alone on a quiet machine | closed |
| .52 A planned stop stopped its Replicas one after another | liveness | .13, .14 | this epic's code (.18) | closed |
| .54 A Primary Replica with a Search-only Replica busy-looped at idle | new | .15 | this epic's code (.10), on openraft's metrics channel | closed |
| .55 A hung Primary Replica's Node holds writes and gets 14 to 21 s | liveness | .15 on plexsrv | this epic's code: routing keeps forwarding to it | closed (f0b0ccd4); re-measured 7.2 s |
| .56 With a Shard's majority lost, searches hold a slot for 27 s, then all are refused 429 | liveness | .15 on plexsrv | this epic's code (.12): admission | closed (5ebb6918); re-measured 503 at 12 s, no 429 |
| .57 Under load a planned stop didn't close within 20 s (seeds 73 and 12) | liveness | .14's sweeps | not reproduced alone, 3 of 3 each | open, P3 |
| .58 `allow_partial` answered 503 at once when every Shard's Replicas refused | liveness | .14's review | this epic's code (.12) | closed |

- **Where the defects were:**
  - **This epic's code, config or design:** 14 (.31, .32, .35, .40, .41, .47, .48, .49, .50, .52, .54, .55, .56, .58).
  - **openraft behaviours,** each handled in our code: 6 (.28, .29, .30, .34, .43, .45).
  - **Predating the epic:** 3 (.36, .38, .46).
  - **Not reproduced, or machine load:** 2 (.51, .57).
- **None lost an acknowledged write, served a stale get or answered a search unflagged past the bound.**
- **The two catch-up bugs** cost extra transfers (.40) and a Replica that never caught up (.43), not data.
- **The 14 liveness bugs** are mostly slow or refused answers at edges: elections, hand-overs, stops and quorum loss. The 8 in the `new` class are each small and local.
- **Defects caught before merge.** Independent reviews and the two models caught many more, each fixed before its bead merged and not filed: 14 on the first day alone, then for example 8 in .4's review, 9 in .5's, 11 in .6's, 8 in .14's and 17 in .15's.
- **For comparison.** The In-sync design had filed 61 bugs among 118 beads when it stopped, unfinished, with its worst in the commit-decision and speculative-data classes. This epic has filed 25 among 60 beads, through stage 3, none in those classes.

## The measures

From `docs/performance/replication-measures.md`, measured on plexsrv on 2026-12-22 at `c6bf82f2`:
- **Hardware:** i7-8086K with 6 cores and 12 threads, 31 GB, NVMe with ext4.
- **(a):** one Node holding a Collection of one copy.
- **(b):** 4 Nodes on the same host: 3 Data Replicas and 1 Search-only Replica per Shard.

All four Nodes of (b) share the host's CPU and disk while (a) has it alone, so every (b) figure is pessimistic.

| Measure | (b) replicated | (a) one copy |
|---|---|---|
| Write, 1 client, batch 1, p50 | 2.70 ms (2.06 ms sent to the Primary Replica's Node) | 0.97 ms |
| Writes, 64 clients, batch 1 | 5,641 docs/s | 19,839 docs/s |
| Writes, 16 clients, batch 100 | 30,080 docs/s | 99,927 docs/s |
| Exact get, 1 client, p50 | 0.571 ms | 0.241 ms |
| Exact gets, 64 clients | 24,739/s | 51,592/s |
| Disk written by the 1M-document fill | 6.6–6.7 GB per Replica, 26.6 GB over 4 | 4.07 GB |
| Held per Replica after the fill | 6.0 GB | 3.64 GB |
| Idle CPU at 500 Shards per Node | 55.7–56.7 % of a core | 52.0 % |
| Idle CPU at 100 Shards per Node | 12.2–12.4 % | 6.9 % |

| Failure (b) | Writes and gets | Searches |
|---|---|---|
| Primary Replica's Node killed | resumed after 7.3 s | did not stop (0.1 s) |
| Primary Replica's Node hung | 13.9 s; writes sent 8 to 13.5 s in answered at about 20.9 s (.55). After the fix: 7.2 s, as killed | did not stop |
| 2 of 3 Data Replicas lost | none for the whole outage (> 60.5 s), as designed | refused from the bound; from about 45 s all refused 429 (.56). After the fix: refused 503 at 12 s, none 429; every `allow_stale` search answered |
| Data Replica back after 30.5 s | caught up 3.5 s after its restart | |
| Data Replica past the purge | caught up by Shard snapshot in 27.7 s (26.8 s after an interrupted install) | |

- **No write was refused** (no 429 or 503) in any throughput run, and no election happened in any idle run.
- **Freshness:** the Visibility lag was the same on (a) and (b), 2.55 s against 2.57 s at p50 and 5.03 s against 5.05 s at p99.

### The heartbeat

The owner tried 1 s first and left it to this report (owner, 2026-12-16). Measured at 500 Shards a Node:

| Heartbeat | Write failover (median of 3) | Idle CPU per Data Replica Node | Loopback |
|---|---|---|---|
| 1 s | 7.47 s | 55.7–56.7 % | 1,615 KB/s |
| 2 s | 14.87 s | 51.4–51.5 % | 852 KB/s |
| 5 s | 36.86 s | 47.4–47.8 % | 377 KB/s |

At 5 s the failover outlasts the 30 s Freshness bound. Complete searches were held 12 to 14 s, and writes in the first 10 s were answered 503.

**Recommendation: keep 1 s.** Going from 1 s to 5 s saves about 9 points of one core per 500 Shards and costs about 29 s more per failover. 2 s remains the fallback if a Node holding more than 500 Shards needs the CPU.

## What a client is promised, changed

1. **Bounded freshness in place of RT2.**
   - **The promise:** a search answered unflagged, by any Replica, reflects every write acknowledged before its Replica's last Confirmation, which is no older than the Freshness bound less the clock margin (RS9).
   - **What it doesn't promise:** a Collection-wide snapshot; each Shard meets the bound on its own.
   - **Settings:** the default bound is 30 s, with a 1 s probe interval and a 100 ms margin. Under load the measured Confirmation age was 3.0 s at p50 and 5.8 s at p99.
   - **New request options:**
     - `allow_stale` lets a Shard that has lost its majority answer from its own view, flagged `failover` with its age.
     - `allow_partial` leaves out a Shard none of whose Replicas may answer.
   - **The default:** a retryable error.
2. **A quorum round for each exact get.** A get never reads a stale Replica. Its price, measured above, is about 2.4 times one copy's latency and half its throughput on one shared host.
3. **Three full, indexed Data Replicas are the minimum** for writing through the loss of one (owner, 2026-12-16).
   - Writes and gets stop while a Shard's majority is lost; searches go on under the policies above.
   - Each Data Replica writes about 1.65 times one copy's bytes, because of the Replication WAL.
4. **Collections of one copy are unchanged.** Their Shards encode byte for byte as on `main`, and every existing suite passes, through the in-memory transport too.

## Time against the estimate

Through stage 3, the estimate (`replication-wal-estimate.md`) said:
- 21 to 42 days of work;
- 15 to 30 calendar days, most likely about 20;
- 15 to 30 bugs found by the simulations.

**It took 7 calendar days, 16 to 22 December, and filed 25 bugs,** most of them fixed inside the bead that found them.

| Stage | Estimate (days of work) | Took |
|---|---|---|
| 1, the core (checkpoint 1) | 5.5–9.5 | 2 calendar days |
| 2, the cluster (checkpoint 2) | 6.25–12 | 3 calendar days |
| 3, search: .10, .11, .12, .14, .15 (and .42, not estimated) | 4.5–8.5 | 3 calendar days |

Each stage 3 bead's time runs from claim to close, gates and seed sweeps included:

| Bead | Estimate (days of work) | Took |
|---|---|---|
| .10 Search-only Replicas | 0.75–1.5 | about 12 h |
| .11 Bounded freshness | 1.5–2.5 | about 18 h, beside .10 |
| .12 Quorum-loss policies | 0.5–1 | about 9.5 h |
| .42 The simulation's disk lock | not estimated | about 12.5 h, beside .12 |
| .14 Stage 3 simulation | 0.75–1.5 | about 10.5 h, two rounds |
| .15 Measures | 1–2 | about 5 h, including the 1.5 h run on plexsrv |

Seed sweeps and gate runs dominated: a 100-seed cluster sweep takes about an hour, and a 2,000-seed one-group sweep 2.5 to 4 h.

### The estimate through release, revised

The original estimate for the work beyond stage 3 was 35 to 86 days of work, 20 to 45 calendar days, most likely about 30.

**Revised: 12 to 30 calendar days from today, most likely about 18.** That makes the whole effort through release about 19 to 37 calendar days from 16 December, most likely about 25. The reasons:
- **The pace.** Specified beads ran at about a third of their estimated calendar, and the bug count fell inside its range. So the bead-level pace holds and the bug allowance is right.
- **Why it isn't cut to a third.** Most of what remains isn't specified to bead level yet:
  - Moves of replicated Shards, converting a live Shard, lossy recovery, Delete jobs through the history, rolling upgrade, documentation and stages 4 and 5.
  - Moves and conversion resemble the cluster work, which ran close to its upper bound in bugs.
- **The hardening list (.26) has grown:**
  - 30 product shortcuts now name it;
  - 10 more named .15, which has measured them, and pass to .26;
  - .55 and .56 came before it, and are fixed.
- **Hardware.** Stage 4 needs 5 to 12 indexed Replicas on separate hosts, which plexsrv alone can't give. Its measurements need several machines, such as the droplets `thoth-bench/scripts/` already drives.

## The change, in size

The branch adds 35,683 lines of Rust and removes 360.

| Crate | Product | Tests |
|---|---|---|
| `thoth-format` | +235 / −1 | +52 |
| `thoth-engine` | +1,349 / −124 | +1,887 |
| `thoth-replication` (new) | +5,401 | +8,919 |
| `thoth-server` | +5,288 / −433 | +11,908 |
| `thoth-bench` (measurement tools) | +879 / −13 | |

- **Product code:** about 12,300 lines without the bench tools. **Tests:** about 22,800.
- **Against the In-sync branch:** it had added 8,455 lines of product code and 20,670 of tests when it stopped, before reaching search.
- **The Engine change stayed small:** +1,349 lines. The boundary held: the Engine sees committed Batches only, and no bug needed it changed.
- **Invariants:** ten for replication, RS1 to RS10, each with tests.
- **Shortcuts:** the branch adds 57 `shortcut:` markers, 45 in product code and 12 in tests:
  - 30 product markers name .26;
  - 10 name .15, which has measured them. Their limits (the provisional freshness defaults, probing every Replica, a write budget per group, the heartbeat) now pass to .26 with the figures above;
  - 1 names .27;
  - 4 name no bead: the Replication WAL's seal and purge blocking their task, and two in the simulated disk.

## What was not run

- **Stages 4 to 6:**
  - scaling indexed Replicas from five to twelve and back;
  - losing two of five Data Replicas;
  - Delete jobs, Schema changes and saturated ingestion under failure;
  - distributing built Segments.

  Section 12 leaves these to after the decision.
- **A real multi-host network.** Every Node ran on one host over loopback (plexsrv) or the in-memory transport (the simulations). With no sudo, a network cut on plexsrv was stood in for by stopping a process.
- **Search with 5, 8 and 12 indexed Replicas,** with throughput, p99 latency and indexing lag. Stage 4.
- **Unmeasured in .15:**
  - CPU per get (the idle window wasn't idle);
  - loopback traffic during the short-outage catch-up;
  - the Confirmation age at a 5 s heartbeat;
  - when a returning Replica serves searches again.
- **Delete jobs by filter** in the crash and partition tests. They are refused on a replicated Collection until .26 builds them. Compaction and searches did run.
- **A power cut inside a Canonical log sync** in the one-group simulation, because its timing doesn't repeat from a seed. The Engine's crash tests cover it.
- **No model of the Catalog or of placement.** The two TLA+ models cover recovery and freshness only.
- **The simulation's remaining limits,** listed on .14:
  - Shards fetched from other Nodes still excuse a missing revision by the next committed write;
  - the vector clause is judged only as an exact scan;
  - on four Nodes, the pair-cut searchers of the default and `allow_partial` policies judged nothing, because they wait out the cut.

## Recommendation

**Switch to this design**, and build release on the prototype. The reasons:
- **The structure held where the In-sync design broke.** No commit-decision or speculative-data bug in 25 filed. Every bug stayed in its layer, and none lost a write or served a stale read. The boundary (the Engine sees committed Batches only) needed no change through stage 3.
- **The evidence is strong enough to rely on.**
  - Two models were checked before their protocols were coded.
  - Two simulations, each check shown to catch a planted fault.
  - Power cuts at every step of every protocol, and independent reviews of every bead.
- **The cost is what the design predicted.**
  - A second durable write.
  - A quorum round per get.
  - Three full indexed Data Replicas.
  - Idle cost close to one copy at 500 Shards per Node.

  The measured failover (7.3 s) fits the 1 s heartbeat.
- **The effort is affordable.** Through stage 3 it took a third of its estimated calendar. The revised estimate through release is about 25 calendar days from the start.

**Before release:**
1. Fix .55 (route away from a hung Primary Replica sooner) and .56 (searches at quorum loss shouldn't hold slots for their whole deadline). Done and re-measured on plexsrv, 2026-12-24.
2. Work through the hardening list (.26), with the shortcut limits .15 measured.
3. Run stages 4 and 5 on several hosts.
4. Keep Collections of one copy on their current path until a Collection asks for replication.

## Decision

**Switch to this design** (owner, 2026-12-22): "The data for this design is pretty compelling, so we need to switch to it." Release is built on the prototype. Next came .55 and .56 (fixed 2026-12-24), then the hardening list (.26), then stages 4 and 5 on several hosts.

**Keep the 1 s heartbeat for the time being** (owner, 2026-12-22), as a configuration option. It is `server.replication_heartbeat`: 1 s by default, 1 ms to 60 s, and the same on every Node. It is now documented in `docs/operations/configuration.md`, section 16, with the measured trade-off, and its `shortcut:` marker is lifted. Since `thoth-ng-5eyq.61` (owner, 2026-12-23) the Catalog holds the value, set from the starting Node's setting and changed with `PUT /cluster/replication-heartbeat`, so Nodes set differently no longer disagree (`replication-wal-design.md` section 11).

# The freshness rule for searches, checked with TLC

`Freshness.tla` models the rule of `docs/design/replication-wal-design.md` section 6 ("Search
routing and freshness") by which a Replica of a Shard with a Replication group answers an
unflagged search, and the Read barrier an exact get rests on (section 4, "Exact gets"), before
either is coded (bead `thoth-ng-5eyq.22`, for `thoth-ng-5eyq.11` and `thoth-ng-5eyq.4`).
Vocabulary is `GLOSSARY.md`'s, section Replication.

## Run

```bash
TLC_WORKERS=4 spec/run.sh freshness            # every model in models.list
TLC_WORKERS=4 spec/run.sh freshness rule       # one model
```

Java 11 or later; `spec/run.sh` downloads TLC v1.7.4 once into `spec/.tools/` and checks its
hash. Each model prints its result, distinct states and time, and whether the result is the one
`models.list` expects; a counterexample is in `spec/.tools/out/freshness-NAME.out`.

## The rule checked

A Replica answers an unflagged search only under a Confirmation that

1. it asked for (a probe), noting the asking on its own monotonic clock;
2. the Primary Replica answered with a read position: its commit when the probe arrived, once
   its term's first entry (its no-op) is committed, after a quorum round of Data Replicas that
   started after the probe arrived;
3. the Replica takes only if it still awaits that probe, sent since its last start;
4. is within the Freshness bound, aged on the Replica's clock from the asking, not the answer;
5. the view the search selects covers: the Replica has applied through the read position, maps
   it to its Seq, and both its Segments and its Visibility generation cover that Seq.

Heartbeats renew nothing; a restart drops every Confirmation. A get on the Primary Replica waits
for a Read barrier of its own, taken after the get arrived, and for its Applied position to
reach it.

## What the model holds

- **Replicas.** Three Data Replicas `d1`, `d2`, `d3` and one Search-only Replica `s1`.
- **The Replication group, abstract.** An election, a commit and a Read barrier's quorum round
  each take one step over a majority of Data Replicas the Primary Replica reaches, none of them
  in a later term. A candidate wins only if no voter's Replication WAL holds more of the
  committed history than its own, so a Primary Replica holds every committed entry (checked by an
  `Assert` at each election and commit). A new Primary Replica's first entry is a no-op; it
  learns the commit of earlier terms only when that no-op commits. A Data Replica that is not
  told it was deposed goes on believing it leads. Entries that never commit are left out: no
  Replica applies them, and no write in them is acknowledged.
- **Writes** are acknowledged when a majority holds them (`Commit`), at the reference clock's
  tick. The design acknowledges later, after the Primary Replica's durable application, so the
  model judges searches against earlier acknowledgements: a stronger check.
- **Heartbeats** go from a believed Primary Replica to every Replica it reaches at once: each one
  in no later term takes its committed entries and commit; one in a later term deposes it. What
  one Replica has heard and another has not comes from the partition, and from the Primary
  Replica not having sent yet.
- **Confirmations.** A probe goes to a believed Primary Replica, itself included. It arrives as
  it is sent (arriving later would only get a later read position); one to a Replica that does
  not lead, or cannot be reached, is never answered. The answer is a message, lost (never
  delivered) or delayed without bound.
- **Each Replica's Applied position, Segments and Visibility generation** advance on their own,
  each as slowly as it likes. The model does not keep them: a search may find any view up to what
  its Replica knows committed, and the model judges the least view the Replica could answer from
  under each Confirmation it holds (`LeastView`). A get is judged at the least Applied position
  it may read at: its Read barrier's position.
- **Failures.** Answers lost and delayed; restarts, which lose what is in memory (Confirmations,
  probes awaited, a Primary Replica's role and requests) and set the monotonic clock back to 0,
  as a reboot does; partitions into two sides, the one that leaves a deposed Primary Replica
  alone with `s1` while `d2` and `d3` elect and acknowledge writes included.
- **Time.** `now` is the reference clock, read only by the judge. Each Replica reads only its own
  clock `clk[r]`, which ticks with `now` or, for a Replica in `Drifting`, stands still or ticks
  twice within `SlowBy` ticks behind and `FastBy` ahead of the reference clock. No Replica reads
  another's clock.
- **Searches and gets are client actions sent at `now`.** A get records the writes acknowledged
  when it was sent. A search is judged in every state, for every Replica searched: a search sent
  at that moment. A search served later than sent checks its Confirmation and selects its view
  later, which only helps it.

## Properties

| Invariant | Statement |
|---|---|
| `NoStaleSearch` | No unflagged search misses a write acknowledged more than the Freshness bound before it was sent, whichever Replica answers it: the Primary Replica, a deposed one, another Data Replica or the Search-only Replica. |
| `NoStaleGet` | A get reads every write acknowledged before it was sent: it never rests on a Confirmation or a Read barrier taken before it began. |
| `OneLeaderPerTerm`, `CommitKnownIsCommitted` | The abstraction of Raft: one Primary Replica per term; no Replica knows more committed than is. |

## The model bites

Each rule of the design has a switch in `Broken` that breaks it alone; TLC must then find the
stale answer. Counterexamples, in ticks of the reference clock with `Bound = 2`:

| Model (switch) | The rule broken | What TLC finds |
|---|---|---|
| `heartbeat_renews_search_only`, `heartbeat_renews_deposed_primary` (`heartbeat_renews`) | Heartbeats renew nothing. With it broken, a heartbeat from a Primary Replica whose no-op is committed renews each receiver's Confirmation and its sender's own. | `d1` leads term 1; `d2` and `d3` elect `d2` in term 2 and acknowledge a write at tick 0; the cut leaves `d1` with `s1`; `d1`'s heartbeats at tick 1 renew `s1` and `d1`; at tick 3 each answers without the write. (`TimelyHeartbeats` lets time pass only once every heartbeat reached every Replica its sender reaches, so the stale Replica is one cut off, not one that has not heard yet.) |
| `age_from_answer` | A Confirmation is aged from the asking. | `s1` asks at tick 0; the Primary Replica notes its commit, then a write commits; the answer arrives at tick 1 and is aged from there; at tick 3 `s1` answers without the write acknowledged at tick 0. |
| `round_before_request` | The quorum round of a Read barrier starts after the request arrived. | `d1` completes a round in term 1; `d2` is elected and acknowledges a write; the cut leaves `d1` with `s1`; `s1` asks `d1` at tick 1, and `d1` answers at once from its old round; stale at tick 3. |
| `no_noop_wait` | The Primary Replica answers once its term's first entry is committed. | `d1` commits a write with `d2`, which does not yet know it committed; `d2` is elected and answers `s1`'s probe with its old commit before its no-op commits; stale at tick 3. |
| `view_not_checked` | The view covers the Confirmation. | `s1` answers under a fresh Confirmation through the write while its view holds nothing. |
| `visibility_not_checked` | The Visibility generation covers it too. | `s1`'s Segments cover the write, its Visibility generation does not. |
| `seq_from_applied` | The Replica applies through the Confirmation before mapping it to a Seq. | `s1` maps the Confirmation through its own Applied position, short of it, to Seq 0. |
| `kept_across_restart` | A restart drops every Confirmation. | `s1`'s Confirmation from tick 0 survives a restart at tick 1 that sets its clock to 0; at tick 3 its clock reads 2, and the Confirmation looks 2 ticks old. |
| `answer_from_before_restart` | An answer counts only for a probe sent since the last start. | `s1` asks at its clock's 0 and restarts; it asks again at its new clock's 0, and the old answer, delayed, matches the new probe's id; the Confirmation is aged from the second asking, a tick late. |
| `get_round_before_request` | A get's quorum round starts after it arrived. | `d1` completes a round; `d2` is elected and acknowledges a write; a get to `d1` is answered from the old round and misses it. |
| `get_no_noop_wait` | A get's Read barrier waits for the Primary Replica's no-op. | A get to the newly elected `d2` reads at its old commit and misses a write `d1` acknowledged. |
| `get_on_confirmation` | A get rests on a Read barrier of its own. | A get to `d1` rests on `d1`'s Confirmation taken before a write it then acknowledged, and misses it. |

## What the rule assumes of clocks

No Replica compares its clock with another's, and the rule holds whatever the drift between two
Replicas' clocks. It assumes one thing: **over any interval as long as the bound, a Replica's
clock advances no less than the clock the bound is promised on** (the client's, here the
reference clock). The age a Replica measures is then never less than the time that has passed,
so a Confirmation within the bound on its clock was asked for within the bound on the client's.

With `Bound = 2`, a search misses a write only if the write was acknowledged 3 or more ticks
before it, so the Replica's clock must count more than `Bound - Margin` ticks over any 3.

- `fast_clock`: `s1`'s clock may run up to 2 ticks ahead of the reference clock, and so of every
  Data Replica's: the rule holds. A fast clock only expires evidence early.
- `slow_clock`: `s1`'s clock may fall 1 tick behind. TLC finds `s1` asking at tick 0, a write
  acknowledged at tick 0, and `s1`'s clock losing a tick by tick 3: its Confirmation reads 2
  ticks old, within the bound, and the search misses the write.
- `slow_clock_margin`: the same clock, with `s1` taking 1 tick off the bound before comparing:
  the rule holds.
- `slow_clock_short_margin`: a clock that may fall 2 ticks behind, 1 tick taken off the bound: at
  tick 3 the Confirmation reads 1 tick old, within the reduced bound, and the search is stale
  again. The margin must cover all the clock can lose.

So the largest drift under which property 1 holds is **zero in the slow direction**, and
unbounded in the fast one: a clock that can fall behind the client's over the bound breaks it,
by as much as it falls behind, unless the Replica takes that much off the bound. A Replica whose
clock may run slow by a fraction `ρ` must compare the age with `(1 - ρ) × bound`. Two cases bound
`ρ` for Thoth: a clock that stands still while the Node is suspended (Linux's `CLOCK_MONOTONIC`,
which Rust's `std::time::Instant` reads, does not count suspended time) has no bound at all, so
Thoth must read `CLOCK_BOOTTIME`, which does; NTP slews either clock by at most 0.05 %, so
`ρ = 0.0005` covers a clock that counts suspended time.

## Models, bounds and results

Every model has three Data Replicas. Unless a row says otherwise: one Search-only Replica `s1`,
searches sent to `s1`, `Bound = 2`, `Margin = 0`, no drifting clock, reference time up to tick 3
(`MaxTime`), at most 2 terms, 1 client write, 1 probe, no get, no restart, and 1 partition (it
may leave the Primary Replica of term 1 alone with `s1`). The checks are exhaustive within these
bounds. A pass model checks `NoStaleSearch`, `NoStaleGet`, `OneLeaderPerTerm` and
`CommitKnownIsCommitted`; a bite model checks the invariant it must break. Times are from one run
with `TLC_WORKERS=4` on a shared, loaded laptop, about 30 minutes in all.

| Model | Expected | Bounds that differ | Distinct states | Time |
|---|---|---|---:|---:|
| `rule` | pass | 2 probes | 6,909,696 | 211 s |
| `rule_data_replica` | pass | searches to `d1`, no `s1`, 2 probes | 8,881,080 | 267 s |
| `rule_restart` | pass | 2 probes, 1 restart, no partition | 4,625,197 | 312 s |
| `rule_gets` | pass | no `s1`, no search, time stands still, 3 terms, 2 writes, no probe, 2 gets, 1 restart, 2 partitions | 7,716,190 | 187 s |
| `slow_clock` | `NoStaleSearch` | `s1` up to 1 tick slow, 1 term, no partition | 6,113 | 1 s |
| `slow_clock_margin` | pass | `s1` up to 1 tick slow, `Margin = 1`, 2 probes | 12,683,514 | 300 s |
| `slow_clock_short_margin` | `NoStaleSearch` | `s1` up to 2 ticks slow, `Margin = 1`, 1 term, no partition | 7,961 | 1 s |
| `fast_clock` | pass | `s1` up to 2 ticks fast, 2 probes | 25,880,022 | 462 s |
| `heartbeat_renews_search_only` | `NoStaleSearch` | no probe, `TimelyHeartbeats` | 77,093 | 2 s |
| `heartbeat_renews_deposed_primary` | `NoStaleSearch` | searches to `d1`, no probe, `TimelyHeartbeats` | 214,898 | 4 s |
| `age_from_answer` | `NoStaleSearch` | 1 term, no partition | 3,054 | 1 s |
| `round_before_request` | `NoStaleSearch` | 2 probes, `TimelyHeartbeats` | 840,226 | 14 s |
| `no_noop_wait` | `NoStaleSearch` | no partition | 73,238 | 2 s |
| `view_not_checked` | `NoStaleSearch` | 1 term, no partition | 1,372 | 1 s |
| `visibility_not_checked` | `NoStaleSearch` | 1 term, no partition | 2,042 | 1 s |
| `seq_from_applied` | `NoStaleSearch` | 1 term, no partition | 1,375 | 1 s |
| `kept_across_restart` | `NoStaleSearch` | 1 term, no partition, 1 restart | 21,226 | 1 s |
| `answer_from_before_restart` | `NoStaleSearch` | 1 term, no partition, 2 probes, 1 restart | 80,058 | 3 s |
| `get_round_before_request` | `NoStaleGet` | no `s1`, no search, time stands still, no probe, 2 gets | 10,899 | 1 s |
| `get_no_noop_wait` | `NoStaleGet` | no `s1`, no search, time stands still, no probe, 1 get, no partition | 695 | 1 s |
| `get_on_confirmation` | `NoStaleGet` | no `s1`, no search, time stands still, 1 term, 1 get, no partition | 208 | 1 s |

`rule` and `rule_data_replica` cover partitions and the deposed Primary Replica; `rule_restart`
covers restarts (of `s1`, of the Primary Replica, of a follower) with elections but no partition.
Splitting them keeps each pass model within minutes. Larger runs stopped for time found no
violation in the states they reached: `rule` searching `d1` and `s1` together up to tick 4 (25.6
million distinct states), and `rule_restart` with 1 partition (17.1 million).

## Found in the design

The rule as section 6 states it holds in every model above. Two gaps let a Replica answer stale
while following the text as it was written; section 6 now closes both.

1. **An answer to a probe sent before a restart could qualify a new one**
   (`answer_from_before_restart`). Step 1 identified a request by the request, the Shard and the
   group incarnation, and step 2 matched an answer to "an outstanding request for this
   incarnation". A Replica that numbers its requests from 0 at each start, or by its clock's
   reading, which a reboot sets back, reuses a number after a restart; a delayed answer to the
   earlier probe, its read position from before the restart, then matches the new probe and is
   aged from the new asking. Fixed: a request carries a number the Replica draws at each start, so
   no restart reuses it, and an answer must match a request the Replica still awaits since its
   last start.
2. **The bound assumed a clock that never runs slow** (`slow_clock`). Step 4 says no clock of
   one Node is compared with another's, which holds, but the advertised bound is on the client's
   clock, and the age is measured on the Replica's. A clock that stands still while the Node is
   suspended, or is slewed slow, makes an old Confirmation look young. Fixed: the Replica uses a
   clock that counts suspended time (`CLOCK_BOOTTIME` on Linux, not `Instant`) and compares the
   age with the bound less the most its clock can lose over the bound (`slow_clock_margin`,
   `slow_clock_short_margin`).

The other rules the model checks (heartbeats renew nothing, age from the asking, a fresh round
after the request, the no-op wait, the view's coverage through application, the Seq mapping and
Visibility, evidence dropped at a restart, gets on a barrier of their own) are stated in section
6 and section 4 as the model needs them; each is load-bearing (its switch breaks a property).

## Abstractions and limits

- Data Replicas are interchangeable, so `rule_data_replica` searches `d1` alone (which elections
  make the Primary Replica, a deposed one or a follower) and symmetry covers `d2` and `d3`. A
  Search-only Replica changes no Data Replica's answer and no get, so the models that search a
  Data Replica or send gets have none; the others search `s1`. Checking each Replica in its own
  model keeps each exhaustive in minutes.
- A Shard incarnation change (lossy recovery) and a state replacement (a Shard snapshot
  installed) are not modelled: the first renumbers positions, so its Confirmations must go with
  it, as the design says; the second only changes the view, which is checked at each search.
- Membership changes, several Shards and the Coordinator's routing (readiness reports, another
  Replica tried) are out of scope: the Replica answering makes the final check, which is what is
  modelled.
- Bounds are small (above); the bites show that each rule is reached within them.

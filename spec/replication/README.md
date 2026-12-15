# The replication protocol, model-checked

`Replication.tla` models one Shard of a Collection of more than one Replica on a cluster of
three Nodes: the Catalog under Raft, the Primary term and its marker, the In-sync set,
admissions and removals of unknown outcome, the outside commit, log shipping, catch-up and
cut-back, compaction as far as it decides what ships, leases, failover, crashes, lost and
late messages, and searches and gets. TLC explores every interleaving of a small model and
checks the CL rules of `INVARIANTS.md` on each state (bead thoth-ng-6xc9.172).

Each action names the code it models (file and function) in its comment.

## Running

```sh
spec/run.sh                     # every model in models.list
spec/run.sh design-r2m1 fix95   # the models named
```

The script downloads `tla2tools.jar` (tlaplus v1.7.4, SHA-256 checked) into `spec/.tools/`
(gitignored), runs each model with 4 workers (`TLC_WORKERS` to change; TLC's states go to
`$TMPDIR`), and prints per model the result, the distinct states, the time, and whether the
result is the one `models.list` expects. TLC's output, with any counterexample, is kept in
`spec/.tools/out/NAME.out`. Java 11 or later.

## What is checked

| Property | Rule | What it says |
|---|---|---|
| `OnePrimaryPerTerm` | CL1 | at most one Replica holds the Primary role under a Primary term |
| `AckedOnInSync` | CL2, CL4 | an acknowledged write is in the log of every member of the committed Catalog's In-sync set, from which every later Primary Replica is named |
| `CommitHeldByInSync` | CL2, CL6 | the Primary Replica the Catalog names has committed nothing a member of its set lacks, Seq for Seq (thoth-ng-6xc9.173) |
| `CommittedAgree` | CL6, CL10 | no two Replicas commit different records at one Seq |
| `NoCutBelowCommit` | CL6 | no cut-back reaches below the committed Seq (thoth-ng-6xc9.174) |
| `CaughtUpPrefix` | CL10, CL11 | a Secondary Replica's log, once an answer showed it alike, is a prefix of its Primary Replica's |
| `SearchSeesAcked` | RT2, CL6, CL13 | a search a Replica serves unflagged misses no acknowledged write (see Readings) |
| `GetsExact` | CL12 | a Primary Replica that answers gets misses no acknowledged write |
| deadlock | | some step is always possible |
| `AllBack` (liveness) | CL3, CL9 | once the faults are over, every Replica is back in the set (thoth-ng-6xc9.151) |
| `WriteDone` (liveness) | CL6 | once the faults are over, a write sent is committed, or cut from every log |

## Models

`models.list` names each model, the result it must give, and what it covers; each `NAME.cfg`
holds its bounds. All: one Shard; one client write (`Writes = {1}`); one change of Primary
Replica (`MaxTerm = 1`); one crash; the Catalog at most 3 changes past its start
(`MaxVersion = 4`, more where noted); three voters (`Voters3`).

- `design-r2m1`, `design-r2m2`: the current design, every fix in, `replicas` 2, `min_in_sync`
  1 and 2: both Replicas in the set at the start, two faults (a message, a proposal or a
  Leader's contact lost, a lease or being in touch run out) besides the crash.
- `design-r3m1`, `design-r3m2`: the same for `replicas` 3: the three in the set at the start,
  one fault besides the crash, every behaviour of up to 18 steps (`MaxSteps`), with the two
  Secondary Replicas symmetric: 18 steps already take 25 to 40 minutes, and each step more
  multiplies the states by about two.
- `r2m1`, `r2m2`: `design-r2m1` and `design-r2m2` with the fix proposed for finding 1
  (`CountUnknown`), so that TLC looks past it.
- `fix68`, `fix95`, `fix119`, `fix125`, `fix128`, `fix151`, `fix161`: one fix removed each
  (`FixN = FALSE`); TLC must find that bug. Each checks the rule its bug broke. `fix68w`
  checks that thoth-ng-6xc9.68's first symptom stays gone without its fix.
- `fix173`, `async`: the commit a target lets through reaching the writer after the target is
  read (`AsyncCommit`), which the other models take as one step. `fix173` is this design
  (without thoth-ng-6xc9.173's fix, `Fix173 = FALSE`): TLC finds that bug. `async` has the
  fix, as on the branch that holds it (commit 9824e1e8), three Replicas, 18 steps.
- `late`: a proposal reaching the Leader after its proposer's wait ended (`LateProposals`),
  the case `INVARIANTS.md` CL2 leaves "Not covered".
- `stops`: the planned stop of a Secondary Replica (`leave_stopping`), its restart and
  admission again, with compaction, every behaviour of up to 34 steps (unbounded, it passed
  43 million states in 25 minutes and was still growing).
- `replace`: the Primary Replica replaced while its Node is up and hears the Leader
  (`replace_stuck`, `replace_stopping`).
- `voters5`: any Node cut off from the Leader and lagging while the others commit, as one of
  five voters may (`Voters3 = FALSE`): the gap section 9.4 leaves.
- `compact`: `fix151` with the fix: three Replicas, one behind a log compacted, the add again
  in place and the copy anew, the liveness of `AllBack`, and the invariants; under `Steer151`
  (see Fidelity).
- `live`: the liveness properties (`replicas` 2, `min_in_sync` 2, compaction), under the
  fairness Readings describes, after one crash and one other fault at most (with two, it was
  past 1.4 million states in 10 minutes and growing).

## Results

TLC 2.19 (tlaplus v1.7.4), 4 workers, on a 16-core Mac shared with Rust test runs, the JVM
an x86_64 one under Rosetta: wall-clock times, which vary by a factor of two or more with the
load. The models past 30 minutes are the liveness ones (TLC keeps the behaviour graph on
disk) and `design-r3m2`. "Result" is the property TLC found broken, or `pass`. The models
without compaction ran before the spec's last changes (the fairness, `Steer151`, the add
again's own check), none of which they reach.

| Model | Distinct states | Time | Result | Expected | |
|---|---:|---:|---|---|---|
| `design-r2m1` | 792,348 | 1 min 29 s | SearchSeesAcked | SearchSeesAcked | ok |
| `design-r2m2` | 6,158,219 | 2 min 56 s | pass | pass | ok |
| `design-r3m1` | 23,436,175 | 24 min 32 s | pass | pass | ok |
| `design-r3m2` | 22,562,714 | 36 min 51 s | pass | pass | ok |
| `r2m1` | 6,872,665 | 9 min 1 s | pass | pass | ok |
| `r2m2` | 6,158,219 | 7 min 45 s | pass | pass | ok |
| `late` | 15,923 | 3 s | AckedOnInSync | AckedOnInSync | ok |
| `stops` | 27,434,073 | 15 min 57 s | pass | pass | ok |
| `replace` | 22,671,793 | 15 min 13 s | pass | pass | ok |
| `voters5` | 2,359,915 | 1 min 16 s | SearchSeesAcked | SearchSeesAcked | ok |
| `compact` | 7,894,843 | 59 min 46 s | pass | pass | ok |
| `live` | 6,383,938 | 54 min 1 s | pass | pass | ok |
| `fix68` | 405,087 | 1 min 22 s | SearchSeesAcked | SearchSeesAcked | ok |
| `fix68w` | 3,997,339 | 4 min 40 s | pass | pass | ok |
| `fix95` | 9,501 | 3 s | SearchSeesAcked | SearchSeesAcked | ok |
| `fix119` | 80,551 | 16 s | AckedOnInSync | AckedOnInSync | ok |
| `fix125` | 5,772 | 3 s | AckedOnInSync | AckedOnInSync | ok |
| `fix128` | 10,193 | 2 s | AckedOnInSync | AckedOnInSync | ok |
| `fix151` | 256,192 | 1 min 5 s | liveness | liveness | ok |
| `fix161` | 37,637 | 8 s | SearchSeesAcked | SearchSeesAcked | ok |
| `fix173` | 11,256 | 2 s | AckedOnInSync | AckedOnInSync | ok |
| `async` | 23,543,622 | 21 min 16 s | pass | pass | ok |

## Fidelity

Each switch below removes one fix; with it removed TLC finds that bug again. The traces are
shortened: `LeaderCommit` and `Learn` show as `Next` in TLC's output.

- **thoth-ng-6xc9.68** (`fix68`, `Fix68 = FALSE`: a Node restarts on any Catalog up to the one
  it read). n1 alone proposes n2's InSync and is cut off from the Leader; the change commits;
  the Leader names n2, which takes write 1 alone; n2 crashes and restarts on the first
  Catalog, which names n1 the Primary Replica: its reconcile makes it a Secondary Replica and
  it grants n1 a lease, so n1 serves searches missing write 1 (`SearchSeesAcked`). The bug's
  first symptom, a lone Primary Replica acknowledging writes alone, no longer comes back with
  the switch: thoth-ng-6xc9.128's reopen counts n2 as an admission of unknown outcome, so n1
  stays in the outside commit (`fix68w`: `AckedOnInSync` holds, 4.0 million states).
- **thoth-ng-6xc9.95** (`fix95`, `Fix95 = FALSE`: a Primary Replica serves searches whatever
  its lease and contact, and the one named waits no Catalog window). n1's lease from n2 runs
  out and n1 is cut off from the Leader; the Leader names n2, which takes write 1 alone; n1,
  its Catalog not current and holding no lease, serves searches missing it.
- **thoth-ng-6xc9.119** (`fix119`, `Fix119 = FALSE`: the reconcile's read and apply are two
  steps). n1 proposes n2's InSync and crashes; the change commits; n1 restarts on the Catalog
  before it, counting n2 (the reopen), takes write 1 under the outside commit; its reconcile
  reads that Catalog (n1 alone); n1 applies the InSync and lets go of n2's admission; the
  reconcile applies its read, takes n1 out of the outside commit and acknowledges write 1,
  which n2, in the set, lacks (`AckedOnInSync`).
- **thoth-ng-6xc9.125** (`fix125`, `Fix125 = FALSE`: an admission of unknown outcome is let go
  of at once). n1 proposes n2's InSync, takes write 1, the change commits, its answer is lost
  (`GiveUp`); n2 lapses and n1 lets it go, leaves the outside commit and acknowledges write 1,
  which n2, in the set, lacks.
- **thoth-ng-6xc9.128** (`fix128`, `Fix128 = FALSE`: a restart forgets an admission). n1
  proposes n2's InSync and crashes; the change commits; n1 restarts on the Catalog before it,
  takes write 1, and its reconcile, counting no admission, takes it out of the outside commit:
  write 1 acknowledged, n2 in the set without it.
- **thoth-ng-6xc9.151** (`fix151`, `Fix151 = FALSE`: a Primary Replica answers a Seq it
  compacted as a Secondary Replica `Internal` and records nothing). n3, outside the set,
  holds nothing; n1 takes write 1 and commits it with n2; n2 compacts past it as a Secondary
  Replica; n1 crashes and restarts; the Leader names n2, which takes the role; n3 asks n2 and
  is answered NotShippable; n1 is admitted again (set {n1, n2}); then forever n3 asks and is
  answered NotShippable, and it is never added again (`AllBack` violated, 42 steps and a
  cycle). The lasso lies too deep for TLC to reach unsteered (past 6 million states at depth
  21 in 25 minutes): `fix151` and `compact` run under `Steer151`, an action constraint that
  keeps n3 idle, n1 the only Node to crash and only once n2 compacted, and n1 from compacting,
  until n2 holds the role. It only removes behaviours, so the trace is one of the spec's.
- **thoth-ng-6xc9.161** (`fix161`, `Fix161 = FALSE`: no flag for a Primary Replica short of its
  marker; `min_in_sync` 2). Write 1 is committed by n1 with n2; n2 holds it but never hears
  the commit; n1 crashes, n2 is named alone below `min_in_sync`, so it commits nothing, not
  even its marker, and serves searches unflagged from its committed Seq, missing write 1.
- **thoth-ng-6xc9.173** (`fix173`: `AsyncCommit` with `Fix173 = FALSE`, which is this design;
  the fix is on a branch not merged, commit 9824e1e8). n1 and n2 in the set, n3 asking. n1
  ships n3 its log whole (through Seq 0), takes write 1 and ships it to n2; n2's next ask
  lets the commit through Seq 1, still on its way to the writer; n3 asks holding Seq 0, keeps
  up, holds the committed Seq (0) and is proposed; the commit lands and write 1 is
  acknowledged; the InSync commits, and n3 is in the set without write 1 (`AckedOnInSync`).
  With the fix (`async`), n3 is proposed only once it holds Seq 1.
- **thoth-ng-6xc9.174**: not expressed. The model has no derived state; what it can check,
  that no cut-back reaches a committed record (`NoCutBelowCommit`), holds in every model. A
  Secondary Replica does cut back records it holds uncommitted (a deposed Primary Replica's
  last appends), so whatever it indexed from them must go with them: the place to look.

## Findings

Counterexamples TLC finds on the current design, and those that were the model's mistakes.

### 1. A Primary Replica alone in its set serves past an admission of unknown outcome (design: RT2, CL12)

`design-r2m1`, `min_in_sync` 1. The trace, shortened (20 steps):

1. n2's lease at n1 runs out (heartbeats late); n1 proposes n2's removal as silent; the
   removal commits (version 2, set {n1}); both Nodes apply it.
2. n2 asks and keeps up; n1 counts it under the outside commit and proposes its InSync.
3. n1 crashes; the InSync commits (version 3, set {n1, n2}).
4. n1 restarts on version 2 and hears no Leader; `Coordinator::reopened` counts n2 as an
   admission of unknown outcome, so the outside commit holds.
5. The Leader, n1 silent, names n2 (version 4, Primary term 1, set {n2}); n2 waits out the
   lease it granted and a Catalog window (n1's Catalog is not current), takes the role and,
   alone, acknowledges write 1.
6. n1, the Primary Replica of its Catalog and alone in that set, serves searches unflagged
   and answers gets without write 1 (`SearchSeesAcked`; `GetsExact` too), as long as it hears
   no Leader.

The same end comes without the crash: n1 cut off from the Leader once it proposed the InSync,
its answer lost (`GiveUp`). The cause: `route::refuses_searches` takes a Primary Replica alone
in its Catalog's set as leased (`alone`), whatever its contact, and `leases::answers_gets` too
("A Shard whose set is its Primary Replica alone needs no lease"). Both read the set from the
Node's Catalog, which may predate an InSync this Replica proposed whose outcome it does not
know: `Followers::proposed` records it (after `catalog::WAIT`, or counted by `reopened`), and
the admission keeps the commit waiting on it, but neither rule looks there. Then the Replica
admitted may be named in its place and take writes once the windows pass, and the old one
serves without bound. The fix the model checks (`CountUnknown`; `r2m1` and `r2m2` pass): both
rules count as members each Replica whose InSync this one proposed and has not learnt the
outcome of, so it serves only holding a lease from each, or with its Catalog current.

### 2. An admission committed after its removal was refused (design, documented: CL2)

`late`, with `LateProposals`. n1 proposes n2's InSync and takes write 1 under the outside
commit; its wait ends, outcome unknown (the proposal still on its way); n2 lapses and n1
proposes its removal first (thoth-ng-6xc9.125); the removal reaches the Leader first and is
refused (n2 is not in the set); then the InSync commits; n1, told Refused, lets n2 go, leaves
the outside commit and acknowledges write 1, which n2, now in the set, lacks
(`AckedOnInSync`). `INVARIANTS.md` CL2 leaves this case "Not covered". Every other model
takes a proposal to reach the Leader within its proposer's wait.

### 3. A Secondary Replica in touch with a deposed Primary Replica, one of five voters (design, documented: RT2)

`voters5`, with `Voters3 = FALSE`. n2 asks n1 and is in touch; n1's Node is lost and n2's
is cut off from the Leader; the Leader names n3 (set {n2, n3}); n3 takes write 1, removes n2
and acknowledges write 1 alone; n2, on its Catalog (n1 Primary Replica, n2 in the set) and in
touch, serves searches missing it (`SearchSeesAcked`). TLC's trace keeps n2 in touch with n1
though n1 is down, which time forbids (n2's last ask was before n3's promotion, so its touch
ends by the removal); the case that stands has n1 up and cut off with n2, still answering as
Primary Replica, so n2 stays in touch past its removal. With three voters the removal needs
n1's or n2's Node in the quorum, which learns of n3 first; with five it does not. The design's
decision of 2026-12-11 leaves this gap ("a Node that makes no such majority (no voter, or one
of five voters) keeps the rule of being in touch, and the gap").

### 4. A member restarted may find its Primary Replica compacted past its committed Seq (design: availability, no rule broken)

Seen in `live` before the removal for lag was fair. n1 holds Seq 1 durably and has asked
saying so, so its retention pin is at Seq 1 (`heard_from`, `follow_pin`), but it has not
heard that Seq 1 is committed; n2 compacts through Seq 1; n1 restarts. Its ask names its
committed Seq (0), as `ship_once` does once `agreed` is lost, so it asks for Seq 1, which is
gone: NotShippable. A member, it is not added again: it lags until removed for lag, then is
added again and copied anew from files. Nothing is lost and `live` passes, but a restart at
the wrong moment costs a removal (writes stop meanwhile where `min_in_sync` equals the
members) and a full copy. The pin could follow the lower of the durable Seq an ask names
and the committed Seq it names, at the price of keeping one round trip more of log.

### Counterexamples that were the model's mistakes

Each showed a reading the model got wrong, fixed in the spec as `README.md` Readings says:

- A Secondary Replica in touch with a deposed Primary Replica, its touch untimed, served
  searches missing writes its successor acknowledged after removing it (`SearchSeesAcked`).
  Being in touch is timed (`ShardHost::in_touch`); see Readings.
- A Node that made the quorum of a change kept an older Catalog after it, then served on it.
  The voters of a quorum have applied what was committed before.
- A Node that did not hear the Leader had its proposals committed. Proposals are forwarded by
  a Node that hears it.
- An answer from a Replica that had crashed since put the asker in touch, past the new
  Primary Replica's removal of it. Such an answer is `Stale`.
- Before the model kept `Followers::whole_to`, a Replica kept up only holding all its Primary
  Replica held: stricter than the code, which hid thoth-ng-6xc9.173.
- Liveness (`live`, `compact`): a Primary Replica proposed a removal or an add again, gave up
  before the Leader's refusal came, and proposed it again forever; and, refused, proposed an
  add again its own Catalog already held, forever, while the Replica copied anew waited. The
  Leader's answer is now strongly fair, and an add again is proposed only if the proposer's
  own Catalog takes it, as `add_again` checks (`catalog.clone().apply`).
- Liveness (`live`): a member restarted asked for a Seq its Primary Replica had compacted
  (it had held it before the crash), was answered NotShippable forever, and was never removed
  for lag, so a write waited on it forever. `look_at_lag` removes such a member; the model's
  removal for lag was not fair. It is now.

## Readings

Where the design leaves a choice that changes a result, the model takes this one:

- **A Secondary Replica's freshness.** A Secondary Replica in touch with its Primary Replica
  (an answer shipping nothing within `server.replica_lag_timeout`) serves searches though it
  may lack the commit of what the last round trip shipped (thoth-ng-6xc9.76, section 2) or
  writes that Primary Replica holds that its next answer brings. `SearchSeesAcked` excuses a
  write in its own log or in the log of the Primary Replica it is in touch with, still under
  that Primary term; not one neither holds.
- **Time.** Leases, Catalog windows, the lag timeout and being in touch end when the
  environment says, and a wait on one is a guard on the state its timing argument promises
  at its end: a Catalog window has passed once every other Node applied the change, is
  down, or hears the Leader no more (`route::current_window`); a removal for lag comes once
  the member is out of touch with the Replica removing it (`ShardHost::in_touch`); the
  Primary Replica's lease from a member ends before that member's grant does. Each end is
  free once what renewed it has stopped (the grant, the answers), and a fault otherwise.
- **Being in touch with a deposed Primary Replica.** `hears_primary` checks no Primary term:
  a Secondary Replica stays in touch the timeout past its last answered ask, whoever answered
  it. With three voters the model takes it that this never outlasts a removal by the
  Primary Replica named next: the removal comes no sooner than the timeout past that one's
  promotion (`silent_for`, `Followers::lag`), the member asked the old one last before the
  promotion (its Node applied the change naming the new one, or was cut off from the Leader,
  the Catalog window), and to be back in the quorum that commits its removal its Node applies
  that change and asks the new one, the third voter being the deposed one's Node. So an
  answer under a Primary term a later Primary Replica has superseded puts no Replica in touch,
  and no member in touch with another Primary Replica is removed. `voters5` lifts both.
- **Raft.** The Catalog is the sequence of committed versions. A proposal is forwarded only by
  a Node that hears the Leader; it commits or is lost, and its answer may come after its
  proposer stopped waiting. A proposal on its way when its Node crashes reaches the Leader, or
  never will, before the Node restarts (a forward's transit is shorter than a restart). With
  `Voters3`, a change commits only while a majority of the three voters is up, hears the
  Leader and has applied what was committed before (the append it answers carries the
  Leader's commit). A Node that hears the Leader may still lag it by any number of changes.
- **Admission.** A Replica asking keeps up when it holds what the Primary Replica held
  durably at its last answer that shipped it the log whole (`Followers::whole_to`; every
  answer ships it whole here, the log being short). A Node has one proposal of its own in
  flight at a time (the code runs removals and adds again beside an admission).
- **The writer.** A commit reaches the writer in the step that decides it, but with
  `AsyncCommit` (`fix173`, `async`), where the commit a target read as an ask is heard lets
  through lands in a later step (`Land`). Durable is at once: a Batch appended is in the log,
  and a committed Seq survives a crash (the manifest records it at its next publish, so after
  a crash it may be older: not modeled).
- **Fairness** (`LiveSpec`). Each step of the protocol is weakly fair, and the Leader's answer
  to a proposal strongly fair: it is lost, its proposer giving up first, only finitely often.
  Weakly fair, it let a Primary Replica propose a removal, give up before the refusal came,
  and propose it again forever (both liveness models failed so).
- **Failover.** The Leader names any member up when the Primary Replica's Node is down or
  hears it no more (`replace_silent`); `ReplaceAnytime` lets it do so at any time
  (`replace_stuck`, `replace_stopping`).
- **The reconcile** runs as one step under `changes` (thoth-ng-6xc9.119's fix); without the fix
  (`Fix119 = FALSE`) its read and its apply are two steps with anything between.

## Not modeled

Moves (adds, removals, hand-overs, fenced sources) but the add again in place, Codebooks,
Segments, the derived state (indexes, PK directories), Indexing lag and the freshness target,
more than one Shard or Collection, Batches of more than one write and Op ids (a client's
retry), the Left word's timing (`gone`, `given_up`), a Primary Replica's own planned stop
(`replace_stopping` is `replace`'s, `tell_left` is not), retention pin timeouts
(`follow_pin`), cluster levels, the Leader's own Node, and real time.

## What to model next

- The derived state a cut-back must roll back (thoth-ng-6xc9.174): an index per Replica fed
  from its log, and an invariant that a search sees nothing its log no longer holds.
- A committed Seq the manifest records late, so a crash restarts on an older one.
- More than one proposal of a Node in flight (an admission beside a removal for lag).
- Moves: the add, the hand-over and the fenced source, one Shard moving between Nodes.
- `replicas` 3 past 18 steps: a bounded depth-first run (`-dfid`), or the simulator
  (`-simulate`) for long behaviours.

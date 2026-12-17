# Recovery across the Replication WAL and the Canonical log

`Recovery.tla` models one Replica applying its Replication group's committed entries to its Engine, losing power at any step and reopening. It follows `docs/design/replication-wal-design.md`, section 9, "Two complementary records of applied progress" and "Deterministic application and Op ids". It was checked with TLC before the recovery bead (thoth-ng-5eyq.5) is coded, to find the rules that recovery needs (bead thoth-ng-5eyq.21). Vocabulary follows `GLOSSARY.md`, section Replication.

## Running

```bash
TLC_WORKERS=4 spec/run.sh recovery              # every model in models.list
TLC_WORKERS=4 spec/run.sh recovery recovery     # one model
```

`spec/run.sh` downloads TLC v1.7.4 once into `spec/.tools/` and checks its hash. It needs Java 11 or later. Each model is a `NAME.cfg` here. `models.list` names the result TLC must give for each: `pass`, or the invariant it must find broken. TLC's output, counterexamples included, is kept in `spec/.tools/out/recovery-NAME.out`.

## What the model holds

The Replication group is its committed sequence `H`, chosen once at the start among every sequence of `N` entries of three forms: a write carrying an Op id, a Membership change, a blank entry. A write makes a Batch, or makes none when the Operation directory holds its Op id inside retention: a duplicate Op id. The four kinds of the bead (Batch, duplicate, Membership change, blank) all arise. Raft itself is not modelled: every entry of `H` is committed, and the group supplies any entry past the Replica's purged Replication WAL.

The Replica's steps, each named after the code or design step it stands for:

| Action | Stands for |
|---|---|
| `FlushWal` | `RaftLogStorage::append` and its `IOFlushed`: the next entry is durable in the Replica's own Replication WAL |
| `SyncBatch` | `writer.rs` `write_group`: BatchStart, mutations restamped from the next Seq, `BatchCommit` with the entry's Raft log id (bead .1), one `sync_data`, crash point `commit.synced` |
| `PublishDirectories` | `write_group` after the sync: `ops.stage` and `pk.stage` in one fjall batch, `ops.commit` (`PersistMode::Buffer`), crash point `commit.recorded`; the apply returns and the Applied position advances |
| `ApplyWithoutBatch` | a duplicate Op id (`OpDirectory::admit` answers `Recorded`), a Membership change or a blank entry: nothing written |
| `PublishCheckpoint` | `ManifestStore::publish_with` (a seal's, a compaction's swap, an index publication) carrying the `ReplicationCheckpoint` of the Applied position; it lags as long as no Manifest is published |
| `SyncDirectoryJournal` | `OpDirectory::persist`, the seal's step 3, `sync_visibility`: the directories' writes so far are durable |
| `Sweep` | `OpDirectory::sweep` |
| `Compact` | `compaction.rs` `write_outputs`, `BatchCommit` arm (~line 1153): a Batch whose mutations were all dropped and whose Op id is past retention loses its BatchStart and `BatchCommit`; inputs at or below `compaction_horizon` |
| `Purge` | `RaftLogStorage::purge`, which openraft asks for after a Shard snapshot |
| `Crash` | a power cut: everything volatile is lost, and with `LoseDirectory` derived/ too |
| `Reopen` | `Shard::open` (`reconcile`, then `ops::catch_up`), the reconciliation of design section 9, then openraft's `get_initial_state` (`storage/helper.rs`) |

The reopen opens the Manifest and its Replication checkpoint, takes the Applied position from the last `BatchCommit` after the checkpoint's cut (the checkpoint's own when there is none), takes the Membership from the checkpoint and the Membership changes the Replication WAL holds between the cut and that position, and catches the directories up from the Canonical log. It stops serving when the checkpoint is ahead of the Canonical log (as `reconcile` refuses a Manifest ahead of the log), when a Batch after the cut has lost its `BatchCommit`, or when the WAL lacks an entry between the cut and the position. The entries after that position are then applied again by the ordinary steps, as openraft re-applies committed entries past the applied state it is told, each decided again by the Operation directory at its own logical time.

Abstractions:

- The replicated logical time of entry `e` is `e`. The design's rule (the higher of the proposed timestamp and the previous logical time) gives a time that never goes back and that every Replica reads alike; the model assumes exactly that and no more.
- A Batch takes one Seq: the k-th Batch of `H` is at Seq k. A Seq range changes nothing the properties read.
- One Canonical sync per Batch. A group of Batches under one sync leaves, after a power cut, its Batches up to some whole `BatchCommit` (L4): the states one sync per Batch reaches.
- The Operation and PK directories are one directory: their entries and applied Seq go in one fjall batch (L6), and the PK directory's durable Seq is the compaction horizon.
- The Replication WAL runs at most one entry ahead of the Applied position. An entry further ahead is applied again from the WAL or from the group alike, so it changes nothing a reopen reads.
- Whether every mutation of a Batch was dropped is left free: compaction may drop any Batch its other conditions allow.
- The Membership is the log id of its last change, 0 for the initial one.

## Properties

Each is an invariant of `Recovery.tla`, checked in every reachable state.

**P1. A prefix applied exactly once.**
- `OnceAtItsSeq`: the Canonical log holds Batches of the committed sequence, each once, each at the Seq its first application gave it. No Batch twice, none at a new Seq, none skipped. Checked whether the Replica runs or not.
- `EngineAgrees`: a running Replica's Canonical log holds exactly the Batches of the prefix its Applied position names (and the one being applied), and its Operation directory decides every later entry as that prefix does.

**P2. The position and Membership reported are the prefix's.** `PositionAgrees`: a running Replica's Membership and last Seq are those of the prefix through its Applied position, after any reopen, with any kind of entry after the last Batch. `NoReopenPastEveryKind` shows this is not vacuous: TLC must find a reopen that establishes a position past the last Batch through a duplicate Op id, a Membership change and a blank entry, after compaction dropped a whole Batch and the WAL was purged.

**P3. No removal takes the only evidence.** `EvidenceKept`: in every state, a reopen from the durable state alone would establish a prefix, with that prefix's Canonical log, Membership and directory decisions. No compaction, purge or sweep removes what it needs.

## Bounds and results

Every model: `N = 6` entries, Op ids `{o1, o2}` under symmetry, retention `R = 3` entries of logical time, at most 2 power cuts, derived/ lost or kept at each (except `compact_past_checkpoint`). Every sequence of 6 entries is explored: 4^6 = 4,096 of them, 2,080 up to symmetry. Run with 4 workers on a shared machine.

| Model | Result, as expected | Distinct states | Time |
|---|---|---:|---:|
| `recovery` | pass (search depth 27) | 8,950,632 | 484 s |
| `cover` | `NoReopenPastEveryKind` broken | 2,251,403 | 18 s |
| `as_written` | `OnceAtItsSeq` broken | 1,917,779 | 39 s |
| `sweep_at_applied_time` | `OnceAtItsSeq` broken | 1,878,592 | 34 s |
| `compact_at_applied_time` | `OnceAtItsSeq` broken | 2,309,850 | 32 s |
| `apply_before_flush` | `EvidenceKept` broken | 5,256 | 1 s |
| `no_checkpoint` | `PositionAgrees` broken | 89,510 | 3 s |
| `purge_past_checkpoint` | `EvidenceKept` broken | 12,492 | 1 s |
| `checkpoint_before_sync` | `EvidenceKept` broken | 9,417 | 1 s |
| `compact_past_checkpoint` | `EvidenceKept` broken | 657,767 | 10 s |
| `no_log_id` | `EngineAgrees` broken | 29,271 | 2 s |

A model expected to break stops at the first counterexample, which TLC's breadth-first search makes a shortest one. Its states are those explored until then.

The cover's counterexample: a Batch of `o1` at 1, a blank entry at 2, a duplicate of `o1` at 3, a Membership change at 4; the checkpoint published at 4; Batch 1 compacted away whole; the WAL purged through 1; a power cut. The reopen reports position 4, Seq 1 and Membership 4.

## Fidelity switches

Each switch removes one rule, and TLC finds the property that rule keeps. The design's value is the first.

| Switch | Rule it removes | Model | TLC finds |
|---|---|---|---|
| `Checkpoint = FALSE` | A Replication checkpoint is published with the Manifest; without it a reopen reads the last Batch alone | `no_checkpoint` | `PositionAgrees`: a Membership change at 1, a Batch at 2, the WAL purged through 2 (all the last Batch covers), a power cut: the reopen reports position 2 with the initial Membership. The lost Membership change the design predicts. Kept in the WAL, the change would be found; without a checkpoint the WAL can never be purged past it. |
| `PurgeBound = "applied"` | The WAL is purged only through the durable checkpoint | `purge_past_checkpoint` | `EvidenceKept`: an entry applied (a blank one) and the WAL purged through it before any checkpoint covers it: a reopen can no longer tell whether that entry changed the Membership. |
| `CkptBeforeSync = TRUE` | A checkpoint covers only Batches already synced | `checkpoint_before_sync` | `EvidenceKept`: the checkpoint names Seq 1 while the Canonical log is empty; a reopen refuses, as `reconcile` refuses a Manifest ahead of the log. |
| `CompactBound = "horizon"` | Compaction drops only Batches the durable checkpoint covers | `compact_past_checkpoint` | `EvidenceKept`: a Batch at 1, three blank entries, the journal synced, and compaction drops Batch 1's `BatchCommit` before any checkpoint covers it: a reopen can no longer tell which entry Seq 1 belongs to. |
| `LogIdInCommit = FALSE` | Each `BatchCommit` carries its Raft log id | `no_log_id` | `EngineAgrees`: a Batch synced, a power cut: the reopen knows only the checkpoint's position 0, so its Engine holds a Batch past the position it reports. |
| `ApplyBeforeFlush = TRUE` | An entry is applied once the Replica's own WAL holds it durably | `apply_before_flush` | `EvidenceKept`: a Batch synced before the WAL flushes its entry: a reopen would report that Batch's position with no WAL entry between the checkpoint and it, so it cannot rebuild a Membership change there. |
| `SweepClock = "applied"` | The sweep judges expiry at the durable checkpoint's logical time | `sweep_at_applied_time` | `OnceAtItsSeq`: see finding 1. |
| `CompactClock = "applied"` | Compaction of expired Batch metadata judges expiry at the durable checkpoint's logical time | `compact_at_applied_time` | `OnceAtItsSeq`: see finding 1, with derived/ lost. |

`compact_past_checkpoint` also sets `CompactClock = "applied"`: compaction judging expiry at the durable checkpoint's time never reaches past that checkpoint, since a Batch's Op id expires only after its own entry. It keeps derived/, so only the missing `BatchCommit` can break.

## Findings in the design as written, and the fixes made

**1. An Op id removed at the live logical time breaks the reopen's replay** (`as_written`, `OnceAtItsSeq`). The design says to evaluate expiry against "the same replicated time" everywhere, sweep and compaction of expired Batch metadata included, which reads as the time of the live Applied position. TLC's counterexample, with retention 3: a write of `o1` at 1 makes a Batch, a write of `o1` at 2 is a duplicate, blank entries follow; at time 4 the sweep deletes `o1`, the journal syncs, a power cut. The reopen takes position 1 from the last `BatchCommit` and applies entry 2 again at its own time 2: `o1` is gone, so the duplicate becomes a new Batch at Seq 2. Compaction does the same through a rebuild (`compact_at_applied_time`): a Batch of `o1` at 1, a blank entry, the checkpoint at 2, a duplicate of `o1` at 3, a blank at 4; compaction at time 4 drops Batch 1's `BatchCommit`, which the checkpoint covers; a power cut loses derived/. The rebuilt directory lacks `o1`, and entry 3 applied again becomes a Batch at Seq 2. Fix, made in the design ("Use the same expiry rule everywhere"): whatever removes an Op id (the sweep, compaction of expired Batch metadata, a rebuild skipping expired Packs) judges expiry at the logical time of the durable Replication checkpoint. Every entry a reopen applies again comes after that checkpoint, so an Op id expired then is expired for all of them. Admission and lookup still judge at the entry's own time. With the fix, compaction of expired metadata never reaches past the durable checkpoint either.

**2. openraft applies an entry before the Replica's own WAL flushes it** (`apply_before_flush`, `EvidenceKept`). The design is silent on the order. openraft 0.10.2 lets the state machine apply a committed entry once it is appended, before the local flush (`raft_state/io_state.rs`, `calculate_local_committed`; `storage/helper.rs` lines 161-196, which purges the resulting hole at startup). A power cut then keeps a Batch in the Canonical log and loses WAL entries before it. The reopen needs those entries to rebuild the Membership, and refuses; openraft's own startup would go on with whatever Membership the state machine reports, an older one. Fix, made in the design: apply an entry only once the Replica's own WAL holds it durably. The state machine waits for the log store's flushed position, which adds no sync. Another fix would publish a checkpoint whenever a Membership change is applied; it is not taken, as it adds a sync to a path the first rule leaves alone.

**3. The purge bound, made exact.** The design said "purge covered history only when local recovery and snapshot catch-up remain possible". The model shows the bound: through the durable Replication checkpoint, never the live Applied position (`purge_past_checkpoint`). openraft asks for a purge after each Shard snapshot, up to the snapshot's position, which can pass the durable checkpoint. The design now says the log store defers such a purge until a newer checkpoint is durable, and states how the reopen takes its position and Membership.

The other rules hold as written: a checkpoint covers only synced Batches, compaction keeps what the durable checkpoint does not cover, and the per-Batch log id is needed beside the checkpoint.

## Not modelled

- Raft: elections, uncommitted suffixes, the group's own WAL retention. A Replica whose next entry the group no longer holds needs a Shard snapshot (bead .8).
- Damaged or torn files and the refusals they cause: bead .5's `FaultFs` tests.
- The logical time computation itself, a change of `policy_version`, the Shard incarnation, Shard snapshot installation.
- A retention period that differs between entries. The Engine judges every site by the time every Op id is expired through, `H`: the highest of each Batch entry's logical time less the retention it carried, which only grows (INVARIANTS.md RS1, thoth-ng-5eyq.7). With `R` constant, `H` is the logical time less `R`, as modelled; the durable checkpoint's `H` takes the place of its logical time where the model judges expiry at it. A reopen past the checkpoint learns `H` from the WAL's entries after it, as it learns the Membership.
- Documents, the PK directory's contents, Delete jobs and Visibility.
- A power cut inside the reopen: it is one step. `ops::catch_up` resumes from its last fjall write (L6), and the reopen publishes nothing the model reads.
- Group commit's pipelining and duplicates of a Batch in flight: entries are applied one after another.

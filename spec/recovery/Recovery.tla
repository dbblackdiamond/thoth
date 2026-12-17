------------------------------ MODULE Recovery ------------------------------
(***************************************************************************)
(* One Replica applying its Replication group's committed entries to its  *)
(* Engine, crashing at any step and reopening: recovery across the        *)
(* Replication WAL and the Canonical log                                  *)
(* (docs/design/replication-wal-design.md, section 9, "Two complementary  *)
(* records of applied progress" and "Deterministic application and Op     *)
(* ids").                                                                  *)
(*                                                                         *)
(* The Replication group is abstracted to its committed sequence H, chosen *)
(* once among all sequences of N entries: a write carrying an Op id, a     *)
(* Membership change or a blank entry. A write makes a Batch, or makes     *)
(* none when its Op id is recorded and not past retention: a duplicate Op  *)
(* id. Raft itself is not modelled: every entry of H is committed, and the *)
(* group supplies any entry past the Replica's purged Replication WAL. An  *)
(* entry at or before the purge only that WAL held.                        *)
(*                                                                         *)
(* Abstractions, each argued in README.md:                                 *)
(*  - The replicated logical time of entry e is e: it never goes back, and *)
(*    every Replica reads the same.                                        *)
(*  - A Batch takes one Seq: the k-th Batch of H is at Seq k.             *)
(*  - A Canonical sync makes one Batch durable whole. A group of Batches  *)
(*    under one sync leaves, after a power cut, its Batches up to some     *)
(*    BatchCommit (L4): the states one sync per Batch reaches.             *)
(*  - The Membership is the log id of its last change (0: the initial).    *)
(*  - The Operation and PK directories are one directory: their entries    *)
(*    and applied Seq go in one fjall batch (L6).                          *)
(*  - A power cut loses every volatile thing: the Applied position, the    *)
(*    Membership in memory, the directories' writes since their journal's *)
(*    last sync and the Replication WAL's entries not flushed. A Manifest *)
(*    publication is atomic (manifest.rs).                                 *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    N,              \* entries in the committed sequence
    Ops,            \* Op ids
    NoOp,           \* the Op id field of an entry that is not a write
    R,              \* log.op_id_retention, in units of replicated logical time
    MaxCrashes,     \* power cuts in one behaviour
    LoseDirectory,  \* a power cut may also lose derived/: the directories rebuild from the log
    \* Fidelity switches. The design's value is the first one named.
    Checkpoint,     \* TRUE: a Replication checkpoint is published with the Manifest.
                    \* FALSE: a reopen reads the last Batch alone.
    LogIdInCommit,  \* TRUE: each BatchCommit carries its Raft log id.
    CkptBeforeSync, \* FALSE: a Replication checkpoint covers only Batches already synced.
    ApplyBeforeFlush, \* FALSE: an entry is applied once the Replica's own Replication WAL
                    \* holds it durably. TRUE: as soon as it is committed (openraft 0.10.2).
    PurgeBound,     \* "checkpoint": the Replication WAL is purged through the durable
                    \* Replication checkpoint at most. "applied": through the Applied position.
    CompactBound,   \* "checkpoint": compaction drops only Batches the durable Replication
                    \* checkpoint covers. "horizon": main's compaction horizon alone.
    SweepClock,     \* "checkpoint": the sweep judges expiry at the durable Replication
                    \* checkpoint's logical time. "applied": at the Applied position's.
    CompactClock    \* the same choice for compaction of expired Batch metadata.

ASSUME N \in Nat /\ R \in Nat \ {0} /\ MaxCrashes \in Nat
ASSUME NoOp \notin Ops
ASSUME PurgeBound \in {"checkpoint", "applied"} /\ CompactBound \in {"checkpoint", "horizon"}
ASSUME SweepClock \in {"checkpoint", "applied"} /\ CompactClock \in {"checkpoint", "applied"}

VARIABLES
    H,          \* the committed sequence of the Replication group
    up,         \* the Replica's process runs
    stopped,    \* a reopen found the evidence short and the Replica stopped serving
    crashes,    \* power cuts so far
    ap,         \* volatile: the Applied position, as the last entry applied
    mb,         \* volatile: the Membership the Replica holds
    pend,       \* volatile: entry ap+1's Batch is synced, its apply has not returned
    dir,        \* volatile: the Operation directory, Op id -> commit time of its latest Batch (0: none)
    canon,      \* durable: the Canonical log's Batches in Seq order, [lid, gone]: the entry it
                \* applies (the model's truth, read by a reopen only from a BatchCommit kept
                \* with its log id) and whether compaction dropped its BatchStart and BatchCommit
    ckpt,       \* durable: the Replication checkpoint in the current Manifest: [lid, seq, memb]
    walLo,      \* durable: the Replication WAL is purged through this log id
    walHi,      \* durable: the Replication WAL is flushed through this log id
    dirDur,     \* durable: the Operation directory as of its journal's last sync: [rec, seq]
    reopened    \* history: a reopen established the Applied position, no entry applied since

vars == <<H, up, stopped, crashes, ap, mb, pend, dir, canon, ckpt, walLo, walHi, dirDur, reopened>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(a, b) == IF a < b THEN a ELSE b
OpSymmetry == Permutations(Ops)   \* Op ids are interchangeable: no property names one

Entries == {[k |-> "w", op |-> o] : o \in Ops} \cup {[k |-> c, op |-> NoOp] : c \in {"m", "b"}}
NoRecord == [o \in Ops |-> 0]
Expired(at, now) == now >= at + R                 \* OpDirectory::expired

(***************************************************************************)
(* The reference: H applied once, in order, to an empty Replica.          *)
(***************************************************************************)
\* The entries that make a Batch: a write whose Op id has no Batch inside retention at the
\* entry's logical time (OpDirectory::admit; design, "Decide deduplication in log order").
NewRef == LET f[e \in 0..N] ==
                IF e = 0 THEN {}
                ELSE LET S == f[e - 1]
                     IN IF /\ H[e].k = "w"
                           /\ ~\E j \in S : H[j].op = H[e].op /\ ~Expired(j, e)
                        THEN S \cup {e} ELSE S
          IN f[N]
RefSeq(x) == Cardinality({e \in NewRef : e <= x})          \* last Seq of the prefix through x
RefMemb(x) == LET ms == {e \in 1..x : H[e].k = "m"} IN IF ms = {} THEN 0 ELSE Max(ms)
RefLatest(o, x) == LET B == {e \in NewRef : e <= x /\ H[e].op = o} IN IF B = {} THEN 0 ELSE Max(B)
\* Directory d decides every entry after x as the reference does: it holds the latest Batch of
\* each Op id still inside retention at x+1, and nothing else inside retention then.
DirAgrees(d, x) ==
    \A o \in Ops : LET a == RefLatest(o, x)
                   IN IF a # 0 /\ ~Expired(a, x + 1) THEN d[o] = a
                      ELSE d[o] = 0 \/ Expired(d[o], x + 1)

(***************************************************************************)
(* What the durable state tells a reopen.                                 *)
(***************************************************************************)
AppliedSeq == Len(canon) - (IF pend THEN 1 ELSE 0)
VisibleBatches == {k \in 1..Len(canon) : ~canon[k].gone}
LastVisibleLid == IF VisibleBatches = {} THEN 0 ELSE canon[Max(VisibleBatches)].lid
\* The durable record of applied progress that bounds purge and compaction: the Replication
\* checkpoint, or without one the last Batch the Canonical log still names.
RecoveryLid == IF Checkpoint THEN ckpt.lid ELSE LastVisibleLid
RecoverySeq == IF Checkpoint THEN ckpt.seq ELSE Len(canon)
ClockOf(c) == IF c = "applied" THEN ap ELSE RecoveryLid

MembThrough(m, from, x) ==
    LET ms == {e \in (from + 1)..x : H[e].k = "m"} IN IF ms = {} THEN m ELSE Max(ms)

\* ops::catch_up: the directory past its durable Seq, from the BatchStarts and BatchCommits
\* compaction left; a later Batch of an Op id overwrites an earlier one.
CatchUp(rec, from) ==
    [o \in Ops |-> LET ks == {k \in (from + 1)..Len(canon) :
                                ~canon[k].gone /\ H[canon[k].lid].op = o}
                   IN IF ks = {} THEN rec[o] ELSE canon[Max(ks)].lid]

\* The reopen (design section 9, "On restart"): open the Manifest and its Replication checkpoint;
\* reconcile the whole BatchCommit records after its cut with the retained Replication WAL; take
\* the Applied position from the last of them; rebuild the Membership from the WAL's entries
\* between the cut and that position; finish the directories. It stops serving when the evidence
\* does not establish one prefix: the checkpoint is ahead of the Canonical log (as `reconcile`
\* refuses a Manifest ahead of the log), a Batch after the cut lost its BatchCommit, or the WAL
\* does not hold every entry between the cut and the position.
Recover ==
    LET c == ckpt.lid
        s == ckpt.seq
        E == Len(canon)
        D == CatchUp(dirDur.rec, dirDur.seq)
    IN IF Checkpoint
       THEN LET X == IF E > s /\ LogIdInCommit THEN canon[E].lid ELSE c
            IN [ok |-> /\ s <= E
                       /\ \A k \in (s + 1)..E : ~canon[k].gone
                       /\ walLo <= c
                       /\ X <= walHi \/ X = c,
                X |-> X, M |-> MembThrough(ckpt.memb, c, X), D |-> D]
       \* Without a Replication checkpoint: the last BatchCommit's log id, and the Membership
       \* the retained WAL shows through it.
       ELSE [ok |-> TRUE, X |-> LastVisibleLid,
             M |-> MembThrough(0, walLo, Min(LastVisibleLid, walHi)), D |-> D]

(***************************************************************************)
(* Initial state and steps.                                               *)
(***************************************************************************)
Init ==
    /\ H \in [1..N -> Entries]
    /\ up = TRUE /\ stopped = FALSE /\ crashes = 0
    /\ ap = 0 /\ mb = 0 /\ pend = FALSE /\ dir = NoRecord
    /\ canon = <<>>
    /\ ckpt = [lid |-> 0, seq |-> 0, memb |-> 0]
    /\ walLo = 0 /\ walHi = 0
    /\ dirDur = [rec |-> NoRecord, seq |-> 0]
    /\ reopened = FALSE

\* RaftLogStorage::append and its IOFlushed callback: the next entry is durable in the
\* Replication WAL. The WAL runs at most one entry ahead of the Applied position: an entry
\* further ahead changes nothing a reopen reads.
FlushWal ==
    /\ up /\ walHi < N /\ walHi <= ap
    /\ walHi' = walHi + 1
    /\ UNCHANGED <<H, up, stopped, crashes, ap, mb, pend, dir, canon, ckpt, walLo, dirDur, reopened>>

\* The next entry can be applied: past the purged range, and durable in the Replica's own WAL
\* unless ApplyBeforeFlush.
NextAvailable == up /\ ~pend /\ ap < N /\ ap + 1 > walLo /\ (ApplyBeforeFlush \/ ap + 1 <= walHi)
IsNew(e) == ~(dir[H[e].op] # 0 /\ ~Expired(dir[H[e].op], e))   \* OpDirectory::admit at e's time

\* writer.rs write_group: BatchStart, the mutations restamped from the next Seq, BatchCommit
\* with the entry's Raft log id (bead .1), one sync_data (crash point commit.synced).
SyncBatch ==
    /\ NextAvailable
    /\ H[ap + 1].k = "w" /\ IsNew(ap + 1)
    /\ canon' = Append(canon, [lid |-> ap + 1, gone |-> FALSE])
    /\ pend' = TRUE /\ reopened' = FALSE
    /\ UNCHANGED <<H, up, stopped, crashes, ap, mb, dir, ckpt, walLo, walHi, dirDur>>

\* writer.rs write_group after the sync: ops.stage and pk.stage in one fjall batch, ops.commit
\* (PersistMode::Buffer, crash point commit.recorded); the apply returns and the Applied
\* position advances.
PublishDirectories ==
    /\ up /\ pend
    /\ dir' = [dir EXCEPT ![H[ap + 1].op] = ap + 1]
    /\ ap' = ap + 1 /\ pend' = FALSE
    /\ UNCHANGED <<H, up, stopped, crashes, mb, canon, ckpt, walLo, walHi, dirDur, reopened>>

\* An entry that makes no Batch: a duplicate Op id (admit answers Recorded), a Membership change
\* or a blank entry. Nothing is written; the Applied position advances.
ApplyWithoutBatch ==
    /\ NextAvailable
    /\ ~(H[ap + 1].k = "w" /\ IsNew(ap + 1))
    /\ ap' = ap + 1
    /\ mb' = IF H[ap + 1].k = "m" THEN ap + 1 ELSE mb
    /\ reopened' = FALSE
    /\ UNCHANGED <<H, up, stopped, crashes, pend, dir, canon, ckpt, walLo, walHi, dirDur>>

\* manifest.rs publish_with: a Manifest publication (a seal's, a compaction's swap, an index
\* publication) carries the Replication checkpoint of the Applied position (design: "Publish
\* the checkpoint with a recoverable cut"). It may lag: it is published only now and then.
\* With CkptBeforeSync it may also cover the next Batch before that Batch's Canonical sync.
PublishCheckpoint ==
    /\ up /\ Checkpoint
    /\ \/ ckpt' = [lid |-> ap, seq |-> AppliedSeq, memb |-> mb]
       \/ /\ CkptBeforeSync /\ NextAvailable /\ H[ap + 1].k = "w" /\ IsNew(ap + 1)
          /\ ckpt' = [lid |-> ap + 1, seq |-> AppliedSeq + 1, memb |-> mb]
    /\ ckpt' # ckpt
    /\ UNCHANGED <<H, up, stopped, crashes, ap, mb, pend, dir, canon, walLo, walHi, dirDur,
                   reopened>>

\* OpDirectory::persist, the seal's step 3, sync_visibility: the Engine's journal is synced, so
\* the directories' writes so far are durable, with their applied Seq.
SyncDirectoryJournal ==
    /\ up
    /\ dirDur' = [rec |-> dir, seq |-> AppliedSeq]
    /\ dirDur' # dirDur
    /\ UNCHANGED <<H, up, stopped, crashes, ap, mb, pend, dir, canon, ckpt, walLo, walHi,
                   reopened>>

\* OpDirectory::sweep: deletes the entries past retention at the sweep's clock.
Sweep ==
    /\ up
    /\ \E o \in Ops :
          /\ dir[o] # 0 /\ Expired(dir[o], ClockOf(SweepClock))
          /\ dir' = [dir EXCEPT ![o] = 0]
    /\ UNCHANGED <<H, up, stopped, crashes, ap, mb, pend, canon, ckpt, walLo, walHi, dirDur,
                   reopened>>

\* compaction.rs write_outputs (BatchCommit arm, ~line 1153): a Batch every mutation of which
\* was dropped, and whose Op id is past retention at compaction's clock, loses its BatchStart
\* and BatchCommit; a Pack still covers its Seqs. Inputs lie at or below compaction_horizon, the
\* PK directory's durable runs (here the directories' durable Seq). Whether every mutation was
\* dropped is left free. Design: only what the durable Replication checkpoint covers.
Compact ==
    /\ up
    /\ \E k \in 1..Len(canon) :
          /\ ~canon[k].gone
          /\ k <= dirDur.seq
          /\ CompactBound = "horizon" \/ k <= RecoverySeq
          /\ Expired(canon[k].lid, ClockOf(CompactClock))
          /\ canon' = [canon EXCEPT ![k].gone = TRUE]
    /\ UNCHANGED <<H, up, stopped, crashes, ap, mb, pend, dir, ckpt, walLo, walHi, dirDur,
                   reopened>>

\* RaftLogStorage::purge, which openraft asks for after a Shard snapshot: the Replication WAL
\* through log id p, never past what it holds. Design: only what the durable record of applied
\* progress covers.
Purge ==
    /\ up
    /\ \E p \in (walLo + 1)..Min(walHi, IF PurgeBound = "applied" THEN ap ELSE RecoveryLid) :
          walLo' = p
    /\ UNCHANGED <<H, up, stopped, crashes, ap, mb, pend, dir, canon, ckpt, walHi, dirDur,
                   reopened>>

\* A power cut at any point: what is not durable is lost. With LoseDirectory, derived/ too.
Crash ==
    /\ up /\ crashes < MaxCrashes
    /\ up' = FALSE /\ crashes' = crashes + 1
    /\ \E lose \in IF LoseDirectory THEN BOOLEAN ELSE {FALSE} :
          dirDur' = IF lose THEN [rec |-> NoRecord, seq |-> 0] ELSE dirDur
    /\ ap' = 0 /\ mb' = 0 /\ pend' = FALSE /\ dir' = NoRecord /\ reopened' = FALSE
    /\ UNCHANGED <<H, stopped, canon, ckpt, walLo, walHi>>

\* Shard::open (log/mod.rs open_in: reconcile, then ops::catch_up) and the reconciliation of
\* design section 9; then openraft's startup (storage/helper.rs get_initial_state), which purges
\* the WAL through the applied state when that is past the WAL's end. Entries past the position
\* established are then applied again in order by the steps above, as openraft re-applies
\* committed entries past the applied state the Replica reports.
Reopen ==
    /\ ~up /\ ~stopped
    /\ LET r == Recover
       IN IF r.ok
          THEN /\ up' = TRUE /\ ap' = r.X /\ mb' = r.M /\ dir' = r.D /\ reopened' = TRUE
               /\ walLo' = IF walHi < r.X THEN r.X ELSE walLo
               /\ walHi' = IF walHi < r.X THEN r.X ELSE walHi
               /\ UNCHANGED stopped
          ELSE /\ stopped' = TRUE
               /\ UNCHANGED <<up, ap, mb, dir, reopened, walLo, walHi>>
    /\ UNCHANGED <<H, crashes, pend, canon, ckpt, dirDur>>

Next ==
    \/ FlushWal \/ SyncBatch \/ PublishDirectories \/ ApplyWithoutBatch
    \/ PublishCheckpoint \/ SyncDirectoryJournal \/ Sweep \/ Compact \/ Purge
    \/ Crash \/ Reopen

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties.                                                            *)
(***************************************************************************)
TypeOK ==
    /\ H \in [1..N -> Entries]
    /\ up \in BOOLEAN /\ stopped \in BOOLEAN /\ crashes \in 0..MaxCrashes
    /\ ap \in 0..N /\ mb \in 0..N /\ pend \in BOOLEAN /\ dir \in [Ops -> 0..N]
    /\ canon \in Seq([lid : 1..N, gone : BOOLEAN]) /\ Len(canon) <= N
    /\ ckpt \in [lid : 0..N, seq : 0..N, memb : 0..N]
    /\ walLo \in 0..N /\ walHi \in 0..N /\ walLo <= walHi
    /\ dirDur \in [rec : [Ops -> 0..N], seq : 0..N]
    /\ reopened \in BOOLEAN

\* Property 1, first half. The Canonical log holds Batches of the committed sequence, each once,
\* each at the Seq its first application gave it: no Batch twice, none at a new Seq, none
\* skipped. Checked in every state, the Replica up or down.
OnceAtItsSeq ==
    \A k \in 1..Len(canon) : canon[k].lid \in NewRef /\ RefSeq(canon[k].lid) = k

\* Property 1, second half. A running Replica's Engine is the prefix its Applied position names:
\* its Canonical log holds exactly that prefix's Batches (and the one being applied), and its
\* Operation directory decides every later entry as that prefix does.
EngineAgrees ==
    up => /\ Len(canon) = RefSeq(ap) + (IF pend THEN 1 ELSE 0)
          /\ DirAgrees(dir, ap)

\* Property 2. The Applied position and Membership a running Replica reports are those of the
\* prefix through its Applied position: its Membership and its last Seq.
PositionAgrees ==
    up => mb = RefMemb(ap) /\ AppliedSeq = RefSeq(ap)

\* Property 3. In every state, the durable evidence is enough: a reopen from it now would
\* establish a prefix, with that prefix's Canonical log, Membership and directory decisions.
\* No compaction, purge or sweep removes what it needs.
EvidenceKept ==
    LET r == Recover
    IN /\ r.ok
       /\ Len(canon) = RefSeq(r.X)
       /\ r.M = RefMemb(r.X)
       /\ DirAgrees(r.D, r.X)

\* Property 2, not vacuous: TLC must find this broken. A reopen establishes a position past the
\* last Batch it holds through a duplicate Op id, a Membership change and a blank entry, after
\* a compaction dropped a whole Batch and the Replication WAL was purged.
NoReopenPastEveryKind ==
    ~ /\ up /\ reopened
      /\ \E k \in 1..Len(canon) : canon[k].gone
      /\ walLo > 0
      /\ LET last == IF canon = <<>> THEN 0 ELSE canon[Len(canon)].lid
             after == (last + 1)..ap
         IN /\ \E e \in after : H[e].k = "w"
            /\ \E e \in after : H[e].k = "m"
            /\ \E e \in after : H[e].k = "b"
=============================================================================

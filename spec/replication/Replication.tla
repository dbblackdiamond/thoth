------------------------------ MODULE Replication ------------------------------
(***************************************************************************)
(* The replication protocol of one Shard of a Collection of more than one  *)
(* Replica: clustering design section 9 (docs/design/clustering-design.md), *)
(* INVARIANTS.md CL1-CL13, RT2, RG5. See README.md for what is abstracted.  *)
(*                                                                         *)
(* The Catalog's Raft group is abstract: `cat` is the committed Catalog,    *)
(* one record per version (a version is an index of `cat`), `props` the     *)
(* proposals on their way to the Leader, `replies` its answers. Each Node   *)
(* reads the Catalog at `view[n]`, which lags the committed one.            *)
(*                                                                         *)
(* Time is abstract. A lease, a Catalog window, a lag timeout or being in   *)
(* touch ends whenever the environment says so (an action with no guard   *)
(* but its state), and a wait on one is a guard on the state the timing    *)
(* argument promises at its end: a Catalog window has passed once every    *)
(* other Node has applied the change or its Catalog is current no more     *)
(* (`cur`), as `route::current_window` argues.                              *)
(*                                                                         *)
(* Each `FixN` switch, TRUE in the design, removes the fix of the bug       *)
(* thoth-ng-6xc9.N when FALSE (README.md, Fidelity).                        *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Placed,         \* the Nodes the Shard's Placement names (2 or 3 of the cluster's 3)
    Primary0,       \* its Primary Replica at creation, Primary term 0
    InitISR,        \* its In-sync set at the start
    Writes,         \* the client writes, positive integers
    MinInSync,      \* the Collection's `min_in_sync`
    MaxTerm,        \* the highest Primary term a change of Primary Replica may make
    MaxCrashes,     \* how many crashes a behaviour holds at most
    MaxFaults,      \* how many other faults (a loss, a timeout, a lease run out) at most
    MaxVersion,     \* the longest Catalog explored (a state constraint)
    MaxSteps,       \* the longest behaviour explored (a state constraint)
    Fix68, Fix95, Fix119, Fix125, Fix128, Fix151, Fix161,  \* (Fix173 below)
    AsyncCommit,    \* the commit a target lets through reaches the writer later (`Land`)
    Fix173,         \* NOT this design: the admission checks the commit on its way too (9824e1e8)
    LateProposals,  \* a proposal may commit after its proposer stopped waiting for it
    CountUnknown,   \* NOT the design: a proposed fix (README.md, Findings), see `Members`
    Compaction,     \* Replicas compact their logs (only what decides what ships)
    ReplaceAnytime, \* the Leader may replace a Primary Replica whose Node is up and current
    PlannedStops,   \* a Secondary Replica's Node stopping leaves the set first
    Voters3,        \* the cluster's voters are three: the Nodes placed and, with two, one more
    None, Open      \* model values

VARIABLES
    cat, props, replies,                 \* the Catalog
    up, view, cur, spent,              \* each Node
    role, rterm, outside, log, commit,   \* each Replica, durable (its manifest and log) ...
    sf, getsFrom,                        \* ... the first Seq its log ships, the Seq gets wait for
    pend, acked, sent,                   \* the clients' writes
    held, adm, prop, lft, unsh, pp, parked, \* a Primary Replica's `Followers`, in memory
    landing,                             \* a commit on its way to its writer
    whole,                               \* `Followers::whole_to`
    rc, recd,                            \* the reconcile: the version it read, the one it applied
    chan, asking, agreed, touch,         \* a Secondary Replica's asks (`ship_once`)
    grant, lease,                        \* leases (CL12)
    cutBelow                             \* a cut-back was refused below the committed Seq

vars == <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log, commit,
          sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp, parked, rc, recd,
          chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

-----------------------------------------------------------------------------
(* Helpers *)

Last == cat[Len(cat)]
CV(n) == cat[view[n]]
Range(q) == {q[i] : i \in DOMAIN q}
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max2(a, b) == IF a > b THEN a ELSE b
Min2(a, b) == IF a < b THEN a ELSE b
\* (TLC evaluates each branch of a disjunction in an action: no field of None there.)
Kind(s) == IF chan[s] = None THEN "none" ELSE chan[s].kind
PKind(n) == IF pp[n] = None THEN "none" ELSE pp[n].k
\* A Replica holds the Primary role under a Primary term past t.
Superseded(t) == \E x \in Placed : role[x] = "P" /\ rterm[x] > t
\* Being in touch runs out the timeout past the ask's sending (`ShardHost::in_touch`); an
\* answer under Primary term t once a Primary Replica under a later one holds the role keeps
\* its Replica in touch no longer than that one takes to remove it, unless its Node may lag
\* cut off from the Leader through that removal, as one of five voters may (README.md).
Stale(t) == Voters3 /\ Superseded(t)
NoHeld == [m \in Placed |-> -1]
NoProp == [m \in Placed |-> 0]

\* `ShardRange::secondary_replicas`: the Placement but the Primary Replica and the Node a
\* Move that adds again copies to, at its bootstrap.
Secondaries(c) == {n \in Placed : n # c.prim /\ ~(c.again = n /\ ~c.boot)}

\* The writes a client waits on at Node n that log q commits through Seq k.
AckedIn(n, q, k) == {w \in pend[n] : \E i \in 1..k : q[i] = w}

\* The longest common prefix of a and b (`ship_once`'s record-for-record compare).
Agree(a, b) ==
    LET n == Min2(Len(a), Len(b)) IN
    CHOOSE k \in 0..n : (\A i \in 1..k : a[i] = b[i]) /\ (k = n \/ a[k + 1] # b[k + 1])

\* The first version whose Primary term is t: the change naming its Primary Replica.
FirstAt(t) == Min({i \in 1..Len(cat) : cat[i].term = t})

-----------------------------------------------------------------------------
(* Catalog changes, checked when applied (catalog.rs `Catalog::apply`). *)

\* `Change::InSync`, `Change::RemoveFromInSync`, `Change::AddReplicaAgain`.
Valid(c, ch) ==
    CASE ch.k = "insync" -> /\ ch.v = Len(cat) /\ ch.t = c.term
                            /\ ch.n \in Secondaries(c) /\ ch.n \notin c.isr
      [] ch.k = "remove" -> ch.t = c.term /\ ch.n # c.prim /\ ch.n \in c.isr
      [] ch.k = "again"  -> /\ ch.t = c.term /\ ch.n \notin c.isr
                            /\ ch.n \in Secondaries(c) /\ c.again = None

Effect(c, ch) ==
    CASE ch.k = "insync" -> [c EXCEPT !.isr = @ \cup {ch.n},
                                      !.again = IF @ = ch.n THEN None ELSE @,
                                      !.boot = IF c.again = ch.n THEN FALSE ELSE @]
      [] ch.k = "remove" -> [c EXCEPT !.isr = @ \ {ch.n}]
      [] ch.k = "again"  -> [c EXCEPT !.again = ch.n, !.boot = FALSE]

\* `Change::ReplacePrimaryReplica`: names m, takes the old one out of the set, raises the
\* Primary term, ends an add at its bootstrap (simplified: the Node stays placed).
Replaced(c, m) ==
    [c EXCEPT !.prim = m, !.isr = @ \ {c.prim}, !.term = @ + 1,
              !.again = IF c.again # None /\ ~c.boot THEN None ELSE @,
              !.boot = IF c.again # None /\ ~c.boot THEN FALSE ELSE @]

-----------------------------------------------------------------------------
(* A Primary Replica's commit (replicas.rs). L is its `left`, c its Catalog, a its *)
(* `admitting`, h its `held`.                                                      *)

\* `Followers::waits_on_left`: a member that left the set under this Primary term is
\* waited on until it may serve searches no more: its Node applied the change, or its
\* Catalog is current no more (the window), or it is down.
StillServes(m) == up[m] /\ cur[m] /\ m \in CV(m).isr
WaitLeft(L, c) == {m \in L : m \notin c.isr /\ StillServes(m)}

\* `Coordinator::commits_outside`.
ModeOf(L, c, a) ==
    \/ Cardinality(c.isr) > 1
    \/ a # {}
    \/ WaitLeft(L, c) # {}
    \/ Cardinality(c.isr) < MinInSync

\* `Coordinator::hold_commit_mode`: a Replica its Catalog does not name the Primary Replica
\* under its Primary term never leaves the outside commit (thoth-ng-6xc9.113).
Guarded(L, c, n, a) ==
    IF outside[n] /\ ~(c.prim = n /\ c.term = rterm[n]) THEN TRUE ELSE ModeOf(L, c, a)

\* `Coordinator::commit_target`: -1 for none.
Target(L, c, n, a, h) ==
    IF Cardinality(c.isr) < MinInSync THEN -1
    ELSE LET ms == (c.isr \ {n}) \cup a \cup WaitLeft(L, c) IN
         IF \E m \in ms : h[m] = -1 THEN -1
         ELSE Min({Len(log[n])} \cup {h[m] : m \in ms})

\* The committed Seq once the mode is o and the target t: leaving the outside commit
\* commits every durable Batch (writer.rs `change_role`).
CommitAfter(n, o, t) == IF ~o THEN Len(log[n]) ELSE Max2(commit[n], t)

\* A member the view leaves seen leaving the set under this Primary term (`waits_on_left`).
NoteLeft(n, c0, c1) ==
    IF role[n] = "P" /\ c0.term = c1.term /\ c1.term = rterm[n] /\ c1.prim = n
    THEN (c0.isr \ c1.isr) \ {n} ELSE {}

\* How far behind the Primary Replica p takes member m (`Followers::lag`): one that has not
\* asked since p's Node started is taken to hold the committed Seq.
Lacks(p, m) ==
    LET h == IF held[p][m] = -1 THEN commit[p] ELSE held[p][m] IN h < Len(log[p])

-----------------------------------------------------------------------------
(* Messages: one slot per Secondary Replica, its ask or the answer to it. *)

Ask0(s, p, h) ==
    [kind |-> "ask", to |-> p, from |-> s, held |-> h, ver |-> view[s], term |-> rterm[s],
     frames |-> <<>>, end |-> 0]
Ans0(kind, p, m, frames, end) ==
    [kind |-> kind, to |-> m.from, from |-> p, held |-> m.held, ver |-> 0, term |-> rterm[p],
     frames |-> frames, end |-> end]

\* `Coordinator::ship_replica`: the log from the Seq past what the ask holds, as whole
\* frames, or `LogError::NotShippable` past what compaction left (CL9).
Answer(p, m, k) ==
    LET from == m.held + 1 IN
    IF from < sf[p] THEN Ans0("unship", p, m, <<>>, 0)
    ELSE IF from > Len(log[p]) + 1 THEN Ans0("err", p, m, <<>>, 0)
    ELSE Ans0("ans", p, m, SubSeq(log[p], from, Len(log[p])), k)

\* `Coordinator::ship_replica`: an answer shipping the log whole records this Replica's
\* durable Seq (`Followers::whole_to`); one holding that much keeps up (`heard_from`).
WholeAfter(p, m) == IF Answer(p, m, 0).kind = "ans" THEN Len(log[p]) ELSE whole[p][m.from]

\* `Followers::unshippable` after the answer. Without thoth-ng-6xc9.151's fix a Primary
\* Replica records none: it answered `Internal` for a Seq it compacted as a Secondary Replica.
UnshAfter(p, m) ==
    IF m.held + 1 < sf[p]
    THEN IF Fix151 THEN unsh[p] \cup {m.from} ELSE unsh[p]
    ELSE unsh[p] \ {m.from}

-----------------------------------------------------------------------------
(* Init *)

Init ==
    /\ cat = << [prim |-> Primary0, term |-> 0, isr |-> InitISR, again |-> None, boot |-> FALSE] >>
    /\ props = {} /\ replies = {}
    /\ up = [n \in Placed |-> TRUE]
    /\ view = [n \in Placed |-> 1]
    /\ cur = [n \in Placed |-> TRUE]
    /\ spent = [crash |-> 0, fault |-> 0]
    /\ role = [n \in Placed |-> IF n = Primary0 THEN "P" ELSE "S"]
    /\ rterm = [n \in Placed |-> 0]
    /\ outside = [n \in Placed |-> n # Primary0 \/ Cardinality(InitISR) > 1
                                   \/ Cardinality(InitISR) < MinInSync]
    /\ log = [n \in Placed |-> <<>>]
    /\ commit = [n \in Placed |-> 0]
    /\ sf = [n \in Placed |-> 1]
    /\ getsFrom = [n \in Placed |-> 0]
    /\ pend = [n \in Placed |-> {}]
    /\ acked = {} /\ sent = {}
    /\ held = [n \in Placed |-> NoHeld]
    /\ adm = [n \in Placed |-> {}]
    /\ prop = [n \in Placed |-> NoProp]
    /\ lft = [n \in Placed |-> {}]
    /\ unsh = [n \in Placed |-> {}]
    /\ pp = [n \in Placed |-> None]
    /\ parked = [n \in Placed |-> None]
    /\ rc = [n \in Placed |-> 0]
    /\ recd = [n \in Placed |-> 1]
    /\ chan = [n \in Placed |-> None]
    /\ asking = [n \in Placed |-> FALSE]
    /\ agreed = [n \in Placed |-> -1]
    /\ touch = [n \in Placed |-> None]
    /\ grant = [n \in Placed |-> IF n = Primary0 THEN None ELSE Primary0]
    /\ lease = [n \in Placed |-> IF n = Primary0 THEN Placed \ {n} ELSE {}]
    /\ cutBelow = FALSE
    /\ landing = [n \in Placed |-> 0]
    /\ whole = [n \in Placed |-> NoHeld]

-----------------------------------------------------------------------------
(* Clients *)

\* shard_ops.rs `append` through route.rs (RT1): served only by the Replica its Node's
\* Catalog names the Primary Replica at the Primary term it holds; refused below
\* `min_in_sync` (`in_sync_below_min`). Engine `Shard::append_batch_under`: durable at once,
\* acknowledged once committed (CL6), at once out of the outside commit.
CanWrite(p) ==
    LET c == CV(p) IN
    up[p] /\ role[p] = "P" /\ c.prim = p /\ c.term = rterm[p]
    /\ Cardinality(c.isr) >= MinInSync

ClientWrite(p, w) ==
    /\ CanWrite(p)
    /\ w \notin sent
    /\ sent' = sent \cup {w}
    /\ log' = [log EXCEPT ![p] = Append(@, w)]
    /\ IF outside[p]
         THEN /\ pend' = [pend EXCEPT ![p] = @ \cup {w}]
              /\ UNCHANGED <<commit, acked>>
         ELSE /\ commit' = [commit EXCEPT ![p] = Len(log[p]) + 1]
              /\ acked' = acked \cup {w}
              /\ UNCHANGED pend
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, sf,
                   getsFrom, held, adm, prop, lft, unsh, pp, parked, rc, recd, chan, asking,
                   agreed, touch, grant, lease, cutBelow, landing, whole>>

-----------------------------------------------------------------------------
(* A Secondary Replica asks (replicas.rs `Coordinator::ship_once`). *)

\* It asks the Primary Replica its Catalog names, under its own Primary term, once its
\* reconcile made it a Secondary Replica under the Catalog's; it names the Seq an answer
\* under its Primary term showed it holds alike (`agreed`: the whole of its log, as each
\* answer appends all it ships), else its committed Seq.
Ask(s) ==
    LET c == CV(s)
        h == IF agreed[s] = rterm[s] THEN Len(log[s]) ELSE commit[s]
    IN
    /\ up[s] /\ role[s] = "S" /\ s \in Secondaries(c) /\ rterm[s] >= c.term
    /\ ~asking[s] /\ chan[s] = None
    /\ chan' = [chan EXCEPT ![s] = Ask0(s, c.prim, h)]
    /\ asking' = [asking EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* `ship_once` on an answer: refused `Misrouted` puts it out of touch; an answer under its
\* Primary term is compared record for record past what the ask held, the log cut back where
\* the two part (writer.rs `cut_back`, refused below the committed Seq, CL6), committed
\* through the answer's committed Seq as far as the two agree, and the rest appended
\* (`append_shipped_under`, CL10). An answer shipping nothing puts it in touch (9.4), unless
\* `Stale`.
Receive(s) ==
    LET a == chan[s] IN
    /\ up[s] /\ asking[s] /\ a # None /\ a.kind # "ask"
    /\ asking' = [asking EXCEPT ![s] = FALSE]
    /\ chan' = [chan EXCEPT ![s] = None]
    /\ IF a.kind = "ans" /\ role[s] = "S" /\ a.term = rterm[s] /\ a.held <= Len(log[s])
       THEN LET own == SubSeq(log[s], a.held + 1, Len(log[s]))
                F == a.frames
                same == Agree(own, F)
                through == a.held + same
                cut == same < Len(own)
            IN IF cut /\ through < commit[s]
               THEN /\ cutBelow' = TRUE
                    /\ UNCHANGED <<log, commit, pend, acked, agreed, touch>>
               ELSE LET log1 == SubSeq(log[s], 1, through)
                        log2 == log1 \o SubSeq(F, same + 1, Len(F))
                        k == Max2(commit[s], Min2(a.end, through))
                        pend1 == pend[s] \cap Range(log1)
                        ackd == {w \in pend1 : \E i \in 1..k : log2[i] = w}
                    IN /\ log' = [log EXCEPT ![s] = log2]
                       /\ commit' = [commit EXCEPT ![s] = k]
                       /\ pend' = [pend EXCEPT ![s] = pend1 \ ackd]
                       /\ acked' = acked \cup ackd
                       /\ agreed' = [agreed EXCEPT ![s] = rterm[s]]
                       /\ touch' = [touch EXCEPT ![s] = IF F = <<>> /\ ~Stale(a.term)
                                                          THEN <<a.from, a.term>> ELSE @]
                       /\ UNCHANGED cutBelow
       ELSE /\ touch' = IF a.kind = "mis" THEN [touch EXCEPT ![s] = None] ELSE touch
            /\ UNCHANGED <<log, commit, pend, acked, agreed, cutBelow, landing, whole>>
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, sf,
                   getsFrom, sent, held, adm, prop, lft, unsh, pp, parked, rc, recd, grant,
                   lease, landing, whole>>

\* `ship_once`: the ask's wait (`CALL_WAIT`) runs out, its message lost (`DropMsg`) or held
\* by the Primary Replica (`parked`). (One timing out with its ask or answer still on its way
\* is the same as that message lost, then the wait run out, but for which comes first.)
Timeout(s) ==
    /\ asking[s] /\ chan[s] = None
    /\ asking' = [asking EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, chan, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* A message lost (a fault), or an answer to an ask given up dropped (none): the shard
\* service's call (`Transport::call`) fails or comes back past `CALL_WAIT`.
DropMsg(s) ==
    LET late == Kind(s) \notin {"none", "ask"} /\ ~(up[s] /\ asking[s]) IN
    /\ chan[s] # None
    /\ late \/ spent.fault < MaxFaults
    /\ spent' = IF late THEN spent ELSE [spent EXCEPT !.fault = @ + 1]
    /\ chan' = [chan EXCEPT ![s] = None]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* `ShardHost::in_touch` runs out (`server.replica_lag_timeout` past its ask, its Primary
\* term or Primary Replica unchecked, `hears_primary`): by itself once the Replica it was in
\* touch with answers no more as that Primary Replica, or it asks another; else a fault (its
\* asks lost or late).
TouchEnds(s) ==
    LET q == touch[s][1] IN
    ~up[q] \/ role[q] # "P" \/ rterm[q] # touch[s][2]
    \/ CV(s).prim # q \/ CV(s).term # touch[s][2]
    \/ Superseded(touch[s][2])

LoseTouch(s) ==
    /\ touch[s] # None
    /\ TouchEnds(s) \/ spent.fault < MaxFaults
    /\ spent' = IF TouchEnds(s) THEN spent ELSE [spent EXCEPT !.fault = @ + 1]
    /\ touch' = [touch EXCEPT ![s] = None]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, chan, asking, agreed, grant, lease, cutBelow, landing, whole>>

-----------------------------------------------------------------------------
(* The Primary Replica hears an ask (replicas.rs `Coordinator::heard_from`, `admit`, *)
(* `commit_target`, `ship_replica`).                                                *)

\* What a Primary Replica answers once heard_from is through: its commit through the target,
\* then its log. `deliver` is FALSE when the asker gave up meanwhile. With AsyncCommit, the
\* commit the target lets through goes to the writer (`Shard::commit_through`, after
\* `heard_from` returns) and lands later (`Land`); the answer carries the committed Seq.
Respond(p, s, m, c, L, a1, p1, h1, o1, deliver) ==
    LET t == Target(L, c, p, a1, h1)
        async == AsyncCommit /\ o1 /\ t > commit[p]
        k == IF async THEN commit[p] ELSE CommitAfter(p, o1, t)
    IN
    /\ landing' = IF async THEN [landing EXCEPT ![p] = Max2(@, t)] ELSE landing
    /\ adm' = [adm EXCEPT ![p] = a1]
    /\ prop' = [prop EXCEPT ![p] = p1]
    /\ held' = [held EXCEPT ![p] = h1]
    /\ outside' = [outside EXCEPT ![p] = o1]
    /\ commit' = [commit EXCEPT ![p] = k]
    /\ pend' = [pend EXCEPT ![p] = @ \ AckedIn(p, log[p], k)]
    /\ acked' = acked \cup AckedIn(p, log[p], k)
    /\ unsh' = [unsh EXCEPT ![p] = UnshAfter(p, m)]
    /\ whole' = [whole EXCEPT ![p][s] = WholeAfter(p, m)]
    /\ chan' = IF deliver THEN [chan EXCEPT ![s] = Answer(p, m, k)] ELSE chan

\* An admission holds `changes` through its proposal: no other admission, let go, lapse,
\* mode change or reconcile meanwhile (`pp`, `parked`). A Node has one proposal of its own
\* in flight at a time (a simplification: the code's removals and adds again run beside).
Hear(p, s) ==
    LET m == chan[s]
        c == CV(p)
    IN
    /\ m # None /\ m.kind = "ask" /\ m.to = p /\ up[p]
    /\ IF c.prim # p \/ s \notin Secondaries(c) \/ role[p] # "P" \/ rterm[p] # m.term
       THEN \* Refused `Misrouted` naming its Catalog (or unavailable, not yet the role).
            /\ chan' = [chan EXCEPT ![s] =
                         Ans0(IF c.prim # p \/ s \notin Secondaries(c) \/ role[p] = "P"
                              THEN "mis" ELSE "err", p, m, <<>>, 0)]
            /\ UNCHANGED <<cat, props, replies, outside, commit, pend, acked, held, adm,
                           prop, unsh, pp, parked, landing, whole>>
       ELSE
         LET h1 == [held[p] EXCEPT ![s] = m.held]
             keeps == s \in adm[p] \/ (whole[p][s] # -1 /\ m.held >= whole[p][s])
             may == s \notin c.isr /\ keeps /\ m.ver = view[p]
         IN
         \/ \* `admit`: under the outside commit first, counted in the commit; proposed
            \* once it holds the committed Seq, and with thoth-ng-6xc9.173's fix any commit on
            \* its way to the writer (`Followers::granted`), and grants its lease (CL12), its
            \* Node in contact with the Leader (else it asks again).
            /\ may /\ pp[p] = None
            /\ LET a1 == adm[p] \cup {s}
                   o1 == Guarded(lft[p], c, p, a1)
                   due == IF Fix173 THEN Max2(commit[p], landing[p]) ELSE commit[p]
               IN IF m.held >= due /\ s \in lease[p] /\ cur[p]
                  THEN LET ch == [k |-> "insync", n |-> s, t |-> c.term, v |-> view[p]] IN
                       /\ pp' = [pp EXCEPT ![p] = [k |-> "insync", ch |-> ch]]
                       /\ props' = props \cup {[from |-> p, ch |-> ch]}
                       /\ parked' = [parked EXCEPT ![p] = m]
                       /\ adm' = [adm EXCEPT ![p] = a1]
                       /\ held' = [held EXCEPT ![p] = h1]
                       /\ outside' = [outside EXCEPT ![p] = o1]
                       /\ chan' = [chan EXCEPT ![s] = None]
                       /\ UNCHANGED <<cat, replies, commit, pend, acked, prop, unsh, landing, whole>>
                  ELSE /\ Respond(p, s, m, c, lft[p], a1, prop[p], h1, o1, TRUE)
                       /\ UNCHANGED <<cat, props, replies, pp, parked>>
         \/ \* It may not be admitted, or is in the set already.
            /\ ~may
            /\ IF s \in adm[p]
               THEN \* `Followers::let_go`: not while its InSync of unknown outcome may
                    \* still apply at this version (thoth-ng-6xc9.125).
                    /\ parked[p] = None
                    /\ LET keep == Fix125 /\ prop[p][s] = view[p]
                           a1 == IF keep THEN adm[p] ELSE adm[p] \ {s}
                           p1 == IF keep THEN prop[p] ELSE [prop[p] EXCEPT ![s] = 0]
                       IN Respond(p, s, m, c, lft[p], a1, p1, h1, Guarded(lft[p], c, p, a1), TRUE)
               ELSE Respond(p, s, m, c, lft[p], adm[p], prop[p], h1, outside[p], TRUE)
            /\ UNCHANGED <<cat, props, replies, pp, parked>>
    /\ UNCHANGED <<up, view, cur, spent, role, rterm, log, sf, getsFrom, sent, lft, rc,
                   recd, asking, agreed, touch, grant, lease, cutBelow>>

-----------------------------------------------------------------------------
(* The Catalog: the Leader commits a proposal or loses it; its answer may come too late *)
(* (`GiveUp`). (catalog.rs `CatalogStore::commit`, raft.rs.)                             *)

\* A Leader commits with a majority of the voters: with Voters3, the Nodes placed that are up
\* and hear it, and the third voter when two are placed, up and the Leader then (raft.rs).
\* Each voter that makes it has applied what was committed before (the append it answers
\* carries the Leader's commit; applying it is taken to be at once). Without Voters3, any Node
\* may be cut off and lag, as in a cluster of five voters.
Quorum ==
    \/ ~Voters3
    \/ Cardinality({n \in Placed : up[n] /\ cur[n] /\ view[n] = Len(cat)})
         + 3 - Cardinality(Placed) >= 2

LeaderCommit(pr) ==
    /\ pr \in props /\ Quorum
    /\ LET ok == Valid(Last, pr.ch) IN
       /\ cat' = IF ok THEN Append(cat, Effect(Last, pr.ch)) ELSE cat
       \* Answered to its proposer if it waits for it still (one in a process since crashed
       \* does not).
       /\ replies' = IF up[pr.from] /\ pp[pr.from] # None /\ pp[pr.from].ch = pr.ch
                     THEN replies \cup {[to |-> pr.from, ch |-> pr.ch, ok |-> ok,
                                         ver |-> IF ok THEN Len(cat) + 1 ELSE Len(cat)]}
                     ELSE replies
    /\ props' = props \ {pr}
    /\ UNCHANGED <<up, view, cur, spent, role, rterm, outside, log, commit, sf, getsFrom,
                   pend, acked, sent, held, adm, prop, lft, unsh, pp, parked, rc, recd, chan,
                   asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* A forward lost on its way to the Leader (raft.rs `propose` fails), or the entry lost with
\* a Leader that appended it alone (a fault).
LoseProp(pr) ==
    /\ spent.fault < MaxFaults
    /\ spent' = [spent EXCEPT !.fault = @ + 1]
    /\ pr \in props
    /\ props' = props \ {pr}
    /\ UNCHANGED <<cat, replies, up, view, cur, role, rterm, outside, log, commit,
                   sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp, parked,
                   rc, recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* coordinator/failover.rs `Coordinator::replace_silent` (the Leader, a Node silent past
\* `server.primary_replica_timeout`), `replace_stuck` and `replace_stopping` (the Primary
\* Replica's own Node): one `Change::ReplacePrimaryReplica`, naming a member whose Node is up.
LeaderReplace(m) ==
    /\ Last.term < MaxTerm /\ Quorum
    /\ m \in Last.isr /\ m # Last.prim /\ up[m]
    /\ ReplaceAnytime \/ ~up[Last.prim] \/ ~cur[Last.prim]
    /\ cat' = Append(cat, Replaced(Last, m))
    /\ UNCHANGED <<props, replies, up, view, cur, spent, role, rterm, outside, log, commit,
                   sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp, parked,
                   rc, recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* A Node hears the Leader and applies all it says is committed: its Catalog is current
\* (raft.rs `holds_current`). Between, its view lags; it may hear the Leader after each entry.
SetView(n, v) ==
    /\ view' = [view EXCEPT ![n] = v]
    /\ lft' = [lft EXCEPT ![n] = @ \cup NoteLeft(n, CV(n), cat[v])]

HearLeader(n) ==
    /\ up[n]
    /\ view[n] < Len(cat) \/ ~cur[n]
    /\ SetView(n, Len(cat))
    /\ cur' = [cur EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<cat, props, replies, up, spent, role, rterm, outside, log, commit, sf,
                   getsFrom, pend, acked, sent, held, adm, prop, unsh, pp, parked, rc, recd,
                   chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* A window passes with no word of the Leader: the Catalog is current no more
\* (`route::catalog_current`, raft.rs `holds_current`; a fault).
LoseCur(n) ==
    /\ spent.fault < MaxFaults
    /\ spent' = [spent EXCEPT !.fault = @ + 1]
    /\ cur[n]
    /\ cur' = [cur EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<cat, props, replies, up, view, role, rterm, outside, log, commit,
                   sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp, parked,
                   rc, recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

-----------------------------------------------------------------------------
(* A proposal's outcome reaches its proposer, or it stops waiting (`catalog::WAIT`). *)

\* What the proposer does with the outcome res ("ok", "refused", "unknown"), its Catalog
\* then at version v1 (`CatalogStore::commit` returns once the change is applied there).
Outcome(n, res, v1) ==
    LET q == pp[n]
        ch == q.ch
        s == ch.n
        c1 == cat[v1]
        known == res # "unknown"
        L1 == lft[n] \cup NoteLeft(n, CV(n), c1)
                     \cup (IF q.k = "lapse" /\ res = "ok" THEN {s} ELSE {})
        \* replicas.rs `admit` (Ok and Refused alike let go; unknown records the version,
        \* thoth-ng-6xc9.125) and `lapse` (once its removal is applied, let go).
        a1 == IF q.k \in {"insync", "lapse"} /\ known THEN adm[n] \ {s} ELSE adm[n]
        p1 == IF q.k \in {"insync", "lapse"} /\ known THEN [prop[n] EXCEPT ![s] = 0]
              ELSE IF q.k = "insync" /\ Fix125 THEN [prop[n] EXCEPT ![s] = ch.v]
              ELSE prop[n]
        o1 == IF role[n] = "P" /\ known /\ q.k # "again" THEN Guarded(L1, c1, n, a1) ELSE outside[n]
        m == parked[n]
        deliver == chan[m.from] = None /\ asking[m.from]
    IN
    /\ view' = [view EXCEPT ![n] = v1]
    /\ lft' = [lft EXCEPT ![n] = L1]
    /\ pp' = [pp EXCEPT ![n] = None]
    /\ unsh' = IF q.k = "again" /\ res = "ok" THEN [unsh EXCEPT ![n] = @ \ {s}] ELSE unsh
    /\ IF q.k = "insync"
       THEN \* heard_from goes on: the commit, then the answer to the ask held meanwhile.
            /\ parked' = [parked EXCEPT ![n] = None]
            /\ LET k == CommitAfter(n, o1, Target(L1, c1, n, a1, held[n])) IN
               /\ adm' = [adm EXCEPT ![n] = a1]
               /\ prop' = [prop EXCEPT ![n] = p1]
               /\ outside' = [outside EXCEPT ![n] = o1]
               /\ commit' = [commit EXCEPT ![n] = k]
               /\ pend' = [pend EXCEPT ![n] = @ \ AckedIn(n, log[n], k)]
               /\ acked' = acked \cup AckedIn(n, log[n], k)
               /\ chan' = IF deliver THEN [chan EXCEPT ![m.from] = Answer(n, m, k)] ELSE chan
               /\ whole' = IF deliver THEN [whole EXCEPT ![n][m.from] = WholeAfter(n, m)]
                          ELSE whole
       ELSE LET k == CommitAfter(n, o1, -1) IN
            /\ adm' = [adm EXCEPT ![n] = a1]
            /\ prop' = [prop EXCEPT ![n] = p1]
            /\ outside' = [outside EXCEPT ![n] = o1]
            /\ commit' = [commit EXCEPT ![n] = k]
            /\ pend' = [pend EXCEPT ![n] = @ \ AckedIn(n, log[n], k)]
            /\ acked' = acked \cup AckedIn(n, log[n], k)
            /\ UNCHANGED <<parked, chan, whole>>

\* `CatalogStore::commit` returns: the change applied here (Ok), or refused when applied.
Learn(r) ==
    /\ r \in replies
    /\ LET n == r.to IN
       /\ up[n] /\ pp[n] # None /\ pp[n].ch = r.ch
       /\ Outcome(n, IF r.ok THEN "ok" ELSE "refused", Max2(view[n], r.ver))
    /\ replies' = replies \ {r}
    /\ UNCHANGED <<cat, props, up, cur, spent, role, rterm, log, sf, getsFrom, sent, held,
                   rc, recd, asking, agreed, touch, grant, lease, cutBelow, landing>>

\* Its wait over (`catalog::WAIT`, a Leader lost or a deadline), the outcome unknown; an
\* answer still on its way is lost. Unless LateProposals, only once the proposal is no
\* longer on its way to the Leader (committed with its answer late or lost, or lost).
GiveUp(n) ==
    /\ up[n] /\ pp[n] # None
    /\ LateProposals \/ [from |-> n, ch |-> pp[n].ch] \notin props
    /\ Outcome(n, "unknown", view[n])
    /\ replies' = {r \in replies : ~(r.to = n /\ r.ch = pp[n].ch)}
    /\ UNCHANGED <<cat, props, up, cur, spent, role, rterm, log, sf, getsFrom, sent, held,
                   rc, recd, asking, agreed, touch, grant, lease, cutBelow, landing>>

-----------------------------------------------------------------------------
(* The Primary Replica's lag look (replicas.rs `Coordinator::look_at_lag`). *)

\* A proposal is forwarded to the Leader (raft.rs `propose`): only by a Node that hears it.
Propose(n, k, ch) ==
    /\ cur[n]
    /\ pp' = [pp EXCEPT ![n] = [k |-> k, ch |-> ch]]
    /\ props' = props \cup {[from |-> n, ch |-> ch]}

LooksAsPrimary(p) == up[p] /\ role[p] = "P" /\ CV(p).prim = p /\ pp[p] = None

\* `remove_lagging`: a member that lags past the timeout, or whose lease has been out that
\* long (silent), is removed under the Replica's Primary term (CL3). Lagging past the timeout
\* since the oldest Seq it lacks became durable, it is in touch with this Replica no more:
\* its touch ends the timeout past an ask sent before (`ShardHost::in_touch`).
InTouchWith(m, p) == touch[m] # None /\ touch[m][1] = p /\ touch[m][2] = rterm[p]

\* Neither removal comes sooner than the timeout past p's promotion or open (`silent_for`,
\* `Followers::lag`), by when m's touch with a Primary Replica before p has run out: m asked
\* it last before p's promotion, its Node having applied the change naming p or being cut
\* off from the Leader (the window), and it is back in the Leader's quorum by the removal
\* (with three voters, the third is the Replica deposed). With Voters3 only (README.md).
NotInTouchElsewhere(m, p) == ~Voters3 \/ touch[m] = None \/ InTouchWith(m, p)

RemoveLagging(p, m) ==
    LET c == CV(p) IN
    /\ LooksAsPrimary(p)
    /\ m \in c.isr \ {p} /\ m \notin adm[p]
    /\ (Lacks(p, m) /\ ~InTouchWith(m, p)) \/ m \notin lease[p]
    /\ NotInTouchElsewhere(m, p)
    /\ Propose(p, "lag", [k |-> "remove", n |-> m, t |-> rterm[p]])
    /\ whole' = [whole EXCEPT ![p][m] = -1]
    /\ UNCHANGED <<cat, replies, up, view, cur, spent, role, rterm, outside, log, commit,
                   sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, parked, rc,
                   recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing>>

\* `lapse`: a Replica being admitted that lags, or was counted at the start
\* (`Coordinator::reopened`) and has not asked since, is admitted no longer; if its InSync
\* of unknown outcome may still apply, its removal is proposed first (thoth-ng-6xc9.125).
Lapse(p, m) ==
    LET c == CV(p) IN
    /\ LooksAsPrimary(p)
    /\ m \in adm[p]
    /\ Lacks(p, m) \/ (prop[p][m] # 0 /\ held[p][m] = -1)
    /\ IF Fix125 /\ prop[p][m] = view[p]
       THEN /\ Propose(p, "lapse", [k |-> "remove", n |-> m, t |-> c.term])
            /\ UNCHANGED <<outside, commit, pend, acked, adm, prop>>
       ELSE LET a1 == adm[p] \ {m}
                o1 == Guarded(lft[p], c, p, a1)
                k == CommitAfter(p, o1, -1)
            IN /\ adm' = [adm EXCEPT ![p] = a1]
               /\ prop' = [prop EXCEPT ![p][m] = 0]
               /\ outside' = [outside EXCEPT ![p] = o1]
               /\ commit' = [commit EXCEPT ![p] = k]
               /\ pend' = [pend EXCEPT ![p] = @ \ AckedIn(p, log[p], k)]
               /\ acked' = acked \cup AckedIn(p, log[p], k)
               /\ UNCHANGED <<props, pp>>
    /\ whole' = [whole EXCEPT ![p][m] = -1]
    /\ UNCHANGED <<cat, replies, up, view, cur, spent, role, rterm, log, sf, getsFrom, sent,
                   held, lft, unsh, parked, rc, recd, chan, asking, agreed, touch, grant,
                   lease, cutBelow, landing>>

\* `add_again`: a Replica outside the set that asked for a Seq the log no longer ships is
\* added again in place, copied anew (`Change::AddReplicaAgain`, thoth-ng-6xc9.20); proposed
\* only if its own Catalog takes it (`catalog.clone().apply`).
AddAgain(p, m) ==
    LET c == CV(p)
        ch == [k |-> "again", n |-> m, t |-> rterm[p]]
    IN
    /\ LooksAsPrimary(p)
    /\ m \in unsh[p] /\ Valid(c, ch)
    /\ Propose(p, "again", ch)
    /\ UNCHANGED <<cat, replies, up, view, cur, spent, role, rterm, outside, log, commit,
                   sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, parked, rc,
                   recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* replicas.rs `leave_stopping` (thoth-ng-6xc9.90): a Secondary Replica of a Node stopping, in
\* a set holding more than `min_in_sync` members, proposes its own removal under its Catalog's
\* Primary term; the Node then stops (`Crash`). Its word to the Primary Replica (`tell_left`,
\* `left_by`) only shortens the CL13 wait, which ends here once its Node applied the removal.
LeaveStopping(s) ==
    LET c == CV(s) IN
    /\ PlannedStops /\ up[s] /\ role[s] = "S" /\ pp[s] = None
    /\ s \in c.isr /\ Cardinality(c.isr) > MinInSync
    /\ Propose(s, "leave", [k |-> "remove", n |-> s, t |-> c.term])
    /\ UNCHANGED <<cat, replies, up, view, cur, spent, role, rterm, outside, log, commit,
                   sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, parked, rc,
                   recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* `settle`: the commit mode set again where it differs from what the Catalog and the
\* waits say, under `changes` (`set_commit_mode`, `hold_commit_mode`).
SetMode(p) ==
    LET o == Guarded(lft[p], CV(p), p, adm[p])
        k == CommitAfter(p, o, -1)
    IN
    /\ up[p] /\ role[p] = "P" /\ outside[p] # o /\ pp[p] = None
    /\ outside' = [outside EXCEPT ![p] = o]
    /\ commit' = [commit EXCEPT ![p] = k]
    /\ pend' = [pend EXCEPT ![p] = @ \ AckedIn(p, log[p], k)]
    /\ acked' = acked \cup AckedIn(p, log[p], k)
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, log, sf,
                   getsFrom, sent, held, adm, prop, lft, unsh, pp, parked, rc, recd, chan,
                   asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* engine writer (`Message::Commit`, `Shard::commit_through`): the commit a target let through
\* reaches the writer, which commits through it, and the writes there are acknowledged.
Land(p) ==
    /\ AsyncCommit /\ up[p] /\ role[p] = "P" /\ landing[p] > commit[p]
    /\ commit' = [commit EXCEPT ![p] = landing[p]]
    /\ pend' = [pend EXCEPT ![p] = @ \ AckedIn(p, log[p], landing[p])]
    /\ acked' = acked \cup AckedIn(p, log[p], landing[p])
    /\ landing' = [landing EXCEPT ![p] = 0]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log, sf,
                   getsFrom, sent, held, adm, prop, lft, unsh, pp, parked, rc, recd, chan,
                   asking, agreed, touch, grant, lease, cutBelow, whole>>

-----------------------------------------------------------------------------
(* The reconcile (coordinator.rs `reconcile_placed`, moves.rs `Coordinator::hold_move`). *)
(* It reads the Catalog, then sets each Replica's role, Primary term and commit mode from *)
(* that read, under `changes` (thoth-ng-6xc9.119): one step, as no admission, lapse or     *)
(* mode change runs between. Without that fix, two, and anything runs between.             *)

ReconRead(n) ==
    /\ ~Fix119 /\ up[n] /\ rc[n] = 0 /\ view[n] # recd[n]
    /\ rc' = [rc EXCEPT ![n] = view[n]]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* `hold_move` on the Catalog read: the Primary Replica it names takes the commit mode
\* `commits_outside` says from that read; one it names a Secondary Replica under a later
\* Primary term is demoted (`change_role`, its appends held still); a Secondary Replica
\* takes the Catalog's Primary term. A Secondary Replica it names the Primary Replica is
\* left to `Promote`. `admitted_no_longer` lets go of Replicas placed no more.
ReconBody(n, c) ==
    LET a1 == adm[n] \cap Secondaries(c)
        named == c.prim = n /\ role[n] = "P" /\ c.term = rterm[n]
        demote == n \in Secondaries(c) /\ role[n] = "P"
        follow == n \in Secondaries(c) /\ role[n] = "S" /\ c.term > rterm[n]
        o1 == IF named THEN ModeOf(lft[n], c, a1) ELSE outside[n]
        k == CommitAfter(n, o1, -1)
    IN
    IF demote
       THEN /\ role' = [role EXCEPT ![n] = "S"]
            /\ rterm' = [rterm EXCEPT ![n] = Max2(c.term, @)]
            /\ outside' = [outside EXCEPT ![n] = TRUE]
            /\ held' = [held EXCEPT ![n] = NoHeld]
            /\ adm' = [adm EXCEPT ![n] = {}]
            /\ prop' = [prop EXCEPT ![n] = NoProp]
            /\ lft' = [lft EXCEPT ![n] = {}]
            /\ unsh' = [unsh EXCEPT ![n] = {}]
            /\ lease' = [lease EXCEPT ![n] = {}]
            /\ landing' = [landing EXCEPT ![n] = 0]
            /\ whole' = [whole EXCEPT ![n] = NoHeld]
            /\ UNCHANGED <<commit, pend, acked>>
       ELSE /\ rterm' = IF follow THEN [rterm EXCEPT ![n] = c.term] ELSE rterm
            /\ adm' = [adm EXCEPT ![n] = a1]
            /\ outside' = [outside EXCEPT ![n] = o1]
            /\ commit' = [commit EXCEPT ![n] = k]
            /\ pend' = [pend EXCEPT ![n] = @ \ AckedIn(n, log[n], k)]
            /\ acked' = acked \cup AckedIn(n, log[n], k)
            /\ UNCHANGED <<role, held, prop, lft, unsh, lease, landing, whole>>

ReconApply(n) ==
    /\ ~Fix119 /\ up[n] /\ rc[n] # 0
    /\ rc' = [rc EXCEPT ![n] = 0]
    /\ recd' = [recd EXCEPT ![n] = rc[n]]
    /\ ReconBody(n, cat[rc[n]])
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, log, sf, getsFrom, sent, pp,
                   parked, chan, asking, agreed, touch, grant, cutBelow>>

\* Under `changes`: never across an admission or a lapse in flight. Taken when it changes
\* something (the reconcile after each Catalog change that changes nothing is no step).
Reconcile(n) ==
    /\ Fix119 /\ up[n] /\ PKind(n) \notin {"insync", "lapse"}
    /\ ReconBody(n, CV(n))
    /\ <<role', rterm', outside', adm'>> # <<role, rterm, outside, adm>>
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, log, sf, getsFrom, sent, pp,
                   parked, rc, recd, chan, asking, agreed, touch, grant, cutBelow>>

\* A window has passed since the change at version e: each other Node has applied it, or
\* its Catalog is current no more (`route::current_window`).
WindowPassed(n, e) == \A m \in Placed \ {n} : ~up[m] \/ ~cur[m] \/ view[m] >= e

\* moves.rs `change_role` then `promote`: a Secondary Replica named the Primary Replica
\* waits out the lease it granted (CL12, `Shard::wait_out_lease`) and a Catalog window past
\* the change (thoth-ng-6xc9.95), then takes the role, appending its Primary term marker
\* (engine `Shard::set_replica`), its `Followers` forgotten (CL2), answering gets only once
\* the marker commits (`ShardHost::gets_from`).
Promote(n) ==
    LET c == CV(n)
        o == ModeOf({}, c, {})
        log1 == Append(log[n], -c.term)
        k == IF o THEN commit[n] ELSE Len(log1)
    IN
    /\ up[n] /\ role[n] = "S" /\ c.prim = n /\ c.term > rterm[n]
    /\ grant[n] = None
    /\ Fix95 => WindowPassed(n, FirstAt(c.term))
    /\ role' = [role EXCEPT ![n] = "P"]
    /\ rterm' = [rterm EXCEPT ![n] = c.term]
    /\ log' = [log EXCEPT ![n] = log1]
    /\ outside' = [outside EXCEPT ![n] = o]
    /\ commit' = [commit EXCEPT ![n] = k]
    /\ pend' = [pend EXCEPT ![n] = @ \ AckedIn(n, log1, k)]
    /\ acked' = acked \cup AckedIn(n, log1, k)
    /\ getsFrom' = [getsFrom EXCEPT ![n] = Len(log1)]
    /\ held' = [held EXCEPT ![n] = NoHeld]
    /\ adm' = [adm EXCEPT ![n] = {}]
    /\ prop' = [prop EXCEPT ![n] = NoProp]
    /\ lft' = [lft EXCEPT ![n] = {}]
    /\ unsh' = [unsh EXCEPT ![n] = {}]
    /\ lease' = [lease EXCEPT ![n] = {}]
    /\ touch' = [touch EXCEPT ![n] = None]
    /\ agreed' = [agreed EXCEPT ![n] = -1]
    /\ landing' = [landing EXCEPT ![n] = 0]
    /\ whole' = [whole EXCEPT ![n] = NoHeld]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, sf, sent, pp, parked, rc,
                   recd, chan, asking, grant, cutBelow>>

-----------------------------------------------------------------------------
(* Leases (coordinator/leases.rs, engine log/lease.rs). grant[s]: the Primary Replica a  *)
(* Secondary Replica last granted one to, whose wait it has not waited out (Open: the    *)
(* one a Replica counts granted at its open). lease[p]: the members p holds one from.   *)

Promoting(s) == CV(s).prim = s /\ CV(s).term > rterm[s]

\* `send_heartbeats` / `heartbeat_from`: renewed for a Replica holding the Primary role.
Grant(s) ==
    LET p == CV(s).prim IN
    /\ up[s] /\ role[s] = "S" /\ s \in Secondaries(CV(s)) /\ ~Promoting(s)
    /\ p # s /\ up[p] /\ role[p] = "P"
    /\ grant[s] # p \/ s \notin lease[p]
    /\ grant' = [grant EXCEPT ![s] = p]
    /\ lease' = [lease EXCEPT ![p] = @ \cup {s}]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, chan, asking, agreed, touch, cutBelow, landing, whole>>

\* The Primary Replica's lease runs out first (its stamp is read before the grant): by itself
\* once the Secondary Replica renews it no more, else a fault (heartbeats lost or late).
ExpireP(p, s) ==
    LET free == grant[s] # p \/ ~up[s] \/ Promoting(s) IN
    /\ s \in lease[p]
    /\ free \/ spent.fault < MaxFaults
    /\ spent' = IF free THEN spent ELSE [spent EXCEPT !.fault = @ + 1]
    /\ lease' = [lease EXCEPT ![p] = @ \ {s}]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, chan, asking, agreed, touch, grant, cutBelow, landing, whole>>

\* engine `Shard::wait_out_lease`: the last grant waited out (its length and the drift bound).
ExpireS(s) ==
    /\ grant[s] # None
    /\ \A p \in Placed : s \notin lease[p]
    /\ grant' = [grant EXCEPT ![s] = None]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log,
                   commit, sf, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, chan, asking, agreed, touch, lease, cutBelow, landing, whole>>

-----------------------------------------------------------------------------
(* Crashes: a Node loses what it holds in memory and keeps its files (its manifest, log  *)
(* and `raft-committed`): a process killed, or a stop (`Coordinator::stop` lets go first, *)
(* `LeaveStopping`).                                                                     *)

Crash(n) ==
    /\ up[n] /\ spent.crash < MaxCrashes
    /\ spent' = [spent EXCEPT !.crash = @ + 1]
    /\ up' = [up EXCEPT ![n] = FALSE]
    /\ cur' = [cur EXCEPT ![n] = FALSE]
    /\ pend' = [pend EXCEPT ![n] = {}]
    /\ held' = [held EXCEPT ![n] = NoHeld]
    /\ adm' = [adm EXCEPT ![n] = {}]
    /\ prop' = [prop EXCEPT ![n] = NoProp]
    /\ lft' = [lft EXCEPT ![n] = {}]
    /\ unsh' = [unsh EXCEPT ![n] = {}]
    /\ pp' = [pp EXCEPT ![n] = None]
    /\ parked' = [parked EXCEPT ![n] = None]
    /\ rc' = [rc EXCEPT ![n] = 0]
    /\ recd' = IF Fix119 THEN recd ELSE [recd EXCEPT ![n] = 0]
    /\ chan' = [chan EXCEPT ![n] = None]
    /\ asking' = [asking EXCEPT ![n] = FALSE]
    /\ agreed' = [agreed EXCEPT ![n] = -1]
    /\ touch' = [touch EXCEPT ![n] = None]
    /\ lease' = [lease EXCEPT ![n] = {}]
    /\ replies' = {r \in replies : r.to # n}
    /\ landing' = [landing EXCEPT ![n] = 0]
    /\ whole' = [whole EXCEPT ![n] = NoHeld]
    /\ UNCHANGED <<cat, props, view, role, rterm, outside, log, commit, sf, getsFrom, acked,
                   sent, grant, cutBelow>>

\* The start: RG5 (thoth-ng-6xc9.68) starts it on the Catalog it read, else on any older
\* one. The Replica reopens as its manifest says; under the outside commit a Primary Replica
\* answers gets only once it commits what it held (`ShardHost::gets_from`) and, with
\* thoth-ng-6xc9.128's fix, counts each Secondary Replica outside the set as an admission
\* of unknown outcome (`Coordinator::reopened`); out of it, it commits what it holds. A
\* restart counts a lease granted at the open (CL12).
\* A proposal on its way to the Leader as its Node crashed reached it, or never will, by the
\* restart: a forward's transit is shorter than a restart, and a Leader that appended it orders
\* it before any later change (Raft). LateProposals lifts this as it lifts the wait's bound.
Restart(n) ==
    /\ ~up[n]
    /\ LateProposals \/ \A pr \in props : pr.from # n
    /\ \E v \in (IF Fix68 THEN {view[n]} ELSE 1..view[n]) :
         LET c == cat[v]
             counted == {m \in Secondaries(c) : m \notin c.isr}
             reopens == role[n] = "P" /\ outside[n] /\ Fix128 /\ c.prim = n
         IN
         /\ view' = [view EXCEPT ![n] = v]
         /\ adm' = IF reopens THEN [adm EXCEPT ![n] = counted] ELSE adm
         /\ prop' = IF reopens
                    THEN [prop EXCEPT ![n] = [m \in Placed |-> IF m \in counted THEN v ELSE 0]]
                    ELSE prop
    /\ up' = [up EXCEPT ![n] = TRUE]
    /\ grant' = [grant EXCEPT ![n] = Open]
    /\ getsFrom' = [getsFrom EXCEPT ![n] = IF role[n] = "P" /\ outside[n] THEN Len(log[n]) ELSE 0]
    /\ commit' = [commit EXCEPT ![n] = IF outside[n] THEN @ ELSE Len(log[n])]
    /\ UNCHANGED <<cat, props, replies, cur, spent, role, rterm, outside, log, sf, pend,
                   acked, sent, held, lft, unsh, pp, parked, rc, recd, chan, asking, agreed,
                   touch, lease, cutBelow, landing, whole>>

-----------------------------------------------------------------------------
(* Compaction and the copy anew (engine `Shard::ship_frames`, `follow_retention_pin`;    *)
(* replicas.rs `add_again`; moves.rs, bootstrap.rs).                                     *)

\* A Primary Replica compacts no further than the pins it holds for its Secondary Replicas
\* (`replica-{node}`, at what each last said it holds), nor during a copy anew; a Secondary
\* Replica holds no pin. Neither compacts past its committed Seq.
Compact(n) ==
    LET c == CV(n)
        bound == IF role[n] = "P"
                 THEN IF c.again # None \/ \E m \in Secondaries(c) : held[n][m] = -1
                      THEN sf[n]
                      ELSE Min({commit[n] + 1} \cup {held[n][m] + 1 : m \in Secondaries(c)})
                 ELSE commit[n] + 1
    IN
    /\ Compaction /\ up[n] /\ sf[n] < bound
    /\ sf' = [sf EXCEPT ![n] = bound]
    /\ UNCHANGED <<cat, props, replies, up, view, cur, spent, role, rterm, outside, log,
                   commit, getsFrom, pend, acked, sent, held, adm, prop, lft, unsh, pp,
                   parked, rc, recd, chan, asking, agreed, touch, grant, lease, cutBelow, landing, whole>>

\* The Node added again in place removes its Replica, copies the Primary Replica's committed
\* files, and records the copy (`MoveCleared`, `MoveBootstrapped`, one step here): from then
\* it is a Secondary Replica catching up.
CopyAnew(m) ==
    LET c == CV(m)
        p == c.prim
    IN
    /\ up[m] /\ c.again = m /\ ~c.boot /\ Last.again = m /\ ~Last.boot /\ Quorum
    /\ up[p] /\ role[p] = "P"
    /\ log' = [log EXCEPT ![m] = SubSeq(log[p], 1, commit[p])]
    /\ commit' = [commit EXCEPT ![m] = commit[p]]
    /\ sf' = [sf EXCEPT ![m] = commit[p] + 1]
    /\ role' = [role EXCEPT ![m] = "S"]
    /\ rterm' = [rterm EXCEPT ![m] = rterm[p]]
    /\ outside' = [outside EXCEPT ![m] = TRUE]
    /\ pend' = [pend EXCEPT ![m] = {}]
    /\ agreed' = [agreed EXCEPT ![m] = -1]
    /\ touch' = [touch EXCEPT ![m] = None]
    /\ cat' = Append(cat, [Last EXCEPT !.boot = TRUE])
    /\ view' = [view EXCEPT ![m] = Len(cat) + 1]
    /\ UNCHANGED <<props, replies, up, cur, spent, getsFrom, acked, sent, held, adm, prop,
                   lft, unsh, pp, parked, rc, recd, chan, asking, grant, lease, cutBelow, landing, whole>>

-----------------------------------------------------------------------------

Next ==
    \/ \E p \in Placed, w \in Writes : ClientWrite(p, w)
    \/ \E s \in Placed : \/ Ask(s) \/ Receive(s) \/ Timeout(s) \/ DropMsg(s) \/ LoseTouch(s)
                         \/ Grant(s) \/ ExpireS(s) \/ CopyAnew(s)
    \/ \E p, s \in Placed : \/ Hear(p, s) \/ ExpireP(p, s) \/ RemoveLagging(p, s)
                            \/ Lapse(p, s) \/ AddAgain(p, s) \/ LeaveStopping(s)
    \/ \E n \in Placed : \/ Promote(n) \/ ReconRead(n) \/ ReconApply(n) \/ Reconcile(n) \/ SetMode(n)
                         \/ Crash(n) \/ Restart(n) \/ HearLeader(n)
                         \/ LoseCur(n) \/ GiveUp(n) \/ Compact(n) \/ Land(n)
    \/ \E pr \in props : LeaderCommit(pr) \/ LoseProp(pr)
    \/ \E r \in replies : Learn(r)
    \/ \E m \in Placed : LeaderReplace(m)

Spec == Init /\ [][Next]_vars

\* For the liveness models: each step of the protocol is taken while it stays enabled; no
\* fault is ever forced (they are bounded by MaxFaults and MaxCrashes, so they end).
DropLate(s) == Kind(s) \notin {"none", "ask"} /\ ~(up[s] /\ asking[s]) /\ DropMsg(s)
ExpireFree(p, s) == (grant[s] # p \/ ~up[s] \/ Promoting(s)) /\ ExpireP(p, s)
TouchFree(s) == touch[s] # None /\ TouchEnds(s) /\ LoseTouch(s)
Fairness ==
    /\ \A s \in Placed : /\ WF_vars(Ask(s)) /\ WF_vars(Receive(s)) /\ WF_vars(Timeout(s))
                         /\ WF_vars(DropLate(s)) /\ WF_vars(TouchFree(s)) /\ WF_vars(Grant(s))
                         /\ WF_vars(ExpireS(s)) /\ WF_vars(CopyAnew(s))
    /\ \A p, s \in Placed : /\ WF_vars(Hear(p, s)) /\ WF_vars(ExpireFree(p, s))
                            /\ WF_vars(Lapse(p, s)) /\ WF_vars(AddAgain(p, s))
                            /\ WF_vars(RemoveLagging(p, s))
    /\ \A n \in Placed : /\ WF_vars(Promote(n)) /\ WF_vars(Reconcile(n)) /\ WF_vars(SetMode(n))
                         /\ WF_vars(Restart(n)) /\ WF_vars(HearLeader(n)) /\ WF_vars(GiveUp(n))
                         /\ WF_vars(Compact(n)) /\ WF_vars(Land(n))
    /\ WF_vars(\E pr \in props : LeaderCommit(pr))
    \* Strong: a Leader's answer is lost (its proposer giving up first) only finitely often.
    /\ SF_vars(\E r \in replies : Learn(r))
LiveSpec == Spec /\ Fairness

\* The Catalog's bound reached, a behaviour is judged no further (TLC stops it there).
Ended == Len(cat) >= MaxVersion

\* Liveness, thoth-ng-6xc9.151: once the faults are over, every Replica is back in the set.
AllBack == []<>(Last.isr = Placed \/ Ended)

\* Liveness: with the Leader reachable and the Replicas up, a write sent is committed (and so
\* acknowledged, or to a retry if its client lost its wait to a crash), or lost
\* unacknowledged (cut from every log, as an append to a Primary Replica deposed).
WriteDone == \A w \in Writes :
    (w \in sent) ~> \/ w \in acked \/ Ended
                    \/ \E n \in Placed : \E i \in 1..commit[n] : log[n][i] = w
                    \/ \A n \in Placed : w \notin Range(log[n])

\* (TLCGet("level") is the level of the state whose successors are made: a behaviour runs
\* MaxSteps steps at most.)
StateBound == Len(cat) <= MaxVersion /\ TLCGet("level") <= MaxSteps

\* The Nodes but the first Primary Replica's are alike when InitISR treats them alike.
Sym == Permutations(Placed \ {Primary0})

\* `fix151`'s scenario (an ACTION_CONSTRAINT): it only removes behaviours, so a counterexample
\* found under it is one of the spec's. Until the Secondary Replica (Sec0) is the Primary
\* Replica named in Primary0's place, the Replica outside the set (Out0) is idle, only
\* Primary0's Node crashes and only once Sec0 compacted, and Primary0 does not compact. Then
\* anything goes. Unsteered, the counterexample lies past what TLC explores in hours.
Sec0 == CHOOSE n \in InitISR : n # Primary0
Out0 == CHOOSE n \in Placed : n \notin InitISR
Steer151 ==
    \/ role[Sec0] = "P"
    \/ /\ chan'[Out0] = chan[Out0] /\ asking'[Out0] = asking[Out0]
       /\ \A n \in Placed \ {Primary0} : up'[n] = up[n]
       /\ up[Primary0] /\ ~up'[Primary0] => sf[Sec0] > 1
       /\ sf'[Primary0] = sf[Primary0]

-----------------------------------------------------------------------------
(* Invariants *)

Committed(n, w) == \E i \in 1..commit[n] : log[n][i] = w

\* CL1: at most one Replica holds the Primary role under a Primary term.
OnePrimaryPerTerm ==
    \A a, b \in Placed : (role[a] = "P" /\ role[b] = "P" /\ rterm[a] = rterm[b]) => a = b

\* CL2, CL4: an acknowledged write is in the log of every member of the committed Catalog's
\* In-sync set, from which every later Primary Replica comes.
AckedOnInSync ==
    \A w \in acked : \A m \in Last.isr : w \in Range(log[m])

\* CL2, CL6: the Primary Replica the committed Catalog names, once it holds the role, has
\* committed nothing a member of its In-sync set lacks, Seq for Seq.
CommitHeldByInSync ==
    LET p == Last.prim IN
    (role[p] = "P" /\ rterm[p] = Last.term) =>
        \A m \in Last.isr : /\ commit[p] <= Len(log[m])
                            /\ SubSeq(log[m], 1, commit[p]) = SubSeq(log[p], 1, commit[p])

\* CL6, CL10: no two Replicas commit different records at one Seq.
CommittedAgree ==
    \A a, b \in Placed : \A i \in 1..Min2(commit[a], commit[b]) : log[a][i] = log[b][i]

\* CL6: nothing committed is ever cut (thoth-ng-6xc9.174: derived state is built from the
\* committed prefix, so a cut below it would leave searches a write the log lost).
NoCutBelowCommit == ~cutBelow /\ \A n \in Placed : commit[n] <= Len(log[n])

\* CL10, CL11: what a Secondary Replica holds alike with its Primary Replica is that one's.
CaughtUpPrefix ==
    \A s \in Placed : \A p \in Placed :
        (role[s] = "S" /\ agreed[s] = rterm[s] /\ role[p] = "P" /\ rterm[p] = agreed[s])
        => /\ Len(log[s]) <= Len(log[p])
           /\ log[s] = SubSeq(log[p], 1, Len(log[s]))

\* The other members a Primary Replica counts for its searches and gets: its Catalog's set
\* and, with CountUnknown, each Replica whose Change::InSync it proposed and has not learnt
\* the outcome of, which the committed Catalog may list (`Followers::proposed`).
Unknown(n) == {m \in Placed : prop[n][m] # 0}
              \cup (IF PKind(n) = "insync" THEN {pp[n].ch.n} ELSE {})
Members(n) == (CV(n).isr \ {n}) \cup (IF CountUnknown THEN Unknown(n) ELSE {})

\* route.rs `refuses_searches` (RT2, thoth-ng-6xc9.95, .60, .103) on the Node's own Catalog.
Serves(n) ==
    LET c == CV(n) IN
    /\ up[n] /\ n \in c.isr
    /\ IF c.prim = n
       THEN LET others == Members(n)
                leased == others = {} \/ (role[n] = "P" /\ others \subseteq lease[n])
            IN IF Fix95 THEN leased \/ cur[n] ELSE TRUE
       ELSE touch[n] # None \/ cur[n]

\* failover.rs `failing_over` (thoth-ng-6xc9.84), and with thoth-ng-6xc9.161 a Primary
\* Replica short of its Primary term marker, or of what it held at its open.
Flagged(n) ==
    \/ role[n] = "S" /\ (CV(n).prim = n \/ touch[n] = None)
    \/ Fix161 /\ role[n] = "P" /\ commit[n] < getsFrom[n]

\* Freshness per Replica (section 2, 2026-11-26; thoth-ng-6xc9.76): a Secondary Replica in
\* touch with its Primary Replica may lack the commit of a write it holds, which the last
\* round trip shipped (accepted through a failover, thoth-ng-6xc9.76), or a write that
\* Primary Replica, still under that term, holds, which its next answer brings; not a write
\* neither holds.
Excused(n, w) ==
    /\ role[n] = "S" /\ touch[n] # None
    /\ \/ w \in Range(log[n])
       \/ LET q == touch[n][1] IN rterm[q] = touch[n][2] /\ w \in Range(log[q])

\* CL13, RT2, CL6: a search a Replica serves unflagged misses no acknowledged write.
SearchSeesAcked ==
    \A n \in Placed : (Serves(n) /\ ~Flagged(n)) =>
        \A w \in acked : Committed(n, w) \/ Excused(n, w)

\* CL12: a get is answered by a Primary Replica holding a lease from each other member and
\* its marker committed (leases.rs `answers_gets`), and misses no acknowledged write.
AnswersGets(n) ==
    LET c == CV(n) IN
    /\ up[n] /\ role[n] = "P" /\ c.prim = n /\ c.term = rterm[n]
    /\ commit[n] >= getsFrom[n]
    /\ Members(n) \subseteq lease[n]
GetsExact == \A n \in Placed : AnswersGets(n) => \A w \in acked : Committed(n, w)

=============================================================================

------------------------------ MODULE Freshness ------------------------------
(***************************************************************************)
(* The freshness rule for searches on a Shard with a Replication group     *)
(* (docs/design/replication-wal-design.md, section 6), and the Read        *)
(* barrier an exact get rests on (section 4).                              *)
(*                                                                         *)
(* A Replica answers an unflagged search only under a Confirmation: a      *)
(* position of the Shard's committed history that the Primary Replica's    *)
(* Read barrier confirmed with a majority of Data Replicas after the       *)
(* Replica asked (its probe), aged on the Replica's own clock from the     *)
(* moment it asked, within the Freshness bound, and covered by the view    *)
(* the search selects: the Replica has applied through it, and its         *)
(* Segments and Visibility generation cover the Seq it maps to. A get      *)
(* waits for a Read barrier taken after it arrived.                        *)
(*                                                                         *)
(* Raft is abstract: an election, a commit and a Read barrier's quorum     *)
(* round each take one step over a connected majority, and a Data          *)
(* Replica's Replication WAL is how much of the committed history it       *)
(* holds. Entries never committed are left out: no Replica applies them    *)
(* and no write in them is acknowledged. A message is lost by never being  *)
(* delivered, and delayed by being delivered late.                         *)
(*                                                                         *)
(* A Replica's Applied position, Segments and Visibility generation        *)
(* advance on their own, each as slowly as it likes, so a search may find  *)
(* any view up to what the Replica knows committed, and a get any Applied  *)
(* position from its Read barrier on. The model does not keep them: it     *)
(* judges the least view a Replica could answer from.                      *)
(*                                                                         *)
(* The judge alone reads the reference clock `now`; each Replica reads     *)
(* only its own clock `clk[r]`.                                            *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    DataReplicas,     \* vote; a Batch is acknowledged once a majority hold it
    SearchOnly,       \* follow the committed history and serve searches; never vote
    Bound,            \* the Freshness bound, in ticks of the reference clock
    Margin,           \* what a Replica takes off the bound before comparing an age on its own clock
    SlowBy,           \* how many ticks a drifting clock may fall behind the reference clock
    FastBy,           \* how many ticks a drifting clock may run ahead of it
    Drifting,         \* the Replicas whose clocks drift; the others tick with the reference clock
    Searchers,        \* the Replicas searches are sent to
    MaxTime, MaxTerm, MaxWrites, MaxProbes, MaxGets, MaxRestarts,
    MaxCuts,          \* how many times the partition may change
    TimelyHeartbeats, \* TRUE: time passes only once every Primary Replica's heartbeats reached
                      \* every Replica it reaches, so a Replica misses a later Primary Replica
                      \* only when cut off from it (bite models use it to show that case)
    Broken            \* the rules of the design this model breaks (fidelity switches), {} for none

Replicas == DataReplicas \cup SearchOnly
Majorities == {Q \in SUBSET DataReplicas : 2 * Cardinality(Q) > Cardinality(DataReplicas)}
LocalBound == Bound - Margin

(* Each rule of the design, by the name of the switch that breaks it. *)
Rules == {
    "heartbeat_renews",           \* a replication heartbeat renews nothing
    "age_from_answer",            \* a Confirmation is aged from the asking, not from its answer
    "round_before_request",       \* a Read barrier's quorum round starts after the request arrives
    "no_noop_wait",               \* the Primary Replica answers once its term's first entry is committed
    "view_not_checked",           \* the view a search selects covers its Confirmation
    "visibility_not_checked",     \* ... its Visibility generation as well as its Segments
    "seq_from_applied",           \* the Replica applies through the Confirmation before mapping it to a Seq
    "kept_across_restart",        \* a restart drops every Confirmation
    "answer_from_before_restart", \* an answer counts only for a probe sent since the Replica's last start
    "get_on_confirmation"}        \* a get rests on a Read barrier of its own, never on a Confirmation

ASSUME Broken \subseteq Rules
ASSUME Drifting \subseteq Replicas /\ Searchers \subseteq Replicas
ASSUME 0 <= Margin /\ Margin <= Bound

Holds(rule) == rule \notin Broken
Max(S) == CHOOSE x \in S : \A y \in S : x >= y
Min2(a, b) == IF a <= b THEN a ELSE b

VARIABLES
    now,            \* the reference clock: the judge's, read by no Replica
    clk,            \* each Replica's monotonic clock; a restart sets it back to 0
    lag,            \* how far each Replica's clock has fallen behind the reference clock since its start
    boot,           \* each Replica's start number, raised at each restart
    side,           \* the partition: Data Replicas cut off from the rest (never the Search-only Replica)
    term,           \* each Replica's Primary term
    lead,           \* for a Data Replica that believes it is the Primary Replica of its term, the
                    \* position of the term's first entry (its no-op); 0 for the others
    pend,           \* each Primary Replica's entries not yet committed: "noop" or "w" (a write)
    held,           \* how much of the committed history each Data Replica's Replication WAL holds
    hist,           \* the committed history: [k |-> "noop" or "w", at |-> when it was acknowledged]
    commit,         \* how far each Replica knows the history committed
    msgs,           \* answers to probes in flight
    out,            \* each Replica's probes awaiting an answer, by id: its clock's reading at the asking
    conf,           \* each Replica's Confirmations: [pos |-> position, start |-> asked at, on its clock]
    waiting,        \* the requests each Primary Replica holds for its next quorum round
    ready,          \* gets whose Read barrier is confirmed: [at |-> Primary Replica, need, pos]
    rounds,         \* Primary Replicas that completed a quorum round in their term (round_before_request)
    spent           \* writes, probes, gets, restarts and cuts so far, against their bounds

clocks == <<now, clk, lag, boot>>
raft == <<side, term, lead, pend, held, hist, commit>>
reads == <<msgs, out, conf, waiting, ready, rounds>>
vars == <<clocks, raft, reads, spent>>

\* The Data Replicas are interchangeable, but for those searches are sent to when others are not.
Symmetry == Permutations(IF DataReplicas \subseteq Searchers THEN DataReplicas
                         ELSE DataReplicas \ Searchers)

\* Replicas that ask for Confirmations: those searched, and, for get_on_confirmation, the Data
\* Replicas, whose Confirmations a get then rests on.
Probers == Searchers \cup (IF Holds("get_on_confirmation") THEN {} ELSE DataReplicas)

-----------------------------------------------------------------------------
(* The committed history *)

\* The Seq of the last write at or before position p: writes are numbered from 1, no-ops take none.
Writes(p) == Cardinality({i \in 1..p : hist[i].k = "w"})
\* How many writes a search sent at reference time T must see: those acknowledged more than
\* Bound before T. Acknowledgements come in Seq order, so they are the first Owed(T) Seqs.
Owed(T) == Cardinality({i \in 1..Len(hist) : hist[i].k = "w" /\ hist[i].at + Bound < T})

Reach(x, y) == (x \in side) = (y \in side)
\* A majority of Data Replicas that d reaches, none of them in a later term than d's.
Quorum(d) == \E Q \in Majorities : d \in Q /\ \A q \in Q : Reach(d, q) /\ term[q] <= term[d]
\* A Primary Replica answers for a Read barrier once its term's first entry is committed.
Leads(d) == lead[d] > 0
Serves(d) == Leads(d) /\ (commit[d] >= lead[d] \/ ~Holds("no_noop_wait"))

Answer(d, w) == [from |-> d, to |-> w.who, boot |-> w.boot, id |-> w.id, pos |-> w.pos]

-----------------------------------------------------------------------------
(* The Replication group: elections, commits and heartbeats *)

\* d wins an election among a connected majority whose Replication WALs hold no more than its own.
Elect(d) ==
    /\ \E Q \in Majorities :
          /\ d \in Q
          /\ \A q \in Q : Reach(d, q) /\ held[q] <= held[d]
          /\ LET t == Max({term[q] : q \in Q}) + 1 IN
             /\ t <= MaxTerm
             /\ Assert(held[d] = Len(hist), "an elected Primary Replica holds every committed entry")
             /\ term' = [r \in Replicas |-> IF r \in Q THEN t ELSE term[r]]
             /\ lead' = [x \in DataReplicas |-> IF x = d THEN Len(hist) + 1
                                                 ELSE IF x \in Q THEN 0 ELSE lead[x]]
             /\ pend' = [x \in DataReplicas |-> IF x = d THEN <<"noop">>
                                                 ELSE IF x \in Q THEN <<>> ELSE pend[x]]
             /\ waiting' = [x \in DataReplicas |-> IF x \in Q THEN {} ELSE waiting[x]]
             /\ rounds' = rounds \ Q
    /\ UNCHANGED <<clocks, side, held, hist, commit, msgs, out, conf, ready, spent>>

ClientWrite(d) ==
    /\ Leads(d)
    /\ spent.writes < MaxWrites
    /\ pend' = [pend EXCEPT ![d] = Append(@, "w")]
    /\ spent' = [spent EXCEPT !.writes = @ + 1]
    /\ UNCHANGED <<clocks, side, term, lead, held, hist, commit, reads>>

\* d's pending entries reach a majority in its term: they are committed, and each write in them
\* acknowledged now. The other members of the majority hold them and learn the commit later.
Commit(d) ==
    /\ Leads(d)
    /\ pend[d] # <<>>
    /\ \E Q \in Majorities :
          /\ d \in Q
          /\ \A q \in Q : Reach(d, q) /\ term[q] <= term[d]
          /\ Assert(held[d] = Len(hist), "a Primary Replica able to commit holds the whole committed history")
          /\ LET n == Len(hist) + Len(pend[d]) IN
             /\ hist' = hist \o [i \in 1..Len(pend[d]) |-> [k |-> pend[d][i], at |-> now]]
             /\ held' = [x \in DataReplicas |-> IF x \in Q THEN n ELSE held[x]]
             /\ term' = [r \in Replicas |-> IF r \in Q THEN term[d] ELSE term[r]]
             /\ lead' = [x \in DataReplicas |-> IF x \in Q \ {d} THEN 0 ELSE lead[x]]
             /\ pend' = [x \in DataReplicas |-> IF x \in Q THEN <<>> ELSE pend[x]]
             /\ waiting' = [x \in DataReplicas |-> IF x \in Q \ {d} THEN {} ELSE waiting[x]]
             /\ rounds' = rounds \ (Q \ {d})
             /\ commit' = [commit EXCEPT ![d] = n]
    /\ UNCHANGED <<clocks, side, msgs, out, conf, ready, spent>>

\* Replication messages from a believed Primary Replica d to every Replica it reaches: each in no
\* later term takes d's committed entries and commit; one in a later term deposes d. They renew
\* no Confirmation. (Sent to all at once: what one Replica has heard and another has not comes
\* from the partition, and from d not having sent yet.)
Heartbeat(d) ==
    /\ Leads(d)
    /\ LET to == {r \in Replicas \ {d} : Reach(d, r)}
           ok == {r \in to : term[r] <= term[d]}
           later == {r \in to : term[r] > term[d]}
           down == ok \cup (IF later = {} THEN {} ELSE {d})   \* Data Replicas that lead no more
       IN /\ to # {}
          /\ term' = [r \in Replicas |-> IF r \in ok THEN term[d]
                                         ELSE IF r = d /\ later # {} THEN Max({term[x] : x \in later})
                                         ELSE term[r]]
          /\ commit' = [r \in Replicas |-> IF r \in ok THEN Max({commit[r], commit[d]}) ELSE commit[r]]
          /\ held' = [x \in DataReplicas |-> IF x \in ok THEN Max({held[x], held[d]}) ELSE held[x]]
          /\ lead' = [x \in DataReplicas |-> IF x \in down THEN 0 ELSE lead[x]]
          /\ pend' = [x \in DataReplicas |-> IF x \in down THEN <<>> ELSE pend[x]]
          /\ waiting' = [x \in DataReplicas |-> IF x \in down THEN {} ELSE waiting[x]]
          /\ rounds' = rounds \ down
          \* heartbeat_renews: the heartbeats of a Primary Replica that would answer a probe (its
          \* term's first entry committed) renew the evidence of each Replica taking them, and its own.
          /\ conf' = IF Holds("heartbeat_renews") \/ ~Serves(d) THEN conf
                     ELSE [r \in Replicas |-> IF r \in ok \cup {d}
                                              THEN conf[r] \cup {[pos |-> commit[d], start |-> clk[r]]}
                                              ELSE conf[r]]
    /\ UNCHANGED <<clocks, side, hist, msgs, out, ready, spent>>

-----------------------------------------------------------------------------
(* Confirmations: a probe, the Primary Replica's Read barrier, the answer *)

\* r asks a believed Primary Replica d (itself, if it is one) for a Confirmation, noting the
\* asking on its own clock; that reading is the probe's id. d notes its commit as the probe's read
\* position and holds it for its next quorum round. The probe arrives as it is sent: one arriving
\* later would only get a later read position. One sent to a Replica that does not lead, or not
\* reached, or before the Primary Replica's term's first entry is committed, is never answered,
\* as one lost, or waits, as one sent later.
Probe(r, d) ==
    /\ spent.probes < MaxProbes
    /\ Reach(r, d)
    /\ Serves(d)
    /\ clk[r] \notin out[r]
    /\ out' = [out EXCEPT ![r] = @ \cup {clk[r]}]
    /\ spent' = [spent EXCEPT !.probes = @ + 1]
    /\ LET w == [get |-> FALSE, who |-> r, boot |-> boot[r], id |-> clk[r], need |-> 0, pos |-> commit[d]] IN
       IF ~Holds("round_before_request") /\ d \in rounds
       THEN /\ msgs' = msgs \cup {Answer(d, w)}
            /\ UNCHANGED waiting
       ELSE /\ waiting' = [waiting EXCEPT ![d] = @ \cup {w}]
            /\ UNCHANGED msgs
    /\ UNCHANGED <<clocks, raft, conf, ready, rounds>>

\* d's quorum round: a majority of Data Replicas, none in a later term, confirm it still leads,
\* after every request it holds arrived. Each probe is answered; each get may go on.
Round(d) ==
    /\ Leads(d)
    /\ waiting[d] # {}
    /\ Quorum(d)
    /\ msgs' = msgs \cup {Answer(d, w) : w \in {w \in waiting[d] : ~w.get}}
    /\ ready' = ready \cup {[at |-> d, need |-> w.need, pos |-> w.pos] : w \in {w \in waiting[d] : w.get}}
    /\ waiting' = [waiting EXCEPT ![d] = {}]
    /\ rounds' = IF Holds("round_before_request") THEN rounds ELSE rounds \cup {d}
    /\ UNCHANGED <<clocks, raft, out, conf, spent>>

\* r takes an answer: it counts only for a probe r still awaits, sent since its last start, and
\* the Confirmation is aged from that probe's asking.
TakeAnswer(m) ==
    /\ Reach(m.from, m.to)
    /\ msgs' = msgs \ {m}
    /\ LET r == m.to IN
       IF m.id \in out[r] /\ (m.boot = boot[r] \/ ~Holds("answer_from_before_restart"))
       THEN /\ conf' = [conf EXCEPT ![r] = @ \cup
                    {[pos |-> m.pos, start |-> IF Holds("age_from_answer") THEN m.id ELSE clk[r]]}]
            /\ out' = [out EXCEPT ![r] = @ \ {m.id}]
       ELSE UNCHANGED <<conf, out>>
    /\ UNCHANGED <<clocks, raft, waiting, ready, rounds, spent>>

-----------------------------------------------------------------------------
(* Gets: a client action sent at reference time `now` *)

\* A get sent now to a believed Primary Replica d must read every write acknowledged so far.
SendGet(d) ==
    /\ Leads(d)
    /\ spent.gets < MaxGets
    /\ spent' = [spent EXCEPT !.gets = @ + 1]
    /\ LET need == Writes(Len(hist)) IN
       IF ~Holds("get_on_confirmation")
       THEN /\ \E c \in conf[d] : ready' = ready \cup {[at |-> d, need |-> need, pos |-> c.pos]}
            /\ UNCHANGED waiting
       ELSE /\ Serves(d)
            /\ IF ~Holds("round_before_request") /\ d \in rounds
               THEN /\ ready' = ready \cup {[at |-> d, need |-> need, pos |-> commit[d]]}
                    /\ UNCHANGED waiting
               ELSE /\ waiting' = [waiting EXCEPT ![d] = @ \cup
                         {[get |-> TRUE, who |-> d, boot |-> 0, id |-> 0, need |-> need, pos |-> commit[d]]}]
                    /\ UNCHANGED ready
    /\ UNCHANGED <<clocks, raft, msgs, out, conf, rounds>>

-----------------------------------------------------------------------------
(* Failures and time *)

\* A restart loses what is in memory: probes awaited, Confirmations, a Primary Replica's role and
\* the requests it held. The Replication WAL, the term and what the Engine published remain. The
\* monotonic clock starts again from 0, as after a reboot. (Only a Replica that asks for
\* Confirmations reads its clock and start number; another's are left alone.)
Restart(r) ==
    /\ spent.restarts < MaxRestarts
    /\ spent' = [spent EXCEPT !.restarts = @ + 1]
    /\ IF r \in Probers
       THEN /\ boot' = [boot EXCEPT ![r] = @ + 1]
            /\ clk' = [clk EXCEPT ![r] = 0]
            /\ lag' = [lag EXCEPT ![r] = 0]
       ELSE UNCHANGED <<boot, clk, lag>>
    /\ out' = [out EXCEPT ![r] = {}]
    /\ conf' = IF Holds("kept_across_restart") THEN [conf EXCEPT ![r] = {}] ELSE conf
    /\ IF r \in DataReplicas
       THEN /\ lead' = [lead EXCEPT ![r] = 0]
            /\ pend' = [pend EXCEPT ![r] = <<>>]
            /\ waiting' = [waiting EXCEPT ![r] = {}]
       ELSE UNCHANGED <<lead, pend, waiting>>
    /\ ready' = {g \in ready : g.at # r}
    /\ rounds' = rounds \ {r}
    /\ UNCHANGED <<now, side, term, held, hist, commit, msgs>>

\* The network splits the Replicas in two, or heals: `side` and the rest reach each other no more.
Cut(P) ==
    /\ P # side
    /\ spent.cuts < MaxCuts
    /\ spent' = [spent EXCEPT !.cuts = @ + 1]
    /\ side' = P
    /\ UNCHANGED <<clocks, term, lead, pend, held, hist, commit, reads>>

HeartbeatsDelivered ==
    \A d \in DataReplicas : Leads(d) =>
        \A r \in Replicas \ {d} : Reach(d, r) =>
            /\ term[r] = term[d]
            /\ commit[r] >= commit[d]
            /\ r \in DataReplicas => held[r] >= held[d] /\ ~Leads(r)

\* One tick of the reference clock. A Replica's clock ticks with it or, drifting, stands still or
\* ticks twice, staying within SlowBy behind and FastBy ahead. Confirmations past the bound are
\* dropped, and so are probes too old to give one.
Tick ==
    /\ now < MaxTime
    /\ TimelyHeartbeats => HeartbeatsDelivered
    /\ now' = now + 1
    /\ \E step \in [Drifting -> 0..2] :
          /\ \A r \in Drifting : lag[r] + 1 - step[r] \in -FastBy..SlowBy
          /\ clk' = [r \in Replicas |-> clk[r] + (IF r \in Drifting THEN step[r] ELSE 1)]
          /\ lag' = [r \in Replicas |-> IF r \in Drifting THEN lag[r] + 1 - step[r] ELSE 0]
    /\ conf' = [r \in Replicas |-> {c \in conf[r] : clk'[r] - c.start <= LocalBound}]
    /\ out' = IF Holds("age_from_answer")
              THEN [r \in Replicas |-> {i \in out[r] : clk'[r] - i <= LocalBound}]
              ELSE out
    /\ UNCHANGED <<boot, raft, msgs, waiting, ready, rounds, spent>>

-----------------------------------------------------------------------------

Init ==
    /\ now = 0
    /\ clk = [r \in Replicas |-> 0]
    /\ lag = [r \in Replicas |-> 0]
    /\ boot = [r \in Replicas |-> 0]
    /\ side = {}
    /\ term = [r \in Replicas |-> 0]
    /\ lead = [d \in DataReplicas |-> 0]
    /\ pend = [d \in DataReplicas |-> <<>>]
    /\ held = [d \in DataReplicas |-> 0]
    /\ hist = <<>>
    /\ commit = [r \in Replicas |-> 0]
    /\ msgs = {}
    /\ out = [r \in Replicas |-> {}]
    /\ conf = [r \in Replicas |-> {}]
    /\ waiting = [d \in DataReplicas |-> {}]
    /\ ready = {}
    /\ rounds = {}
    /\ spent = [writes |-> 0, probes |-> 0, gets |-> 0, restarts |-> 0, cuts |-> 0]

Next ==
    \/ \E d \in DataReplicas :
          \/ Elect(d) \/ ClientWrite(d) \/ Commit(d) \/ Round(d) \/ SendGet(d)
    \/ \E d \in DataReplicas : Heartbeat(d)
    \/ \E d \in DataReplicas, r \in Probers : Probe(r, d)
    \/ \E r \in DataReplicas \cup Probers : Restart(r)
    \/ \E m \in msgs : TakeAnswer(m)
    \/ \E P \in SUBSET DataReplicas : Cut(P)
    \/ Tick

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Searches *)

\* Confirmation c is within the bound on r's own clock.
Fresh(r, c) == clk[r] - c.start <= LocalBound

\* The least Seq a view r can hold and answer an unflagged search from under Confirmation c shows,
\* or -1 when c lets r answer from no view it can hold yet. A view has an Applied position a no
\* further than r knows committed, and Segments and a Visibility generation no further than a's
\* Seq; it shows the writes through the Seq both cover. Under the rule, a reaches c's position,
\* which r maps to its Seq s, and both the Segments and the Visibility generation cover s.
LeastView(r, c) ==
    LET a == IF Holds("seq_from_applied") /\ Holds("view_not_checked") THEN c.pos ELSE 0
        s == Writes(Min2(c.pos, a))
    IN IF a > commit[r] THEN -1
       ELSE IF Holds("view_not_checked") /\ Holds("visibility_not_checked") THEN s
       ELSE 0

\* A search sent now to r that r answers unflagged, from the least view it may answer from.
\* Checked in every state, for every Replica searched: a search sent at any moment. A search
\* served later than sent checks its Confirmation and selects its view later, which only helps.
UnflaggedSearches ==
    UNION {{[at |-> r, sent |-> now, sees |-> LeastView(r, c), owed |-> Owed(now)] :
               c \in {c \in conf[r] : Fresh(r, c) /\ LeastView(r, c) >= 0}} : r \in Searchers}

\* A get answered by its Primary Replica from the least Applied position it may read at: its Read
\* barrier's position (it waits until its Applied position reaches it).
AnsweredGets ==
    {[at |-> g.at, reads |-> Writes(g.pos), need |-> g.need] : g \in {g \in ready : g.pos <= commit[g.at]}}

-----------------------------------------------------------------------------
(* Properties *)

\* 1. No unflagged search misses a write acknowledged more than the Freshness bound before it
\*    was sent, whichever Replica answers it.
NoStaleSearch == \A q \in UnflaggedSearches : q.sees >= q.owed

\* 2. A get reads every write acknowledged before it was sent.
NoStaleGet == \A g \in AnsweredGets : g.reads >= g.need

\* The abstraction of Raft: one Primary Replica per term; no Replica knows more committed than is.
OneLeaderPerTerm == \A x, y \in DataReplicas : Leads(x) /\ Leads(y) /\ term[x] = term[y] => x = y
CommitKnownIsCommitted == \A r \in Replicas : commit[r] <= Len(hist)

=============================================================================

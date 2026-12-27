# Thoth replication with a separate write-ahead log and independent search capacity

**Architecture assessment · 16 December 2026**  
**Scope** — `main` at `e38ca4ee` and `feat/ha` at `4dedd363`  
**Status** — Prototype built through stage 3 on `feat/new-ha-prototype` (16 to 22 December 2026). All five conditions of section 12 held (`replication-wal-decision.md`). **Adopted** (owner, 2026-12-22): this design replaces the In-sync design, and release is built on the prototype. ADR-0019 records the decision.  
**Vocabulary** — `GLOSSARY.md` holds the terms the implementation uses, and sections 2 to 12 use them. The summary and section 1 keep this document's plain words, which map to them: a copy is a Replica, a voter a Data Replica, a learner a Search-only Replica, a Shard's leader its Primary Replica, its Raft group its Replication group, the WAL the Replication WAL, a snapshot a Shard snapshot, and a generation of installed state a Replica generation. Code, tests, messages and later documents use the glossary's terms.

## Executive summary

Use a separate Raft write-ahead log (WAL) for each replicated Shard. Keep the Canonical log as Thoth's logical record of committed document history. Raft decides which operations commit and in what order. The Engine sees only committed Batches, so an election can discard speculative WAL entries without rolling back documents, directories or indexes.

**Every Data Replica is a Search Replica. Only Data Replicas vote.** A Data Replica votes, stores the Shard and builds its indexes. Additional Search Replicas are non-voting Raft learners that store and index the same committed data. The number of voters sets the write quorum. The total number of indexed copies sets the potential search capacity. Each copy must qualify to serve a query, including the leader.

For **five data copies and twelve searchable copies per Shard**, deploy five indexed voters and seven search-only learners. Three voters can commit a write. The leader acknowledges it after local durable application. Scaling search from five to twelve and back leaves the voting group unchanged. The trade-off is a floor of five indexed copies and the cost of building and storing seven extra copies at peak capacity.

Three rules govern reads and recovery.

- **Exact gets require a fresh quorum read barrier.** The leader waits for its Engine to apply through that position before looking up the document.
- **An unflagged search requires recent quorum evidence and a covering search view.** The copy checks its own published indexes and Visibility against the confirmed position. A deposed leader can still send heartbeats to an isolated learner.
- **Recovery combines Batch identity with a durable Shard checkpoint.** The Batch records its Raft log id. The checkpoint also covers entries without document changes, membership and the state needed for deterministic replay. Snapshot installation preserves the previous generation until the replacement is durable.

Of the twelve cases documented in the Stage 2 model, five threaten the acknowledged-write invariant and five involve stale searches or gets. Moving membership and commit decisions into the same Shard group addresses the first mechanism. The read rules above address the second. Both need failure testing before replacing Stage 2.

To keep writing through one failure, ordinary Raft requires three full indexed voters in this design. Each copy also keeps a WAL, and snapshot installation needs temporary space. The prototype must establish whether the reduction in custom protocol work justifies these costs.

## 1. Why relaxing the constraint changes the decision

The Stage 2 design asks the Canonical log to serve as the durable document store, the replication stream and the place where locally durable writes wait for a distributed commit decision. It also supplies the history used for crash recovery, compaction and index construction.

The Catalog's Raft group determines which Replicas belong to the In-sync set. A separate protocol on the Primary Replica calculates how far it can commit using that membership and the durable positions reported by the Secondary Replicas. The Primary must also account for proposals of unknown outcome, Replicas entering or leaving the set, and Catalog changes that have committed elsewhere but have yet to apply locally.

This arrangement saves a second physical log. It also makes distributed replication decisions visible throughout the Engine.

### What the Stage 2 record shows

The history of `feat/ha` through `4dedd363` and the findings in `spec/replication/README.md` illustrate five classes of problems. The numbered examples are `thoth-ng-6xc9` beads.

| Bug class | Examples | Under this proposal |
|---|---|---|
| Commit decisions using stale Catalog membership, uncertain admissions, reconciliation races or removal waits | .113, .119, .125, .128, .173, .74, the model's `late` | The Shard's Raft group orders membership changes and data commitments together. |
| Speculative data inside the Engine, outside commit and rollback of derived state | .1, .27, .30, .31, .8, .174 | The Engine applies only committed entries. |
| Stale searches or gets from a deposed or cut-off Replica | .68, .95, .161, .181, the model's findings 1 and 3 | Exact gets use a fresh read barrier (section 4). Searches enforce bounded freshness (section 6). |
| Catch-up against compaction, retention pins, `NotShippable` and adding a Replica again in place | .151, .20, the model's finding 4 | Followers catch up from the WAL or a snapshot. Canonical compaction still protects snapshots and local recovery evidence. |
| Liveness coupled through the Catalog reconcile and the `changes` lock | .152, .124, .57 | Reduced. A leader whose Engine stops applying still needs the writer probe of .49. |

The model has eight fix switches and four findings. Five cases can violate `AckedOnInSync` (.119, .125, .128, .173 and `late`). The model shows how a member can lack an acknowledged write. It does not count observed losses. Five involve stale searches or gets (.68, .95, .161 and findings 1 and 3). The remaining two concern liveness and availability cost.

The decision of 2026-12-15 kept the In-sync design because Raft per Shard needs three full copies for writable availability through one failure, would replace much of Stage 2 and was estimated at about four times the remaining work. The separate WAL simplifies the Engine boundary. All three concerns still matter to the comparison in section 10 and to the estimate in section 12.

The `voters5` finding led to a restriction on using Replicas with more than three Catalog voters. A stale Catalog could authorize stale searches. Here each copy checks evidence from its Shard's quorum regardless of Catalog size. Reproduce that scenario with five Catalog voters before lifting the existing restriction.

### Current Stage 2 write path

```text
Client → Coordinator → Primary Replica
                            │
                   Canonical log append
                   (durable, pending)
                            │
                 ┌──────────┴──────────┐
                 ▼                     ▼
            Secondary A           Secondary B
           Canonical log         Canonical log
                 │                     │
                 └──────────┬──────────┘
                            ▼
           Commit using In-sync membership
                            │
                Publish committed records
                            │
            PK, Ops, Visibility and indexes
```

### Proposed write path

```text
Client → Coordinator → Shard Raft leader
                              │
                WAL on voters and learners
                              │
                    Voter majority commits
                              │
                   Committed Batches only
                              ▼
                       Thoth Engine
                              │
                        Canonical log
                              │
              PK and Ops directories, Packs,
                 Visibility and indexes
```

The separate WAL isolates speculative writes. A learner receives Raft entries and snapshots through the same replication mechanism as a voter. It stores speculative entries in its WAL, applies only committed Batches and contributes no votes. Thoth still supplies storage, snapshot transport, readiness and the read checks in sections 4 and 6.

## 2. Sizing the Data Replicas and search pool

The proposed Collection settings below express desired counts **per Shard**. They illustrate a possible API. The reviewed branches do not implement these fields.

```json
{
  "name": "articles",
  "shards": 8,
  "data_replicas": 5,
  "search_replicas": 12
}
```

| Setting | What it controls | Effect in this example |
|---|---|---|
| `shards` | Partitioning and parallel work within a query | Eight logical Shards. Thoth currently fixes this count at creation. |
| `data_replicas` | Data Replicas, write quorum and failure tolerance | Five Data Replicas per Shard, 40 across the Collection. |
| `search_replicas` | Total indexed Replicas, including every Data Replica | Twelve Replicas per Shard, 96 indexed Replicas across the Collection. |

**Validate the target counts together.** Each Shard needs at least one Data Replica, and `search_replicas >= data_replicas`. Reject a request for five Data Replicas and four indexed Replicas. The number of Search-only Replicas is `search_replicas − data_replicas`. Temporary loss of readiness can reduce the number serving traffic below either target without changing the Membership.

In a stable Membership of five Data Replicas, a majority of three can commit a write. The other two may catch up later. This keeps the Shard writable through the loss of any two Data Replicas, provided the remaining three can communicate and elect a Primary Replica. Waiting for all five disks before acknowledging each write would sacrifice that availability.

### Control, data and search responsibilities

```text
Catalog Raft group
  Collection, Schema, Codebooks, desired placement and Replica counts
         │
         ├── Data placement for one Shard
         │     D1   D2   D3   D4   D5        majority of 3
         │       └── entries and Shard snapshots ─────┐
         │                                            │
         └── Search placement for the same Shard      ▼
               S1–S5 on the five Data Replicas  +  S6–S12 on seven other Nodes
                                 ▲
                   Coordinator chooses one ready Replica
```

The Catalog owns desired placement. Each Shard's Replication group owns its actual Membership, its Primary Replica and commitment. The Coordinator uses cached Primary Replicas and readiness reports as routing hints. The recipient checks its authority to write or its eligibility to search on every request. A readiness change alone requires no Catalog or Membership change.

### Two kinds of Replica

| Responsibility | Data Replica | Search-only Replica |
|---|---|---|
| Vote, elect a Primary Replica and establish commitment | Yes | No |
| Be the Primary Replica and originate background mutations | Eligible through Raft election | No |
| Keep a Replication WAL, Canonical data, directories, Visibility and indexes | Yes | Yes |
| Count toward the durability target | Yes | No, rebuildable from the Replication group |
| Serve exact gets in the prototype | On the Primary Replica after a fresh Read barrier | No |
| Serve searches, fetch, rescore and rerank | When eligible | When eligible |
| Permanent removal | Drain traffic and safely change the Membership's Data Replicas | Drain traffic and remove the Search-only Replica from the Membership |

**Role and readiness are distinct.** Every Data Replica builds indexes throughout its lifetime. A Data Replica can win an election while its indexes catch up. It can commit writes subject to the ingest limits and serve exact gets once its applied state is ready. It must wait for a suitable local search view before serving searches or resolving an index-dependent Delete job. This keeps search readiness out of elections and avoids a transfer of the Primary Replica's role after election.

A Node can host a Data Replica of one Shard and a Search-only Replica of another. Each Replica applies a Batch once and builds indexes from that same local state. To protect the Nodes holding Data Replicas from query load, lower their routing weight or drain their queries while keeping their indexes current. This preserves the option of serving from those Nodes during a failure.

### Placement and physical storage

Place the Replicas of a given Shard on distinct Nodes and distribute them across the failure domains the deployment must survive. For eight Shards, five Data Replicas and twelve Replicas per Shard, the Collection has **40 Data Replicas + 56 Search-only Replicas = 96 indexed Replicas**. Several Shards can share a Node's Engine and fjall database. These counts describe Replicas, independent of the number of Engine processes.

Thoth reads canonical records to fetch documents, rerank vector candidates, rescore results and check current revisions. All twelve Replicas therefore store local document data and maintain indexes. The seven Search-only Replicas add physical storage, Replication WAL traffic and indexing work while leaving the write quorum at three. Remote canonical reads or shared storage would introduce their own latency and availability dependencies and are outside this prototype.

## 3. Two logs with different lifecycles

| Property | Replication WAL | Canonical log |
|---|---|---|
| Purpose | Distributed agreement and recovery | Persistent document storage |
| Speculative entries | Permitted | Excluded |
| Conflicting suffixes | Raft can replace uncommitted entries | No replication-induced rollback |
| Addressing | Primary term and index | Thoth Seq |
| Reclamation | Purge once recovery and Shard snapshot requirements permit | Semantic compaction under Thoth's retention rules |
| Search and indexing | Supplies committed operations to the Engine | Supplies the records used by the Engine |

A second log need not double permanent storage. For example, a Shard with 500 GB of canonical data might retain only a few gigabytes of recent Replication WAL entries if Shard snapshots are frequent enough and recovery is reliable. Actual retention depends on workload and Shard snapshot policy.

Replication WAL reclamation requires a durable recovery point and a way to bring a Replica behind the retained range back from a Shard snapshot. Local application alone is insufficient. Canonical compaction must preserve the evidence needed to recover that point until a durable Replication checkpoint supersedes it. Budget for the retained Replication WAL, pinned files, Shard snapshot transfer and two Replica generations during installation (section 9).

## 4. Writes, exact gets and asynchronous search updates

1. Validate and encode the Batch, including its Op id and payload hash.
2. Submit it to the Shard's Primary Replica, which proposes it with the deterministic inputs described in section 9.
3. Persist the entry in the Replication WAL on a majority of the Data Replicas and establish commitment. In the example, three of the five Data Replicas suffice.
4. Apply the committed entry in order on the Primary Replica. Resolve the Op id before assigning Seqs to a new Batch.
5. For a new Batch, complete local Canonical log group commit and publish the PK and Ops directory updates.
6. Return the Thoth acknowledgement, including the original Seq range for a matching retry within the deduplication window.

The other Data Replicas and the Search-only Replicas apply committed Batches independently. The client waits for the Primary Replica's durable application. Index publication and the other Replicas' local Engine work proceed asynchronously. A slow Search-only Replica can leave routing without delaying acknowledgement. A committed entry that temporarily fails to apply remains recoverable and blocks application of later entries.

A Replica that halts because its Engine refuses a committed entry for the entry itself (it does not decode, or a check or limit refuses it), not because its storage failed, stops no Node. That holds for its own Node and for the Nodes of its Replication group's other Replicas. Its Node stays ready, and the Shard answers 503 through every Node. Every Replica of one release refuses that entry alike. Stopping their Nodes, or making them not ready behind a load balancer, would take the cluster down for one Shard. Only a storage failure or a panic fails the Shard and stops its Node, as on a Shard without a Replication group. A refusal never becomes an outcome that the Replication group moves past. Within one release, the Primary Replica refuses before proposing every Batch its Engine would refuse at apply, so only a Replica of another release, which decodes or limits otherwise, can propose such an entry. Replicas of two releases may then disagree on it. An outcome would let them apply different histories, while a halt keeps them alike until an operator acts. Built (`thoth-ng-5eyq.18`; INVARIANTS RS2).

### Write cost

The clustering design (section 9.2) reports 7 ms with two Replicas versus 1.4 ms with one for serial writes on Linux over NVMe. Stage 2 pays for a Primary Replica's sync, a round trip and a Secondary Replica's sync in series. Raft may overlap the Primary Replica's and the Secondary Replicas' Replication WAL persistence, followed by the Primary Replica's Canonical group commit. Measure the actual overlap, batching, write amplification and tail latency against a Shard without a Replication group. Stage 2 is incomplete, so its figure is context here, not a comparison point.

An earlier acknowledgement at Raft commitment remains a possible optimization once deterministic results, retry handling and recovery have been demonstrated.

### Exact gets

For each exact get, the Shard's Primary Replica obtains a **new quorum-confirmed Read barrier** through OpenRaft's `get_read_linearizer(ReadPolicy::ReadIndex)`. Wait for the barrier with `await_ready` or its deadline-aware equivalent and ensure the Engine has published the corresponding PK and document state before lookup. On failure, retry with the current Primary Replica within the deadline or return a retryable error.

A batch of gets already pending when the barrier begins may share it. A later get needs a new barrier, even on the same Primary Replica. Reusing the periodic Confirmation from section 6 could miss a write acknowledged before that get began. Exact gets require no text or vector index catch-up.

## 5. What happens when the Primary Replica crashes

Consider a Batch persisted locally just before the Primary Replica fails.

Under the current design, the Engine may already contain that Batch in its Canonical log. On recovery, the Replica has to determine whether the Batch survived the change of Primary Replica, whether its suffix diverged, and which records it can safely expose, seal, compact or discard.

With a separate Replication WAL, the answer depends on where the Batch was in the write path.

| State at failure | Recovery action |
|---|---|
| Present in the Replication WAL, with commitment unresolved | Raft resolves the history. The Engine receives the Batch only if it commits. |
| Committed in Raft, awaiting Engine application | Replay the committed Batch in order. |
| Canonical Batch durable, Replication checkpoint uncertain | Match its Raft log id against the Replication checkpoint and retained Replication WAL. Complete publication and recover the Applied position without assigning new Seqs. |
| Applied successfully, with the client response lost | A retry with the same Op id returns the original outcome within the deduplication contract. |
| Shard snapshot installation interrupted | Reopen the Replica generation named by the durable selection record. Preserve the previous Replica generation until the new one is safely installed. |

The crucial simplification is that a conflicting, uncommitted Raft suffix can be discarded without rolling back Thoth's document state. The remaining challenge is making committed replay safe across the boundary between the two logs.

## 6. Search routing and freshness

For each query, the Coordinator selects one eligible Replica of each logical Shard. For example, the next two queries might use these assignments.

| Query | Shard 1 | Shard 2 | Shard 3 | Shard 4 | Shard 5 | Shard 6 | Shard 7 | Shard 8 |
|---|---|---|---|---|---|---|---|---|
| A | S7 | S2 | S11 | S4 | S8 | S1 | S12 | S3 |
| B | S3 | S5 | S9 | S6 | S2 | S10 | S1 | S8 |

Each S number identifies a Replica within its Shard. The Coordinator groups work by Node, executes the clauses and merges the results using Thoth's existing distributed search path. More Replicas primarily increase the number of concurrent queries the Collection can serve. Each full query still needs eight Shard contributions. Twelve Replicas offer no guarantee of a twelvefold speedup.

First check the Shard identity and Replica generation, active Schema, Codebook compatibility, index coverage, visibility and freshness. Among eligible Replicas, prefer the pagination token's previous Replica where possible, then use queue depth, available CPU and locality. Keep later rounds of a query on the selected Replica. If a later round loses that Replica, follow Thoth's rerun rules so candidates and scores remain consistent.

A page is stateless on `main`: it runs the ranking again, and its token holds the position reached. Replicas build their own Segments, so a page ranked by another Replica can repeat or miss a hit. The token therefore names the Replica that answered each Shard. A later page goes to another eligible Replica only when that one no longer qualifies.

### A committed Batch can still be invisible to search

| Progress for one Shard | Example Seq | What it establishes |
|---|---:|---|
| Committed | 1,000,000 | Highest document Seq covered by the committed Raft history. |
| Applied | 999,950 | Highest Seq this Engine has applied to its local state. |
| Indexed | 999,500 | Highest Seq covered by the local search indexes. |

Here 50 Seqs await application and another 450 await indexing. These differences are measured in Seqs. Document counts and lag in seconds require separate measurements. A Replica must also have the appropriate Visibility generation for its search view, including the effects of deletes and superseded revisions.

### One freshness rule, enforced by the Replica

> A Replica may answer an unflagged search only when its indexed and visible state covers a sufficiently recent, quorum-confirmed position in the Shard's committed history.

This rule applies equally to the Primary Replica, the other Data Replicas and the Search-only Replicas. Consider three Data Replicas A, B and C, with A the Primary Replica and L a Search-only Replica. A and L become isolated together. B and C elect B and acknowledge new writes. A can still send L a heartbeat repeating its last commit index. L can be perfectly indexed through that position and still miss every new write. Neither A nor L can renew its evidence of freshness without a quorum.

### How to establish and check the bound

1. **Request a Confirmation.** Each Replica periodically starts a probe for its Shard, records its own monotonic start time and identifies the request, Shard and Shard incarnation. The request's identifier includes a number the Replica draws at each start, so a restart never reuses one. The Primary Replica obtains a fresh Read barrier using ReadIndex. It can batch requests already waiting for the same Shard. A Primary Replica checking itself follows the same rule. If idle probes prove costly across many Shards (section 11), probe only for Replicas that served a search recently. Routing must then treat an idle Replica's missing Confirmation as unknown, not as unready.
2. **Correlate the response.** Return the read position (`read_log_id`) for that barrier. Respect OpenRaft's wait semantics, including the Primary Replica's initial no-op. A response must match a request the Replica still awaits, sent since its last start for this Shard incarnation. A late answer to a probe sent before a restart therefore matches nothing. Ordinary replication heartbeats alone cannot renew it. Plan for an application RPC unless the replication path can provide the same evidence.
3. **Check the search view.** At the point the Replica selects its view, require local application through the barrier and identify the corresponding document Seq. Verify that the published indexes needed by the query and the matching Visibility generation cover that prefix, including deletes and replacements. Verify the active Schema and Codebooks as well. Membership changes, no-ops and duplicate operations can advance the Raft position without advancing the document Seq. Retain the mapping for outstanding Confirmations, or use a later applied prefix whose Seq the view also covers.
4. **Charge all elapsed time.** Compare the time of view selection with the probe's start on that Replica's monotonic clock. A delayed reply consumes the freshness budget. It cannot restart the clock. Drop evidence after restart, state replacement or an incompatible Replica generation. No comparison of clocks on different Nodes is required. The bound still assumes that the Replica's clock runs no slower than the client's. A clock that stops while the Node is suspended, or that NTP slews slow, makes an old Confirmation look young. Use a clock that counts suspended time (on Linux `CLOCK_BOOTTIME`, not the `CLOCK_MONOTONIC` that Rust's `Instant` reads), and compare the age with the bound less the most that clock can lose over the bound.

The TLA+ model in `spec/freshness` checks these four steps and the exact get's Read barrier of section 4, and shows that each step is needed.

A Replica may reuse any unexpired Confirmation that its current view covers. Keep a small bounded history so a newer Confirmation ahead of the index does not invalidate an older usable one. For example, if the last covered Confirmation maps to Seq 999,500 in the table above, that view can qualify until the Confirmation expires, provided Visibility also covers it. A Confirmation requiring Seq 1,000,000 cannot yet qualify that view. The Coordinator can use readiness reports to avoid likely refusals. The serving Replica makes the final check.

**Measure replication freshness and indexing lag separately.** Track the age of quorum evidence, committed-to-applied lag, applied-to-indexed lag and Visibility progress. A single advertised search bound covers the entire interval from the start of a successful probe to selection of a covering view. Network delays and index publication share that budget. A search can still miss writes acknowledged during that interval. Each Shard independently satisfies the bound, with no promise of a Collection-wide snapshot.

This changes how Thoth expresses RT2. The Stage 2 simulation uses `IN_TOUCH` of 5 s (3 s plus 2 s margin) for acknowledged writes missing from the reported committed prefix of an unflagged result. It separately reports the age of committed but unindexed writes. Its 30 s indexing target does not establish an end-to-end search guarantee. Configure the new bound explicitly and measure it before choosing a default.

Built in `thoth-ng-5eyq.11` (INVARIANTS.md RS9) for every Replica, Data Replicas and Search-only Replicas alike: a search goes to any of them. Each Replica probes its Primary Replica every `search_probe_interval`, the Primary Replica itself, its first probe at a moment drawn within the interval. The Primary Replica answers from a Read barrier of its own, a quorum round sent after the probe arrived: the next heartbeat or append, as a probe forces no heartbeat, so a probe adds no message beyond itself and its answer, and waits up to a heartbeat interval. It answers only once its Primary term's no-op has committed in its own log. A get needs no such wait, as it applies through the read position, the no-op included, before it reads; a probe applies nothing, and the model's third requirement is that the Primary Replica gives out only committed positions. It serves one probe in flight per Replica asking. A Replica that holds no Confirmation within the bound refuses a search before its round, and one whose view falls short of its Confirmations after it. A Replica ages its Confirmations on `CLOCK_BOOTTIME` on Linux and `CLOCK_MONOTONIC` on macOS, which counts sleep there, and answers a search round only under one asked within `search_freshness_bound` less `search_clock_margin` that its view covers; it refuses otherwise, saying why, and the Coordinator passes over it for another Replica. The three settings default to 30 s, 1 s and 100 ms; `thoth-ng-5eyq.26.2` records each one's measured reason (from `thoth-ng-5eyq.15`) beside it in `thoth-server/src/config.rs` and in `docs/operations/configuration.md`. A refused Replica is passed over for a probe interval, by every search, or only by those reading the vector field a vector search it refused reads. Since `thoth-ng-5eyq.26.3` the Coordinator also holds readiness hints, carried by the probes, so no periodic message is added. Each probe carries its Replica's readiness at the tick: its Replica generation, the Seq it applied, the Seq its view covers, the age of the youngest Confirmation that view covers, the text and filter definitions it holds and has not built, and the Codebook version it holds of each vector definition. The Primary Replica's Node keeps the latest from each Replica and returns all of them in every probe's answer, a refusal included, so a Primary Replica that lost its majority, and is still reached, keeps its hint recent. So every Node holding a Replica of a Shard learns every Replica's readiness. A Node holding no Replica of a Shard asks for them with a per-Shard flag in a search round's request, set only for such Shards, and the answer carries them. A hint is aged from when its probe reached the Primary Replica's Node, so it can read younger than it is by that probe's one-way latency, no more; one passed on is aged from when it was asked for, not from when it came. One older than two probe intervals and two probe waits (6 s at the defaults) counts as unknown. At 500 Shards a Node the hints took no CPU the measures tell apart and the loopback 29 % more, about 320 bytes a probe and its answer (`docs/performance/replication-measures.md` section 9). A search passes over a Replica on another Node whose recent hint says it will not answer, for any of three reasons (its own Node's Replica is always asked, as that costs no call and its answer may be a failed Shard, which stops the Node; so is the Replica a page's token names, until it refuses, as a hint trails its Replica by a probe's round or more and the pages of one Replica walk one ranking): it held no Confirmation within the bound when the hint was taken (except in a round that may answer stale; the Confirmation's age is not run on by the hint's, as the Replica keeps probing), a text or filter definition the search reads (the active one of each field its text clause or filter names) is not built, or, for a vector search, its Codebook is two or more versions behind the one named. The Replica still checks every round itself, and a hint only steers the route. A page's token names the Replica that answered each replicated Shard, and the next page goes there while it answers. Once it does not, another Replica answers that page: its Segments, its BM25 statistics and the Seqs it covers, within the bound, are its own, so across that page a client may see a hit it saw on the page before, miss one ranked between, or see a write the earlier page did not; the pages of one Replica walk one ranking.

### Quorum loss, stale reads and partial results

Loss of quorum stops new Confirmations. A Replica can keep answering unflagged while it has a valid Confirmation and a covering view. When that evidence expires, the request policy determines the outcome.

| Request policy | Behavior when a Shard lacks a fresh Replica |
|---|---|
| Complete, bounded-freshness search (default) | Try another eligible Replica or wait about an ordinary election's time, within the deadline, then return a retryable error. |
| Partial results explicitly allowed | Omit the unavailable Shard and identify the missing coverage in the response. `allow_partial` alone grants no permission to serve stale data. |
| Stale results explicitly allowed | Use a compatible, internally consistent committed view. Flag the affected Shard as `failover` when quorum evidence has expired and report its last confirmed age, or unknown, with applied, indexed and Visibility progress. |

A stale-read option lets search continue through a prolonged write outage without promising freshness the Replica cannot prove. It still requires the correct Shard, Schema, Codebooks and a valid view. Exact gets always follow section 4.

Built in `thoth-ng-5eyq.12` (INVARIANTS.md RS10). The search request takes `allow_stale`, serialized only when true, so a request without it fingerprints and answers as before. A search asks a replicated Shard's Replicas as RS9 has it; once each of them is passed over, refused as not fresh or not reached, it asks them again at once, each once, allowing a stale answer: each such round runs every check a round runs (Shard identity, its Replication group running, the Replica generation its host serves, the Codebook version) but the one for a Confirmation, and answers fresh, unflagged, if a Confirmation still passes, else stale from its own published view, if it applied an entry (one awaiting its Shard snapshot refuses). Only once every Replica asked so refuses does the Shard fail by the default policy or `allow_partial`'s, so a Shard none of whose Replicas is reached still adds nothing. Each Shard answered stale is listed in `failover` with its Replica, the age of the youngest Confirmation its view covers (a Replica now keeps up to 64 past the bound, qualifying nothing by them, spaced by age within each Replica generation so that they span the bound at any probe interval (`thoth-ng-5eyq.26.2`), so `thoth_replication_confirmation_age_seconds` grows past the bound while no probe succeeds, `+Inf` only with none held since its start), null if none since its start, and its applied, indexed and Visibility Seqs. A round that may answer stale goes first to the Replica whose view covers the most Seqs, by the last hint its routing Node holds of it, one whose hint is within the staleness before any whose is older (a Replica heard of no more, such as the Primary Replica of before lost with the majority, likely does not answer), with this Node's own Replica first among those alike (`thoth-ng-5eyq.26.3`; before, the first Replica the route gave answered, however far behind another). Seqs are stamped alike on every Replica as it applies, so they compare across Replicas and Replica generations. A Replica restarted or installed again since its hint may cover less than the hint says. Pages: the token names the answering Replica as for any page, and the next page goes back to it, unflagged if it may answer fresh by then. The same work fixed `allow_partial`, which left a replicated Shard out as soon as the Replica it went to was not reached, though another would answer, and bounds the clauses round run again after a pass-over by half the time then left, not by the first round's bound, which a Replica not answering by it had spent. On 4 Nodes at a 5 s bound and a 200 ms probe interval, healed, a complete unflagged search came 0.35 to 0.40 s later when the Primary Replica had stayed up (two Data Replicas cut off from it), the next probe riding the next heartbeat, and 2.4 to 3.1 s later when two Data Replicas of three were cut off each alone, most likely the Replication group electing again first, as their failed elections raised the Primary term (six runs each).

Tested in `thoth-ng-5eyq.14` (INVARIANTS.md RS9 and RS10). The cluster simulation (`thoth-server/tests/cluster_simulation.rs`) gives each Shard three Data Replicas and a Search-only Replica, and a quarter of its client operations are text, filter, vector or hybrid searches sent through random Nodes, with `allow_partial`, `allow_stale`, both or neither. It runs at a 3 s bound, a 200 ms probe interval and a 100 ms clock margin, so Confirmations expire within a run. Its new steps stall a Primary Replica's or the Search-only Replica's Engine for 1 to 10 s; hold a Replica's indexing or its Visibility; delay a Primary Replica's probe answers by 0.5 to 2.5 s; cut a Primary Replica off together with its Search-only Replica past the bound while writes go on through the other Nodes; and keep the Search-only Replica or a Data Replica behind the purge until it installs a Shard snapshot, a third of those installs cut by a power cut at one of nine crash points. A model judges every answer. Each hit must be a value written to its key at the Seq it was acknowledged at. Nothing deleted, or written again within what the view covers, may be returned. An unflagged Shard may miss no write acknowledged more than the bound before the search was sent. Through one pinned view (a Shard answered by the routing Node's own Replica), every revision the view shows must be a hit: only a later delete or indexed put may have removed one early, never a put not indexed yet. Flagged answers are checked against their `freshness` entries. Too few searches answered under any policy fails a run, and a sweep fails if it never installed a Shard snapshot, never interrupted an install, or never judged a search through a cut-off pair. At the end, every Replica, those returned by a Shard snapshot or an interrupted install among them, must show the same documents, and its own text index and vector index, searched directly, must find them as the writes say.

Over 100 seeds of 40 steps on 4 Nodes, 11,701 searches were answered, besides those through cut-off pairs. No unflagged Shard missed a write older than 2.82 s: 14,271 writes were missed, all younger than the bound. Of the 8,238 Shards answered under `allow_stale`, 2,127 were flagged, in 848 runs of flagged answers per Shard; the longest run was 13 answers over 83 s, and a flagged Shard missed writes up to 72 s old. The default policy refused 9.0 % of searches, `allow_partial` 3.0 % and `allow_stale` 0.1 %. Before a fix in this bead, `allow_partial` refused 18.2 %, nearly all within 0.2 s: it left a Shard out as soon as none of its Replicas answered, so with every Shard out at once it answered 503 where the default policy waited and answered; it now waits as the default does (clustering design, partial results). Every one of the 21,604 answers was whole, so each was judged for the revisions its views show, and 81 % of the Shards were answered through a pinned view. Of the 5,756 searches through a cut-off pair sent past the bound and answered before the cut ended, 5,755 answered that Shard flagged and 1 was refused; none answered it unflagged. 158 of the 213 cuts judged a search. One seed failed: four requests sent near the run's end were not answered within 20 s, while no Node of the four seeds running logged anything for 10 s; it passed alone 3 times out of 3 (see the bead).

With five Catalog voters (5 Nodes, 40 seeds), no seed failed and 4,214 searches were answered. No unflagged Shard missed a write older than 2.83 s. Of the 1,845 searches through a cut-off pair past the bound, 127 left that Shard out, 1,713 answered it flagged and 5 were refused; none answered it unflagged. This is the case that the old design's In-sync set failed in `thoth-ng-6xc9.181`. A Confirmation needs a quorum of the Replication group, not of the Catalog, so the Catalog's voter count does not bear on it. That gap led to the restriction in `thoth-ng-6xc9.187`, and these runs found nothing that would keep the restriction for this design.

Fixed in `thoth-ng-5eyq.56`. On plexsrv, with a Shard's majority lost, each search by the default policy waited 27 s, nine tenths of its deadline, holding its place in the Node's search admission (`server.max_searches_in_flight`) the whole time. At 10 such searches a second the admission was full after about 45 s, and from then on every search sent to the Node was refused 429, `allow_stale` ones and those of other Collections included. Two changes fix it. First, a search asleep between rounds, waiting for a Replica to answer fresh, does no work, so it gives its place back while it sleeps and takes one again for its next round; if none is free then, it is refused 429 like any search the admission cannot take, unless its wait is over, when it is answered as past the wait. A search allowing stale results asks every Replica again at once, stale, before it sleeps, so while a Replica can answer it stale it is answered at once, the majority lost or not; it sleeps only once every Replica has refused even a stale answer. Second, a search now waits only about as long as an ordinary election takes: ten heartbeats and two probe intervals (12 s at the defaults), at most nine tenths of the deadline. The former Primary Replica's lease and an election timeout take at most 4 heartbeats each (7.5 measured), then the new Primary Replica's Confirmation up to a probe interval and the heartbeat its Read barrier rides, about 9.5 s; the last heartbeat and probe interval are a margin for a split vote or a loaded machine. The wait is the same whatever left the Shard with no Replica answering: refused as not fresh after a lost majority, refused as not eligible for another reason (a Codebook or a Schema not installed yet, a Search-only Replica still installing a Shard snapshot), or not reached while the Nodes holding its Replicas restart. Past it, the search is answered 503 `shard_unavailable`, with `Retry-After` only when a Replica of that Shard last refused it as not eligible, as one not fresh does; without it when none was reached or serving. A search with `allow_partial` whose last Shard still answers nothing is answered the same way at the same moment; before, it answered 503 without `Retry-After`. The wait is counted from the search's start, not from when the Shard lost its last fresh Replica. The routing Node knows a remote Replica only by its refusals, which carry no Confirmation age, and in a larger cluster it holds no Replica of most Shards. A per-Shard record learned from refusals would need rules to clear it, and an old record could cut short the wait of a later election. So during a prolonged loss each such search takes the election's wait to be answered, holding no place meanwhile. The number of searches waiting this way is capped apart, `server.max_searches_waiting` (1,024), from a search's first pause to its answer, and one past it is refused 429 at once (`thoth-ng-5eyq.26.2`: before, only their arrival rate times that wait bounded it); each still takes a place for each round it runs again, so a long loss against a small cap can still refuse some of them 429, and a round stuck on a hung Node holds its place for that round's whole bound. In `thoth-server/tests/freshness.rs`, with two Data Replicas of three cut off and a 30 s deadline, a search by either policy was answered 503, with `Retry-After`, after 10.4 s (a 200 ms probe interval), where it took 27.0 s before. Twice the cap's searches by the default policy, waiting on that Shard, were each refused while a search allowing stale results was answered, flagged, in 6 to 18 ms, and a search of a Collection without Replication groups was answered too; before, both were refused 429. A search sent as two Data Replicas cut off past the bound could reach each other again waited for them to elect and was answered fresh 0.7 to 3.2 s later.

Fixed in `thoth-ng-5eyq.64`. A search failed 500 when one Replica of a replicated Shard failed its round with an error of its own, though another Replica would answer: in the cluster simulation (seed 43), a Node's power cut while a search had a round on it answered `simulated crash`, and a real disk or Engine error on one Replica would fail every search routed to it. Now, in any round (the clauses, the rerank, the rescore or the fetch), an error that says nothing about the request counts as that Replica refusing: an internal or storage error, its Shard failed or unavailable there, its Node out of places for rounds, a call not reached or not answered. The search passes over that Replica for another, under the same wait and the same policies as a Replica not fresh: once every Replica has refused within the wait, 503, or the Shard left out with `allow_partial`, and `allow_stale` asks each again first. A Node whose own Replica's Shard failed still stops, and the search goes on to another Replica. An error of the request still fails the search at once (a query, a field, a definition not indexed, a pagination token), and a Shard without a Replication group fails as before. A definition one Replica has not built yet (`IndexNotReady`) passes that Replica over too, as another may have built it (`thoth-ng-5eyq.26.3`; before, it failed the search at once). Once every Replica has refused so, or every one reached has and the others were not reached, the search answers 503 `index_not_ready` at once, as a Shard of one copy does while it backfills. In `thoth-server/tests/freshness.rs`, a Replica's next search call, then its next fetch call, failing `internal`, inside its answer or whole, was answered by another Replica, by the default policy and with `allow_stale`; it answered 500 before.

The review of `thoth-ng-5eyq.64` found what passing over changed in the answers, and two of its changes are kept and two fixed:

- **An error every Replica returns alike answers at once.** Once each Replica of the Shard refused the search, its last refusal an internal error or a load shed, waiting mends nothing: the search answers at once as a Shard without a Replication group does, `allow_partial` and `allow_stale` set or not. That is 429 with `Retry-After` if any Replica shed load (its Node out of places for rounds, `TooManySearches` or `Overloaded`), as a client retrying later may find one with room; else 500, the internal error's cause logged. Each Replica is asked once. Before the fix, the search slept to the end of its wait, then answered 503 and lost the cause. A Replica not reached, or whose Shard failed or is unavailable there, may come back, so the search still waits for it.
- **The request's own errors say so.** A cosine query vector of zero length has no direction. The engine refused it as its own fault (`VectorError::BadQuery`): 500, and a search of a replicated Shard asked each Replica in turn. The Coordinator now refuses it first, 400 `invalid_request`, as the engine already refused a zero row of a MaxSim rescore. `SearchError::Unsupported` maps to 400 too, though the Server sends nothing the engine does not support. A Shard's writer stopped, seen through its vector index, is `ShardFailed`, as through its log, not an internal error.
- **Kept: a Node's own deadline in a later round answers 503.** A Replica answering `Deadline` in the rerank, the rescore or the fetch is passed over too, without `allow_partial`. Such a search answers 503 at the end of its wait, where it answered 504.
- **Kept: an internal error is the Replica's own, passed over for another.** The errors left as internal are each Replica's own: storage errors in its files, derived files or vector index, a Segment its definition does not cover, a stored payload that does not decode, a vector field it has no handle for yet. A deterministic Engine bug that every Replica hits still answers 500 at once, by the first point.

A Replica's internal error is logged at warn once per Replica per search, the repeats at debug. In `thoth-server/tests/freshness.rs`, every Replica of a Shard failing each search round `internal` answered 500, and every one refusing `TooManySearches` answered 429, each within half the wait, by the default policy and with `allow_stale`; both answered 503 at the end of the wait before.

A future read-your-writes option could return a per-Shard position with a write. A search carrying that position must also cover the supplied minimum in its indexes and Visibility, even if stale reads are permitted. Select a qualifying Replica, wait within the deadline or return a retryable response. This avoids a synchronous indexing barrier on every write.

## 7. Independent scaling and failure handling

### Increase search capacity from five to twelve Replicas

Start with five Data Replicas. To reach twelve Replicas, add seven Search-only Replicas. The same bootstrap procedure works for an individual replacement.

1. Record the new target in the Catalog and allocate distinct placements. The Shard's Primary Replica adds Search-only Replicas in a controlled sequence.
2. Reuse local state only after verifying the Shard incarnation and recoverable position. Otherwise install a consistent Shard snapshot as described in section 9.
3. Apply the committed stream in order. Detect gaps and duplicate delivery. After restart, resume from the recovered position.
4. Check the active Schema, Codebooks, index coverage, Visibility and quorum-confirmed freshness. Admit each Replica to routing when it qualifies.
5. To scale back to five, stop assigning queries to the seven Search-only Replicas, drain in-flight work and remove them through the Replication group. Reclaim local state only after confirming removal as described in section 9.

The Data Replicas stay at five and the majority at three throughout. Temporarily draining any Replica from search traffic requires no Membership change.

### Increase durability at fixed search capacity

With three Data Replicas and twelve Replicas, nine of the Replicas are Search-only Replicas. To move to five Data Replicas, choose two suitable Search-only Replicas across the required failure domains, verify durable catch-up and promote them through Raft's safe Membership change procedure. The new stable Membership has five Data Replicas and seven Search-only Replicas. The majority rises from two to three while the total stays at twelve. Index readiness by itself cannot qualify a Replica to vote.

### Expected behavior during failures

Assume a stable Replication group of five Data Replicas and twelve ready Replicas for the affected Shard before the event. The table describes individual Shard behavior. A complete Collection search depends on coverage of every Shard.

| Event | Writes and exact gets | Search |
|---|---|---|
| One or more Nodes holding its Search-only Replicas fail | Quorum and read authority unchanged | Route to remaining eligible Replicas. Capacity falls. |
| One or two Data Replicas other than the Primary Replica fail | Can continue with three communicating Data Replicas | Lose one or two searchable Replicas. |
| The Primary Replica fails with a majority available | Elect a Primary Replica. Resume writes after it can commit and apply. Exact gets require a new Read barrier and local application. | Use qualifying views while Confirmations remain valid. A new Primary Replica still catching up on indexing stays out of search routing. |
| Three Data Replicas become unavailable | No new commitment or fresh Read barrier | Existing evidence ages out. Then return an error, a permitted partial response or explicitly authorized and flagged stale results (section 6). |
| A majority of the Data Replicas is lost for good | None until an operator recovers the Shard from its best surviving Replica under a new Shard incarnation (section 9). Writes that only the lost Data Replicas held are gone. | Flagged stale results where permitted, then normal service from the recovered Replica. |
| All search views are rebuilding while a majority of Data Replicas can apply | Exact gets can continue. Ingestion follows backpressure. Index-dependent Delete jobs wait. | No complete search until each Shard has a qualifying view. |
| All Replicas of the Shard are unreachable | No quorum and no exact gets | No Shard contribution, even with stale reads enabled. |
| A Search-only Replica exceeds the retained Replication WAL history | No change to the Data Replicas | Rebuild from a Shard snapshot and replay before readmission. |

Losing a Data Replica removes both a vote and a searchable Replica. Losing an entire failure domain can affect many Shards at once. Size the surviving search pool for the throughput needed *after* that failure. A target of twelve healthy Replicas before a failure cannot guarantee twelve serving Replicas afterward.

## 8. Responsibilities that change

| Current responsibility | Proposed handling |
|---|---|
| Engine outside-commit mode and transitions back to local commit | Remove from the replicated Engine path. Deliver committed Batches only. |
| Holding speculative Batches and cutting back conflicting Canonical records | Keep speculative entries inside the Replication WAL. |
| Sealing around speculative Batches | Seal only the committed history the Engine has applied. |
| Computing the minimum durable Seq across the In-sync set | Use the Replication group's commit index. |
| Tracking uncertain In-sync admissions | Use the Replication group's Membership protocol. Track placement intent separately. |
| Selecting a replacement Primary Replica | Use the Replication group's elections. |
| Exact gets | Obtain a new Read barrier for each get or pending batch, then wait for local application and publication. |
| Retention pins and bootstrap | Use a pinned consistent export, durable Replication checkpoint, Shard snapshot installation by Replica generation and retained Replication WAL suffix. |
| Canonical compaction and index construction | Preserve their existing local responsibilities, subject to Shard snapshot and recovery constraints. |
| Search freshness and eligibility | Each serving Replica checks a recent quorum-confirmed position against its published indexes, Visibility and compatibility. |

Start from the group-commit implementation on `main`. Nothing of `feat/ha`'s code is carried over. Keep Membership decisions and speculative records out of the Engine writer. Supply the writer with committed Batches, their Raft identity and the deterministic inputs it needs for replay.

## 9. The integration work that remains

### Raft indexes, Thoth Seqs and replay

Keep the two numbering schemes independent. One Raft entry can represent an entire Thoth Batch.

```text
Raft index 100  →  Thoth Seqs 1000–1014
Raft index 101  →  Thoth Seqs 1015–1028
Raft index 102  →  Membership change, no document Seqs
Raft index 103  →  Thoth Seqs 1029–1037
```

### Deterministic application and Op ids

All Replicas must derive the same document identities, outcomes and next Seq from the same committed prefix. Their Packs and Segments can differ physically under ADR-0018.

- **Assign Seqs at apply.** Replicate the Batch frames without assigned Seqs. Each Replica checks the Op id and stamps an accepted Batch from the same next Seq, as the writer on `main` does with `restamp_frame_seq`. A matching duplicate returns its recorded outcome and consumes no new Seqs. Reusing an unexpired Op id for a different payload yields the same conflict on every Replica.
- **Replicate the time used by the Engine.** Today the writer obtains `BatchCommit::committed_at_ms` from its clock. For replicated Batches the Primary Replica supplies a proposed timestamp. At apply, take the maximum of that timestamp and the previous replicated logical time so a clock change across elections cannot move time backwards. Capture the result in the Batch and recovery state. It describes logical operation time and gives no evidence of quorum freshness or actual wall-clock commit time.
- **Decide deduplication in log order.** Two attempts can both reach the log during a change of Primary Replica. Evaluate expiry against the same replicated time and retention policy at every Replica. Replicate or version every policy input that can change the result. On `main` the retention period, `log.op_id_retention`, is each Node's own Engine setting. Local admission may coalesce requests, but the committed decision must remain deterministic.
- **Use the same expiry rule everywhere.** Carry it through `OpDirectory::admit`, lookup, `sweep`, compaction of expired Batch metadata, directory rebuild, Shard snapshot restore and replay. A fast local clock must never erase an Op id another Replica still needs. Nor may the Replica's own clock: whatever removes an Op id, the sweep, compaction of expired Batch metadata and a rebuild skipping expired Packs, judges expiry at the logical time of the durable Replication checkpoint, not of the live Applied position. A reopen applies again the entries after its durable position, each at its own earlier time, and a duplicate among them must still find its Op id (`spec/recovery`). Admission and lookup judge at the entry's own time. Each entry carries its own retention period, and an Op id expired for one entry stays expired for every later one, whatever retention it carries: every site judges against the highest of each Batch entry's logical time less its retention, which only grows, kept in the Replication checkpoint and, past it, rebuilt from the Replication WAL's entries. Keeping a record longer than that never changes an outcome; dropping it earlier would let a later entry with a longer retention find it on one Replica and not on another. An idle Shard needs no entry to advance time. Expiry changes an outcome only when the next write is applied, and that write carries a timestamp. Until then every Replica keeps its expired Op ids a little longer. Preserve the time and policy across changes of Primary Replica.

The client deduplication window can expire. Crash recovery must still recognize a Batch already durable in the Canonical log.

### Two complementary records of applied progress

**Record the Raft log id in each replicated `BatchCommit`.** A trailing optional field, following the compatibility pattern of `DeleteDocKeys::live_count`, associates the Batch and its Seq range with the entry in the same Canonical sync. The unreplicated path can omit the field. If the process stops after the sync but before directory publication, recovery can finish the work using that identity.

**Also publish a durable Replication checkpoint with the Manifest.** In the example above, a crash after index 102 leaves the last document Batch at 101. Reopening from that Batch alone misses the new Membership. No-ops and duplicate Op ids can likewise advance Raft without creating a Batch. Compaction can eventually remove entire Batches. A Replication checkpoint covers the whole applied prefix, including those cases.

A conceptual Replication checkpoint for a replicated Shard contains the following fields. The exact encoding remains a prototype decision.

```text
ReplicationCheckpoint
    shard_incarnation
    last_applied_log_id       full Raft identity, including term and index
    last_applied_seq          last document Seq covered by that prefix
    membership                stored membership and its own log id
    logical_time_ms           replicated time of the last Batch entry
    op_ids_expired_through_ms replicated time every Op id committed at or before is expired by
    policy_version            deterministic apply and retention rules
```

Advance applied progress for **every** committed entry and update the Membership when it changes. Publish the Replication checkpoint with a recoverable cut of Canonical state and directory progress. A Replication checkpoint can lag the live Applied position if all intervening effects and metadata remain recoverable. This permits batching without adding a separate sync for every entry.

On restart, open the selected Manifest and Replication checkpoint. Reconcile complete `BatchCommit` records after that cut with the retained Raft history. Recover already durable effects exactly once, finish directories as needed and reconstruct metadata-only progress from the committed suffix. Replay missing committed effects in order. The Applied position is that of the last complete `BatchCommit` after the cut, or the Replication checkpoint's when there is none. The Membership is the Replication checkpoint's, replaced by the last Membership change the Replication WAL holds up to that position. If the evidence cannot establish a consistent prefix, stop serving and recover from a verified Shard snapshot. The recovered Engine state, reported OpenRaft `applied_state` and Membership must agree before the Replica resumes service.

Publish a newer durable Replication checkpoint before Canonical compaction removes the only evidence needed for replay. Keep every Replication WAL entry after the durable Replication checkpoint: a reopen rebuilds the Membership from the entries between the Replication checkpoint and the last `BatchCommit`, and applies the rest again. Purge only through the durable Replication checkpoint, never through the live Applied position, and only when Shard snapshot catch-up remains possible. OpenRaft asks for a purge after each Shard snapshot, so the log store defers a purge past the durable Replication checkpoint until a newer one is published.

Apply an entry only once the Replica's own Replication WAL holds it durably. OpenRaft 0.10.2 lets the state machine apply a committed entry before the local log store flushes it (`storage/helper.rs`), so a power cut can keep a Batch in the Canonical log and lose Replication WAL entries before it, a Membership change among them. The reopen then cannot rebuild the Membership. The state machine waits for the store's flushed position, which adds no sync.

The Replication checkpoint and the per-Batch id solve different crash cases. `spec/recovery` checks these rules with TLC.

### Snapshots and recovery

**Build a consistent export.** Reuse Stage 1b's `Shard::export`. It captures a Manifest retention pin, a fjall database snapshot and a committed Seq under the Visibility turn. Coordinate that cut with Raft application so the export also identifies the matching log id, Membership, logical time and policy. Include the referenced files, the required committed Canonical tail and the Shard's PK, Ops and Visibility keyspaces. Validate their progress against the Replication checkpoint. A directory copy alone misses state held in the shared database.

Pinning immutable files can make capture cheap. Keyspace scans, copying, checksum verification, retaining old files and making the result recoverable still consume time and space. Independent Pack construction means a receiver may need a full replacement. Measure capture, transfer and installation separately.

**Install by switching generations.** Keep the previous recoverable Replica generation intact throughout preparation.

1. Stage the incoming files and Shard-specific fjall keyspaces in an isolated Replica generation. Verify checksums, identity, Replication checkpoint, Membership and all positions before replacing anything live.
2. Persist the replacement data and metadata. Atomically and durably select the new Replica generation, then publish its live handles. Return success only when Engine state, OpenRaft applied state and current Shard snapshot agree.
3. On restart, follow the durable selection. If publication had an uncertain outcome, preserve both possible Replica generations and report the failure until recovery resolves the selection. Release the old one only after readers, builders, transfers and database handles have finished with it.
4. Resume committed replay and re-establish search eligibility. If staging space is insufficient, defer installation or allocate a fresh placement. Budget for both Replica generations and the Replication WAL during the transition. The extra space is one Shard's size for each installation in progress on a Node, so pacing installations bounds it.

Built in `thoth-ng-5eyq.9` (INVARIANTS.md RS7). Replica generation 0 is the Shard directory, under every Shard's names; a later one lives in `gen-<g>` beneath it, with keyspaces of its own, and the Replication WAL belongs to none. The transfer is staged in a file beside the Shard directory; once whole, the receiving end imports it into the next Replica generation, opens it, checks it and has the Node build its host over it, before openraft takes it, so a full disk, a failed check or a host that cannot be built is a refusal the sender retries, the old Replica generation untouched. The disk must hold twice the transfer, an eighth more and 64 MiB, before staging and before importing, or the transfer is refused before anything is written. A full disk that check misses is met inside fjall at worst, which poisons its whole Database on a failed journal write or flush, every Shard of the Node with it; that is a storage failure, which stops the Node. openraft's install then writes the Node's selection record, kept outside the Shard directory (written beside, synced, renamed, directory synced), swaps the Shard the Replica serves, puts the Node's host over it in place of the old one, which cannot fail, and purges the Replication WAL. A restart opens the Replica generation the record names and removes every other. The old Replica generation is removed off the runtime's threads once its last handle goes; a search holding its host reads it whole, and one that finds its host behind the Replica's generation is refused retryably. Between Nodes, the Shard snapshot crosses the Node transport in chunks of about 1 MiB, one in flight, each carrying the sender's vote: a first chunk under a vote behind the receiver's stages nothing, a chunk that is not the next of the transfer staged is refused, and a transfer idle for a minute or whose Replica stops is dropped. The whole transfer is still staged before the import, so an install needs room for the staged transfer and both Replica generations at once: a 100 MB Shard peaked at 354 MB on disk, against 144 MB before and after.

Slow Secondary Replicas now catch up through Raft. Local Canonical compaction still respects recovery evidence and Shard snapshot pins, but a Search-only Replica behind the retained Replication WAL can take a fresh Shard snapshot without holding Canonical history indefinitely.

### Placement, Moves and Collection-wide gates

The Catalog specifies desired placement and Collection-wide definitions. It cannot authorize a former Primary Replica, bypass the Membership or prove that local state is safe to delete. Reconciliation must tolerate retries and interrupted changes.

- **Moves.** For a Data Replica, add the new Replica without a vote, verify catch-up, make it a Data Replica and remove the old one through a safe Membership change. Transfer the role of Primary Replica before planned removal if needed. For a Search-only Replica, bring the new one into service and drain the old one. Retain Stage 1b's Hand-over for unreplicated Shards.
- **From one Replica to a Replication group.** Preserve the Engine path on `main` of a Shard without a Replication group for an unreplicated Collection, with one Replica per Shard for data and search. When replication is enabled, fence the old Primary Replica, drain accepted work, capture a durable cut and bootstrap one authoritative Replication group from it. Record the transition durably so a restart cannot reactivate a competing Primary Replica. Adding Search-only Replicas to one Data Replica also requires a Replication group and gives no write availability through that Data Replica's failure.
- **A Replica removed while cut off.** A disconnected Replica cannot infer its removal. Reclaim its state only after confirming that the Catalog no longer places that Replica (a Search-only Replica: that Replica incarnation) and the Replication group's committed Membership no longer includes it, consistent with CL8. Fence old Replica generations during replacement.
- **Schema activation.** For every Shard, require its Primary Replica and a configurable minimum number of indexed Replicas to report the candidate definition `Active`. Count the Primary Replica once within that minimum. Activate at Collection scope only once every Shard passes. Recheck the Primary Replica and the Replica generation during the transition. Continue to exclude incompatible Replicas from routing after activation, including a newly elected Primary Replica. Choose the minimum from the required serving capacity and failure budget.

Built in `thoth-ng-5eyq.26.11` (INVARIANTS.md PL5) for Schema activation. An alter of a replicated Collection is served. Each Node reports, per Shard and per Replica it holds, the pending definitions that Replica holds `Active` (`ShardIndexesActive`), keyed by the Replica's id in its group (its Node's id for a Data Replica, its Replica incarnation for a Search-only Replica) and carrying its Replica generation. The Catalog records no Primary Replica for a replicated Shard, so the report proves that part itself: a Data Replica that is the Primary Replica at a term above the one recorded adds that term, and proposes it only once a lease read confirms the role and the metrics read after still show it leading at that term. Applying the report refuses a Replica the Shard does not place, a Replica generation older than the one recorded (a newer one replaces that Replica's set), a claim from a Search-only Replica, at a lower term than the one recorded, or from another Replica at the same term. The Catalog stores the sets per Shard and the latest claim, a term and a Replica, both dropped once nothing is pending. What a Replica reported goes with it when it leaves the Shard, as a Data Replica's id is its Node's and may come back under an empty Replica; a claim of it keeps its term, naming no Replica. A definition activates once, on every Shard, the Replica recorded as Primary Replica holds it and at least the activation minimum of the Replicas the Shard places now hold it, the Primary Replica counted once among them. The minimum is the Collection's `activation_replicas`, set at its create, 1 to its Replicas per Shard; not set, a majority of its Data Replicas, the same failure budget as its writes, which leaves at least two Replicas serving the definition once it activates. It is at most the Replicas the Shard places, so a Search-only Replica removed during an activation is waited for no more, and a Replica lost or replaced counts no more. A Node has one report in flight per Shard and four in all, and a Shard's next waits after a failure. While a definition is pending each Node looks again: a Replica newly elected Primary Replica claims its higher term, and one at a new Replica generation reports its set again. Routing keeps a Replica without a definition from a search that reads it: one still building it refuses with its readiness hints (section 6) and is passed over, as is one whose Node has not applied the alter yet, whose `not_indexed` a replicated Shard's round takes as `index_not_ready`, since the routing Node checked the field against its own Catalog first; a Shard of one copy still answers 400. Not yet (`thoth-ng-5eyq.26`): between an election and the new Primary Replica's claim, the deposed one's claim still counts, routing still passing over the Replicas that do not hold the definition; a Replica's new Replica generation counts its old set until its Node reports again; no alter changes `activation_replicas`.

### The Catalog's record of a Shard and routing

On `main` the Catalog records, for each Shard, its Placement, Primary Replica, Primary term and In-sync set. Every op for a Primary Replica carries that Primary term, and a Node that does not hold it refuses, naming its Catalog version. For a replicated Shard the Catalog records only the desired Data Replicas and Search-only Replicas. The other three fields are not kept, and every reader of them needs an answer for a replicated Shard: write and search routing, the shard service's checks, the Trainer, Schema activation, Delete jobs, Moves, reset and drop.

A Replica that is not the Primary Replica refuses with the Primary Replica it knows and its Primary term. The caller keeps that as a hint, and a Node holding no Replica asks one of the Shard's Data Replicas. Such a Node hears of a new Primary Replica only from a refusal. It gives up a call that is not answered once it has waited the longest election timeout, and asks the next Data Replica (`thoth-ng-5eyq.26.3`), once an op, so that a Primary Replica slow, not lost, is not sent the op again each election timeout. A new Catalog change, message or field is proposed only at or above the cluster level of the release that adds it. For replicated Collections that release is 0.0.4 (`Level::REPLICATION`, the same release as `Level::HEARTBEAT`): below it, a create with `data_replicas` above 1 or `search_replicas` above it is refused, 409 `level_refused`, at propose and at apply, as are a replicated Collection's Codebook, `SearchOnlyLost`, `SearchOnlyRemoved`, `ReplaceDataReplica`, `ReplacementEmpty`, `DataReplicaReplaced` and `ShardIndexesActive`; no `GroupCall` is sent, a Node answers `NotPrimaryReplica` as `Misrouted` and `NotEligible` as `ShardUnavailable`, and a search carries no `stale`, `hints`, `confirmed` or `failover`. As the level never goes down and a Node of an earlier release neither joins nor starts once it is set, a Catalog holding a replicated Collection is always at or above that level: the send-side gates guard against a Catalog no cluster reaches. Nothing that waits on a Shard's quorum or disk runs under the Coordinator's `changes` lock or on its reconcile thread.

### Intent in the Catalog, Membership in the Replication group

The Catalog holds the desired placement. The Shard's Primary Replica compares it with the Replication group's committed Membership and makes one change at a time. It reports each completed change to the Catalog.

- **Replacing a Data Replica lost for good.** The Catalog replaces the lost Node in the desired placement, by an operator's call at first. The Primary Replica adds the new Replica without a vote and lets it catch up. One Membership change then makes it a Data Replica and removes the lost one, which OpenRaft's `change_membership` carries out through a joint configuration. Where a caught-up Search-only Replica exists, promote it at once and add a new Search-only Replica afterwards. Never remove first: a Replication group of three Data Replicas reduced to two tolerates no further failure.
- **Draining and removing a Node.** Each Data Replica on the Node is replaced the same way, after a transfer of the Primary Replica's role where it holds it. A Search-only Replica is replaced or simply removed. The Primary Replica reports each removal once the Membership change has committed. Only then does the desired placement stop naming the Node, so `Catalog::removable` remains a check of the Catalog alone.
- **The Catalog's recovery call.** A recovery takes lost Nodes out of the cluster, and its change takes them out of every desired placement too. A Replication group that still has a majority then replaces its lost Data Replicas as above. A Replication group without one needs the recovery described next. A recovery can lose recent Catalog changes. That cannot lose a committed write or authorize a former Primary Replica, because the Catalog holds intent and the Replication group holds the Membership.

Built in `thoth-ng-5eyq.10` for Search-only Replicas (INVARIANTS.md RS8). A create takes `search_replicas`, at least `data_replicas`, refused above a `data_replicas` of 1 (a Replication group of one is not run yet). The Catalog places the Search-only Replicas on Nodes not draining that hold no Replica of the Shard, the fewest first, beside the Data Replicas in the Placement, and records each with its Replica incarnation: an id derived from the Collection, the Shard, the Node and the Catalog version that placed it, its id in the Replication group in place of its Node's. The Primary Replica's task beside each Replica (`groups::keep_membership`) makes one change at a time, each once the last committed: it removes the Search-only Replicas the Catalog does not place (a Replica incarnation rebuilt since, a draining Node's), reports a draining Node's removal to the Catalog (`Change::SearchOnlyRemoved`, refused unless the Node drains), then adds one missing (`Raft::add_learner`) once every Search-only Replica it holds reached the entry that added the last one, or after 60 s. A Node whose Search-only Replica lost its state (its Replication WAL gone, as RS7 tells it) commits `Change::SearchOnlyLost`, which gives the Replica a new Replica incarnation; it then removes what is left and opens the Replica empty under the new one, which the Primary Replica adds and sends a Shard snapshot. A new identity, not the old one emptied, though the Primary Replica lets a Search-only Replica's log revert (`Trigger::allow_next_revert`) for one that lost its keyspaces and selection record with its Shard directory and so starts empty under its old one. A Node that holds the state of a Replica the Catalog no longer places stops it, then removes the state only once a Data Replica, confirmed as the Primary Replica by its lease, answers that the committed Membership holds none but the Data Replicas and the Replica incarnations placed on other Nodes, and removes the Collection's files only once no Shard of it holds state there. Each of these waits on its own thread or on the Replication groups' runtime, the look at a Search-only Replica's files included, and tries a failed step again after a longer wait each time. A drained Node's Search-only Replica is removed, not replaced.

Built in `thoth-ng-5eyq.26.7` (part C7a) for Data Replicas (INVARIANTS.md RS8, PL2). A Data Replica on a Node draining, or out of the cluster after a recovery, is replaced, never removed first; the operator's call is the drain, for a Node lost for good still in the cluster too, and a recovery needs none. The Primary Replica proposes `Change::ReplaceDataReplica`, and the Catalog chooses the replacing Node alike on every Node: one not draining that holds no Replica of the Shard, the fewest Replicas first, the lowest id breaking ties, else one holding the Shard's Search-only Replica, which it then places no more. It records the pair in `ShardRange::replacements`, one per Shard at a time, with the replacing Node outside the Placement. That Node commits `Change::ReplacementEmpty` once it holds no state of the Shard, after reclaiming its Search-only Replica's where it held one, and only then joins the Placement. A Node restarted in between opens nothing of the Shard, and the Replica it opens afterwards, under its Node's id, never opens over another incarnation's state, which nothing on disk would tell apart. The Primary Replica adds that Replica as a Search-only Replica, sent a Shard snapshot as any. Once it holds the entry of the Membership's last change and is within 256 entries of the Primary Replica's last (four of the Replication transport's batches: a Replica keeping pace with steady writes is behind by the batch in flight and the entries appended while it travels), one change through `Replica::change_data_replicas` makes it a Data Replica in place of the other, through openraft's joint configuration, the role of Primary Replica handed over first where the Replica leaving holds it. Once that commits, `Change::DataReplicaReplaced` makes it a Data Replica in the Catalog and takes the other out of the Placement. Only then is a drained Node removable, which `Catalog::removable` checks alone; it also refuses a Node that replaces a Data Replica. A replacing Node that drains or leaves the cluster before it is a Data Replica is taken out of the Membership and the change proposed again, which chooses another; the proposal names the Node it read as replacing, none for a first, and the Catalog refuses it unless the Shard still lists that one, so a proposal read from an earlier Catalog never chooses a Node in place of one chosen since. Before either proposal the Primary Replica confirms its role with a lease read and looks at its metrics again, proposing nothing if the step changed: one deposed and not told yet, its metrics older than its successor's promotion of the replacing Node, would otherwise have the Catalog choose another Node the group no longer needs. A Catalog recovered without some of its committed changes can still list a Data Replica the group replaced already by a Node it no longer lists; the Node it lists then replaces that unlisted one, as it would the other, never added beside it, and a report of a replacing Node the lost changes never placed places it, the Catalog following the group's committed Membership. A Node replacing a Data Replica never counts a Replica under its own id as kept when it reclaims state of the Shard, so it never reclaims a Data Replica's. Not yet: a caught-up Search-only Replica is reclaimed and its Node's Replica added afresh, not promoted in place, and no Search-only Replica is placed anew afterwards (`thoth-ng-5eyq.26.7` part C7b); a replacing Node that is merely down, still in the cluster and not draining, holds its replacement until it returns.

### Lossy recovery under a new Shard incarnation

A Replication group that has lost a majority of its Data Replicas for good can neither commit nor change its own Membership. One operator call recovers the Shard and accepts the loss, as `ResetShard` and the promotion of a Move's destination do on `main`.

1. The call names the lost Nodes and is refused while any of them can be reached, by the same check as a reset. Unconfirmed, it stops before the change and reports what it would keep.
2. It asks every reachable Replica, Data Replica or Search-only Replica, for its last log id and chooses the highest. That Replica holds every committed entry any survivor holds.
3. One Catalog change makes that Replica the Shard's only Data Replica under the next Shard incarnation.
4. The Replica applies its whole Replication WAL, publishes a Replication checkpoint and starts a Replication group of one under that Shard incarnation. Every acknowledged write it holds is kept. A write it holds that was never acknowledged is kept too, and its client's retry under the same Op id finds it.
5. The Primary Replica then restores the Data Replicas and Search-only Replicas the Collection asks for, as in the previous section. The other survivors are rebuilt from it.

The Replication group's identity on the network includes the Shard incarnation. A Replica of an earlier Shard incarnation is refused, and removes its state when it returns. A Replica never follows a Catalog that names a lower Shard incarnation than its Replication checkpoint holds, which covers a Catalog recovery that lost the change. When no Replica survives, the same call opens empty Data Replicas under the next Shard incarnation, as a reset does today.

Writes that only the lost Data Replicas held are gone. This is the one path where the Catalog decides a Shard's Membership. It is confined to an operator's call, declared lossy and fenced by the Shard incarnation. Unlike the Catalog's own recovery it needs no hand-written Raft state, because an authority outside the Replication group is available.

### Codebooks

On `main` the Node holding the Primary Replica of the Collection's lowest-numbered Shard trains each Codebook, and the Catalog refuses a version from any other Node. For a replicated Collection the Trainer is the lowest Node id among the desired Data Replicas of that Shard, with the stand-in rule unchanged. Every Node applying the change can check this from the Catalog alone, and nothing is elected. The Trainer asks and samples each Shard at the Data Replica a readiness hint says applied the most, in one order for both, its own first among those alike or without a hint (`thoth-ng-5eyq.26.3`; before, its own, then the others by Node id). Every Node holding a Replica, Data Replica or Search-only Replica, installs the version the Catalog names.

Codebooks stay out of the Raft history. They shape only each Replica's own indexes, which ADR-0018 already lets differ. A Replica holding neither the version named nor the one just before it is not eligible for a vector search (section 6), one just installed from a Shard snapshot included.

Built in `thoth-ng-5eyq.19`. An install writes the Codebook file and publishes a manifest naming it, as a Segment build does: derived state of that Replica alone, never a Batch, so the Engine still sees committed Batches only. A Replica holding the version its Node's Catalog names, or the one just before it, is eligible for a vector search, so a retrain stops no search while each Node installs the next version, as on a Collection without Replication groups. One holding none while a version is named, or two or more behind, refuses a search's round reading that vector definition, saying so (`NotEligible`). The routing Node asks the next Replica, and answers 503 with the refusal past the wait of section 6; a search with `allow_partial` leaves that Shard out. Each Node's Codebook look installs the version named on every Replica it holds below it, whatever opened or installed that Replica, so a Search-only Replica needs nothing more.

### Drop, planned stops and a Replica that cannot open

- **Drop.** The Catalog drives it as today, with no Membership change. Each Node holding a Replica stops it, removes the Shard's files, keyspaces, Replication WAL, vote and Replication checkpoint, and reports. A Collection id is never reused, so a late message finds no Replication group.
- **Planned stop.** Before it stops serving, a Node stops standing for election and transfers the role of each Primary Replica it holds, in the time a planned stop already allows for requests in flight. A rolling restart then pays no election timeout for each Node. It does leave the Primary Replicas uneven: of three Nodes, the last one restarted holds none. Measure the skew before adding a rebalance. Built (`thoth-ng-5eyq.18`): the hand-over begins as the Node stops serving (`Groups::leave_all`), the most caught-up Data Replica first, and goes through `Replica::hand_over`, which first waits for the target to acknowledge a heartbeat sent after the call: openraft 0.10.2 starts a restarted Raft with no flushed log id, the target refuses the hand-over until an append flushes one, and the Primary Replica sends no heartbeat while it hands over (`thoth-ng-5eyq.30`). Each Data Replica is tried for 5 s, and all hand-overs together for 10 s, which the close waits for 11 s at most: each wait inside a hand-over is bounded, openraft's calls included, which wait while its API channel is full. Taking the role is up to five Replication WAL syncs one after the other, each waited on by its Replica's Raft (the target's of its log and of its vote, a Data Replica's of its grant, the target's of its vote once granted, the Primary Replica's of that vote), and no Engine apply: under 1 s on a quiet machine, up to 4.0 s on a loaded one, where 2 s gave up 13 of 101 hand-overs (`thoth-ng-5eyq.75`). A target whose syncs take 1.25 s each takes the role in 2.7 s, and does with its Engine held on its disk too (`thoth-server/tests/replication.rs`). Past that the Node stops all the same and the Replication group elects. At cluster level 0.0.4 and above, the Primary Replica first asks each Data Replica whether it takes the role (`GroupMessage::TakesRole`), within 1 s and the planned stop's bound, and passes over at once one that does not say yes: a Node whose own planned stop began refuses, and refuses a hand-over naming it too, so two Nodes stopping at once never hand the role to each other, and the last Node of a full shutdown, the others gone or leaving, waits out no hand-over (`thoth-ng-5eyq.26.14`); below that level, every Data Replica is tried as before. A Node that begins to leave between its answer and the hand-over refuses the hand-over, which the Primary Replica waits out to its 5 s before its group elects (a shortcut, `thoth-ng-5eyq.78`). Its Replicas then stop together, each on a thread of its own (`Groups::stop_all`), so on slow storage the stop costs the slowest Replica's, not their sum (`thoth-ng-5eyq.52`). The replicated Shards' part of the close is cut at 20 s from its start (`coordinator::CLOSE_WITHIN`, `thoth-ng-5eyq.68`; 10 s until the owner's decision of 2026-12-25): the wait for the hand-overs, each Replica's stop and its Shard let go of, and the Shards' closes. A Replica that stops gives up a Shard snapshot it imports at the next record read, its Replica generation removed, where its Node waited up to 30 s for the import to let go of the Replica's Shard. Each replicated Shard closes on a thread of its own as soon as its own Replica let go of it, its writer draining, so a Shard still held costs only itself. A Replica whose Shard is still held at the bound, or a Shard still draining, goes on alone: cut short by the process's end, it reopens from its Replication WAL as after a crash (RS4), and an import cut short is a Replica generation its selection record does not name, removed at the next open (RS7). Not bounded, as before: a Shard without a Replication group drains whole, a Move's pin publish under way ends, and the process's exit waits for any task held on its disk, an import's or an Engine apply's (a shortcut, `thoth-ng-5eyq.26`). Three Nodes in one process restarted one after another, each down 4 s, under one client's writes and gets: every Primary Replica each Node held is handed over, no call fails, and the longest write takes 0.7 to 1.7 s, against 6.3 s when nothing is handed over, two draws of the 3 to 4 s election timeout. A former Primary Replica back within the election timeout takes its role back at once (openraft's `enable_leader_restore`), so a quick restart hides the cost of a stop that hands nothing over.
- **A Replica that cannot open.** A Node's id lives in its data directory, so a Node that returns on an empty directory is a new Node and holds no vote of the old one. A Replica whose Replication WAL is missing or damaged, while its Node's records say the Replication group ran there, does not start and never votes. The Shard is reported not open, and the Replica is replaced as a lost Data Replica. Built (`thoth-ng-5eyq.18`): a Shard whose Engine holds files but whose Replication WAL is missing, does not open, or ends before what the Engine applied is listed not open (`/readyz`), its Node is not ready, and its Replica neither runs nor votes; the replacement is not built. Its Collection dropped, the Shard is listed no more and the Node is ready again, with no restart. A Node that lost a Shard's whole directory, or whose Replication WAL directory was emptied with nothing applied, is caught by the Replica's durable selection record, kept outside the Shard directory (`thoth-ng-5eyq.9`): the Replica does not start, and is listed not open. Its rejoin under a new Replica generation is not built (`thoth-ng-5eyq.26`).

### Background mutations

The Primary Replica's Visibility worker resolves Delete jobs locally using the specified cut, Schema and indexes. If those inputs are unavailable, the job waits. Submit the resolved DocKeys and any other inputs needed to reproduce the mutation through the same Raft history as client writes. Preserve the job identity and progress across a change of Primary Replica so a retry produces one effect. Applying Replicas consume the agreed mutation. They can build Segments, merge and compact Packs independently.

### Backpressure

Use two separate controls.

1. **Bound replication and apply work.** Reserve ingest budget before proposing. Limit outstanding entries and bytes, including committed work awaiting Engine application. Release the reservation as the outcome is resolved and applied. Measure both queues so a stalled Engine or lost quorum cannot create unbounded work.
2. **Protect search freshness.** Initially retain the Primary Replica's local Ingest throttle from `main`. A newly elected Primary Replica whose indexes lag then slows ingest for the whole Shard until it catches up, even when another Data Replica is current. Stage 5 measures how long that lasts. If it is too long, transfer the role of Primary Replica to a current Data Replica as a planned step. Other Replicas leave normal routing independently when they fall behind. An optional Search-only Replica must never throttle all writes on its own. A future policy based on the size of the fresh serving pool would need an explicit capacity threshold.

Bound retention and pace concurrent bootstraps. A Search-only Replica outside the Replication WAL window takes a Shard snapshot. Adding seven Search-only Replicas must leave enough disk and network capacity for elections, replication to the Data Replicas and foreground writes.

### Distribution cost

At five Data Replicas and twelve indexed Replicas, the Primary Replica has four other Data Replicas and seven Search-only Replicas, **eleven outbound replication streams per Shard**. For a payload rate of B bytes per second, direct delivery to the Search-only Replicas adds roughly 7 × B bytes per second before retries, compression, control traffic and Shard snapshots. Each Search-only Replica also writes a Replication WAL, stores Canonical records and builds indexes.

Measure the Primary Replica's bandwidth, the cost of quorum confirmations and the CPU, memory and I/O for twelve sets of indexes. Consider distributing Shard snapshots or built Segments through other Replicas only if these measurements identify a bottleneck and the transfer preserves the verified history and position.

## 10. How the alternatives compare

| Criterion | Current In-sync design | Vertical Paxos II-inspired design | Raft with separate Replication WAL |
|---|---|---|---|
| Single physical data log | Yes | Possible | No |
| Keeps speculative writes outside the Engine | No | Possible | Yes |
| Reuses an existing consensus implementation for data commitment | No | Requires custom integration and protocol work | Yes |
| Writable after one failure with two full Replicas | Possible with degraded operation | Possible with an available configuration authority and safe fencing | No with two Data Replicas |
| Custom distributed protocol work | High | Medium to high | Lower |
| Expected write amplification | Lower | Design dependent | Higher |

A hard requirement to keep writing with one survivor out of two Replicas would favor reconsidering the In-sync design. During degraded operation, newly acknowledged writes would have only one surviving Replica. In the selected Raft design, three full indexed Data Replicas are the minimum for continued writes after one failure. A Search-only Replica cannot supply the missing vote.

**Vertical Paxos II remains a distinct alternative.** An external configuration authority can prepare a new configuration and arrange state transfer before activation. Thoth could use the Catalog as that authority. The design would still need explicit rules for identifying the prior safe state, completing transfer, fencing former Primary Replicas and recovering interrupted activation. An expected epoch on a Catalog change, as in the 2026-12-15 plan, helps reject stale changes. It does not implement that whole protocol. The priority here is reducing custom protocol work, which favors using the Replication group's existing consensus implementation.

**Why exclude Replicas that vote without indexes?** Omitting indexes could save build CPU, memory and merge I/O. A recoverable one would still need Replication WAL persistence, document state, PK and Ops directories, Visibility state, compaction, network traffic and Shard snapshots. The Primary Replica also needs local indexes for Delete jobs and the Ingest throttle. Such Replicas would require a constraint on which may be the Primary Replica, a transfer of its role after elections or a separate protocol for these duties. Keeping every Data Replica indexed removes that work. A metadata-only witness or a Replica that votes holding only a Replication WAL would require a separate recovery and retention design.

Vespa's [serving scaling guide](https://docs.vespa.ai/en/performance/sizing-search.html) illustrates the resource savings available when fewer stored copies are indexed. Thoth deliberately accepts `search_replicas >= data_replicas`. Its independent scaling benefit comes from adding search capacity above the number of Data Replicas and changing that number within an existing pool of indexed Replicas.

## 11. Suggested component boundaries

| Component | Responsibilities |
|---|---|
| `thoth-format` | Stable record and file encodings, including the optional Batch log id and versioned Replication checkpoint representation. |
| `thoth-engine` | Deterministic committed Batch application, Canonical storage, directories, Visibility, indexing, compaction, consistent export and durable Replica generation selection. |
| `thoth-replication` | Replication groups, append-oriented Replication WAL, Membership, committed delivery, Read barriers, applied progress, replay and Shard snapshot coordination. |
| `thoth-server` | Catalog, Data Replica and Search-only Replica placement, recipient-side readiness checks, request routing, query coordination, Schema management and administration. |

OpenRaft is already present in Thoth. The existing Catalog log store rewrites its log as a whole, an intentional choice for infrequent metadata changes. Document ingestion needs an append-oriented storage implementation with suitable batching, sync and truncation behavior.

The pinned OpenRaft version, 0.10.2, provides `get_read_linearizer` with ReadIndex, Replicas without a vote (`add_learner`), `transfer_leader` for planned Moves, durability callbacks (`IOFlushed`) for batched Replication WAL syncs, application-defined snapshot data and pre-vote. Thoth must implement storage, durable publication, the Confirmation exchange and the mapping from read positions to visible search views. Measure the aggregate cost of timers, probes and replication streams across hundreds of Shards on one Node.

**Heartbeats.** A Shard's Replication group sends a heartbeat every 1 s, with an election timeout of 3 s to 4 s (owner, 2026-12-16, from spike `thoth-ng-5eyq.20`, branch `spike/thoth-ng-5eyq.20`, three Nodes in one process over openraft 0.10.2 and an in-memory network; it replaces the 5 s the owner started from earlier that day). It is tried first and raised if the CPU load measured with the real transport (`thoth-ng-5eyq.15`) asks for it. The time a Shard refuses writes and exact gets after the unplanned loss of its Primary Replica is two draws of the election timeout, not one: Data Replicas refuse a vote while the old Primary Replica's lease runs, and openraft's lease is the longest election timeout, so the first candidate fails and the next draw wins. At 500 Replication groups, a Node lost without warning has its 167 Primary Replicas replaced in a median 6.9 s, at most 7.8 s, each in one Primary term; 334 elections at once take as long as 34. At the 5 s heartbeat, with a timeout of 3 to 6 heartbeats, the same loss refuses writes for 45 to 59 s; at 1 s and 3 to 6 heartbeats, 10 to 12 s; pre-vote changes nothing. A timeout of 2 to 3 heartbeats is quicker (5.9 s at most) but lets a Data Replica miss barely one heartbeat. Idle, 1,000 Replication groups cost 6% of one core and 2,000 calls/s at 1 s (17% and 3,850 at 500 ms, 1.1% and 400 at 5 s), and a Replication group of three Rafts holds 230 KiB of heap and 25 tokio tasks, no thread of its own. A planned stop transfers the role of every Primary Replica the Node holds to another Data Replica in 6 to 40 ms, with no election, but only if the Node transport carries openraft's `transfer_leader` to `Raft::handle_transfer_leader`: its default drops it, as the Catalog's does by choice, and then every Replication group elects as after a loss. Each Raft takes its own seed in the seeded runtime: with one seed for all, every Replication group elects the same Node. Read barriers cost more than idle: each is one empty append-entries to each Secondary Replica, not batched with heartbeats or across Replication groups, and 1,000 barriers/s add 65 to 128 ms of CPU each second. Liveness for each pair of Nodes in place of each Replication group is not built: it would remove only the idle cost, neither the barriers' nor the election's two draws, and is measured again with the real transport (`thoth-ng-5eyq.15`). Not measured: spurious elections under load or a stalled disk, and the real transport's cost per call.

**Where the heartbeat lives.** The heartbeat is the Catalog's, one value for the cluster (owner, 2026-12-23, `thoth-ng-5eyq.61`): the Node that starts a cluster records its `server.replication_heartbeat`, and from then on that setting is only a new cluster's default; a Node joining, or restarting with another setting, runs the Catalog's and logs the disagreement once, as its first Replication group starts. An operator changes it with `PUT /cluster/replication-heartbeat` (`docs/design/api-layer-design.md` section 6.10), one Catalog change through the Catalog Leader, refused outside 1 ms to 60 s and below the cluster level 0.0.4. openraft 0.10.2 fixes `heartbeat_interval` and the election timeouts at `Raft::new`, and its `RuntimeConfigHandle` cannot change them, so a running Replication group keeps its timing and each Node takes a change up at its next restart, all its Replication groups at one timing. The Catalog makes that choice, one Node at a time, so that no report that lags can mislead a Node: as its first Replication group's Replica opens, and only then (a search's or a route's wait reads the timing the Catalog gives without deciding it), the Node proposes the timing it means to run (`HeartbeatInUse`, listed as `heartbeat_in_use` by `GET /cluster/nodes`), and `apply` accepts it only if it is safe with every other Node's committed timing, each beating no slower than the value the other's election timeouts are reckoned from (deterministic, no clock), and only when both values are 1 ms to 60 s, the heartbeat no longer than the other. The Node starts its Replication groups only once that commits; refused, it reckons again from the Catalog that refused it and proposes again. It proposes the Catalog's value alone where that is safe with every other Node's timing, and otherwise the shortest heartbeat and the longest value to reckon election timeouts, lease and step-down margin from, of the Catalog's and the others': so no Replica's election comes due between its Primary Replica's heartbeats whatever mix of Nodes runs, and two operator changes in a row cannot leave a Node on a timing another Node did not reckon with. The decision runs on the Replication groups' runtime, before the Replica takes its Shard's gate, never in the reconcile or under the Coordinator's `changes`, so no create, drop or alter sent through the Node waits for it, and a stop of the Replica abandons it (`thoth-ng-5eyq.79`). A Node no Catalog Leader answers within 10 s does not hold its Replication groups for the Catalog (2 s until `thoth-ng-5eyq.83`, which left a Node restarted under load on the widened timing, its commit late behind the Catalog election its Catalog Leader's stop called; 10 s is past a Catalog election, 1.5 to 3 s, with room, and its Replicas open up to that much later when none answers): it runs its committed timing widened by the one it proposed, the shorter heartbeat and the longer election value of the two, as the proposal may still commit; whatever another Node commits against either is safe with it, and it reports it once a Catalog Leader answers; it keeps it until its next restart, as openraft cannot change a running Replication group's timing (`shortcut`, `thoth-ng-5eyq.83`). A Node that committed no timing yet, as a Node that joins, asks until one commits it: its first Replication group waits, as placing a Replica on it needed the Catalog anyway. A Node leaving the cluster takes its timing out with it; one lost and never removed keeps holding the others to the pair until it is removed (`shortcut`, `thoth-ng-5eyq.26`). After one rolling restart the Node restarted last runs the new value alone and the others the pair, until their next restart: a lowered heartbeat fails over faster only after a second rolling restart. A Catalog without the value, of a cluster started before 0.0.4 or held below its level, leaves each Node at its own setting, as before. A Data Replica's election comes due only after openraft's lease and an election timeout, seven to eight heartbeats of silence, and a probe's Read barrier, a write's append and a get's barrier each reach every Data Replica as a heartbeat does: so a mismatch of the heartbeat of five times, at 100 ms and 500 ms, held no needless election even without the choice above, and one of ten times held one per rolling restart without it, with the probes slowed to 20 s and the client quiet (`tests/replication.rs`, `rolling_heartbeat_change`); with the pair rule taken away but the Catalog's check kept, the Nodes fell back on the widened timing and held none.

**Pre-Vote.** A Shard's Replication group runs openraft's Pre-Vote (`enable_pre_vote`, off by default): a Data Replica whose election comes due first asks the others whether they would vote for it, without raising its Primary term, and they refuse while they hear from the Primary Replica. Without it, a Data Replica cut off for close to an election timeout or longer deposes a healthy Primary Replica when the link heals, and the Replication group refuses writes and exact gets for about one more election timeout (`thoth-ng-5eyq.32`, found by the harness simulation). The spike measured no change to election time with it. A transfer of the Primary Replica's role skips it. The Node transport must carry `pre_vote` (`thoth-ng-5eyq.6`): openraft's default grants every Pre-Vote, which turns it off without a sign.

**Losing a quorum.** A Shard's Primary Replica that no majority of its Data Replicas has answered for a while stops being the Primary Replica, as the Catalog's Leader stops leading (INVARIANTS.md RG3, `raft::step_down`): openraft 0.10 never steps down on its own, and keeps such a Primary Replica until it hears of a later Primary term, its pending writes answered only by their callers' timeouts (`thoth-ng-5eyq.3`). Built with the cluster (`thoth-ng-5eyq.6`). It steps down after 12 s with no answer from a majority (`QUORUM_LOST_AFTER`), by the rationale of the Catalog's 10 s: three times the longest election timeout (4 s), past which a Data Replica that heard nothing stands for election already, and well above the slowest write measured (1.15 s). It is the smallest margin that meets that rationale, because a write pending on a Primary Replica cut off holds its caller that long before the routing Node sends it to another Data Replica under its Op id: of a 30 s request deadline, about 15 s are left for the retry, and a Node waits on one Data Replica at most half the time left before nine tenths of the deadline, so a shorter deadline still leaves time to ask another.

**Threads.** A Shard's Replication group adds no thread: 150 Replicas of 50 Replication groups ran on the Syncer's threads and tokio's (`thoth-ng-5eyq.3`). Its Engine does: each Shard has a writer and a seal thread, and a compaction and a Visibility thread while those run, about 300 threads for 150 Shards with compaction and Visibility off. With three Replicas of each Shard a Node holds three times as many, and at 1,000 Replicas on a Node that is 2,000 to 4,000 threads, which the heartbeat spike, with no Engine, did not count. `thoth-ng-5eyq.15` measures it; threads shared by a Node's Shards are the fix if it costs.

Keep `ShardHost::open` creating a Searcher, vector indexes and a DerivedWorker alongside each Shard for both Data Replicas and Search-only Replicas. Preserve the existing local Engine path for unreplicated Shards. The role distinction belongs in voting, the Primary Replica's role and placement. Both kinds of Replica use the same indexing and query implementation.

## 12. Prototype and decision criteria

### Agreed choices and parameters to measure

The prototype uses indexed Data Replicas, Search-only Replicas, committed-only application, fresh Read barriers for exact gets and quorum-confirmed bounded freshness for searches. Serving stale results requires explicit permission and a flag. Recovery combines Raft ids in `BatchCommit` with a durable Replication checkpoint and staged Shard snapshot installation. Collections without Replication groups keep their local path until replication is enabled.

Run the tests with explicit values for the freshness bound, probe interval, Schema activation minimum, ingest budgets and recovery space limits. Choose production defaults from the results.

### Quick enough to discard, sound enough to keep

The prototype has two purposes: to show quickly whether this design is simpler to implement, and to become the foundation of the implementation if it is. Four rules hold the balance.

- **Sound where it decides the answer or is hard to change.** The boundary (the Engine sees committed Batches only), the determinism rules, the shape of each on-disk record with its version and checksum, the invariants written down, the crash tests and the simulation are done properly from the start. A Shard without a Replication group behaves as on `main`, and every existing suite passes unchanged.
- **Quick where it is cheap to add later.** Golden fixtures, cluster-level gates, the API reference, operator calls, tuning and anything outside stages 1 to 3 wait for the decision. An operation not built is refused with an error that says so. One list collects what was deferred.
- **Every shortcut is marked.** A shortcut taken for speed carries a `shortcut:` comment naming its limit and when to lift it, so what a full implementation still owes can be listed at any time.
- **Cheapest evidence first, with a decision at each step.** Thoth's own two protocols, recovery across the two logs and the freshness rule, are modelled before they are coded. A seeded simulation runs over one Shard's Replication group in one process as soon as writes commit, and each later piece adds its failures to it. The owner decides whether to go on after the replication core, again after the cluster simulation, and at the end.

### Stages

| Stage | What to demonstrate |
|---|---|
| 1. Replicated writes and exact gets | Start with one Shard and three indexed Data Replicas. Demonstrate majority Replication WAL commitment, deterministic application, durable local acknowledgement and fresh Read barriers for exact gets. Issue a get immediately after a write and verify that a prior Confirmation cannot satisfy it. Drop the Collection, and restart the Nodes one after another by planned stops under a client's writes. |
| 2. Recovery | Crash around Replication WAL sync, Canonical sync, directory publication, Replication checkpoint publication and Shard snapshot selection. Include an intervening Membership change, a no-op and a duplicate without a Batch. Retry across an election near Op id expiry with skewed clocks, compaction, sweep and directory rebuild. Verify identical Seqs, results and Membership after recovery. Interrupt installation, exhaust staging space and recover beyond Replication WAL retention. |
| 3. Independent search | Add a Search-only Replica and rebuild it without changing the quorum. Isolate a former Primary Replica with that Search-only Replica while a majority commits elsewhere. Delay probe replies, restart Replicas, stall indexing or Visibility and lose quorum. Check expiration on the Primary Replica, another Data Replica and the Search-only Replica, plus error, partial and stale-result policies. Include a vector field whose Codebook every Replica installs. Repeat with five Catalog voters. |
| 4. Independent scaling | At five Data Replicas, scale indexed Replicas from five to twelve and back under load. Hold twelve Replicas fixed while promoting two Search-only Replicas to move from three Data Replicas to five. Check the Membership, acknowledgement latency and traffic admission at every step. |
| 5. Availability under load | Lose two of five Data Replicas including the Primary Replica. Elect a Data Replica whose index is behind, run Delete jobs, change Schema, stall a Search-only Replica and saturate ingestion. Verify bounded queues, exact gets, safe job resumption, activation thresholds and surviving search capacity. |
| 6. Optional optimization | Evaluate distributing built Segments if repeated index construction dominates costs. Preserve independent construction as the baseline. |

**Use stages 1 to 3 to decide whether to proceed.** Require deterministic outcomes and stable identities through crashes and retries, preservation of acknowledged writes within the failure model, no stale exact gets and no unflagged searches outside the stated bound. An isolated former Primary Replica must fail the read checks even if a Search-only Replica can still hear it. A failed Shard snapshot installation must leave a recoverable Replica generation. Stages 4 to 6 assess capacity, operating cost and potential optimizations.

Judge the prototype with a seeded failure simulation and a reference model written on its own branch, beside the crash and process-kill tests `main` has. Check acknowledged writes and exact reads. Judge searches by the confirmed position, its age at view selection and the actual indexed and visible coverage. Report any change in client guarantees explicitly. The prototype is a start from scratch: nothing of `feat/ha`'s code is carried over, and Stage 2's bugs are not counted beside the prototype's.

Before implementation, estimate the effort through stage 3 and separately through release, with the indexed Data Replica model, the recovery work and the operations of section 9 included.

Compare the prototype with a Collection without Replication groups on `main`, on the same hardware and workloads. `feat/ha` is not measured: it is incomplete, so its figures would not be an accurate comparison.

| Measure | Decision it informs |
|---|---|
| Write throughput and p50/p99 acknowledgement latency | Whether the second durable write is affordable. |
| Exact-get throughput and p50/p99 latency in steady state | Cost of a Read barrier for each get or pending batch, against a Shard without a Replication group. |
| Disk bytes written per ingested byte and peak disk occupancy during an interrupted install | Cost of Replication WAL retention, group commit, Replication checkpoints and overlapping Replica generations. |
| Time to resume writes, exact gets and complete searches | Which availability guarantees the design actually meets. |
| Recovery after a short outage and after Replication WAL truncation | Whether replay and Shard snapshot installation are practical at Thoth's data sizes. |
| Idle CPU, memory, network traffic and elections across many Shards | Whether independent Replication groups remain practical at the target scale. |
| Crash and partition tests with compaction, Delete jobs and searches enabled | Whether the Engine preserves acknowledged writes, stable identities and the promised read semantics. |
| Search throughput, p99 latency, CPU, outbound bandwidth and indexing lag at 5, 8 and 12 indexed Replicas with five Data Replicas | Marginal benefit of zero, three and seven Search-only Replicas at the same quorum size. |
| Probe latency, Confirmation age at view selection, Visibility lag and fraction of refused or flagged searches | Whether the configured freshness bound is achievable under normal load, partitions and rebuilds. |
| Write latency, Membership and full-query coverage during search scale-out, failure and rebuild | Whether search scaling leaves the write quorum and acknowledgement latency unchanged, and how much performance isolation the placement provides. |

**Recommendation.** Prototype the write path of three Data Replicas, combined recovery mechanism and one Search-only Replica together. Retain the current implementation until the prototype demonstrates the read and recovery guarantees, and the measured cost and estimated effort justify changing direction.

### Decisions

| Date | Decision (owner) | Record |
|---|---|---|
| 2026-12-16 | The Trainer is the Node of lowest id holding the Data Replicas of the Collection's lowest-numbered Shard; three full, indexed Data Replicas are the minimum for writing through one failure; each bead is reviewed before it merges | epic `thoth-ng-5eyq` |
| 2026-12-16 | A Shard's Replication group starts with a 1 s heartbeat and a 3 to 4 s election timeout, raised only if the measured CPU asks for it | section 11 |
| 2026-12-18 | Checkpoint 1: go on to the cluster; the design unchanged | `replication-wal-checkpoint-1.md` |
| 2026-12-18 | Fix the refused hand-over (`thoth-ng-5eyq.30`) in our code; report it to openraft later (`thoth-ng-5eyq.33`) | `thoth-ng-5eyq.30` |
| 2026-12-20 | Checkpoint 2: go on to stage 3; the design unchanged | `replication-wal-checkpoint-2.md` |
| 2026-12-22 | Switch to this design and build release on the prototype | `replication-wal-decision.md` |
| 2026-12-22 | Keep the 1 s heartbeat for now, as the configuration option `server.replication_heartbeat` (1 ms to 60 s, the same on every Node) | `replication-wal-decision.md`, `docs/operations/configuration.md` |
| 2026-12-23 | Record the Replication groups' heartbeat in the Catalog: set from the starting Node's setting at cluster creation, changed through the Catalog Leader, every Node's Replication groups built from it, taken up safely at each Node's restart | section 11, `thoth-ng-5eyq.61` |

**Limits of this assessment.** The prototype measured the latency overlap of section 4 and the cost of many Replication groups (`docs/performance/replication-measures.md`), but on one host: four Nodes sharing its CPU, disk and loopback, up to 500 Shards a Node. A real multi-host network, and the capacity of five to twelve indexed Replicas, remain unmeasured (stage 4). The integration is exercised through stage 3, judged by the two simulations and the two TLA+ models of recovery and freshness; nothing models the Catalog or placement. The Stage 2 assessment draws on selected code paths, commit history and the model's README. It does not constitute a line-by-line audit of `Replication.tla` or a new model-checking run. The operations of section 9 beyond stage 3 are design text only. The prototype refuses Moves, resets and Delete jobs by filter on a replicated Collection; it serves alters, a new definition active once each Shard's Primary Replica and its activation minimum of Replicas hold it (`thoth-ng-5eyq.26.11`). It replaces a Data Replica on a Node draining or out of the cluster after a recovery, its replacement added first, so a Node holding one drains and is removed (`thoth-ng-5eyq.26.7`), but it promotes no Search-only Replica in place and places none anew: a draining Node's Search-only Replicas, and one whose Node replaces a Data Replica, are removed, not placed elsewhere. It does not rebuild a Data Replica whose state is lost, or any Replica that does not open: such a Replica is listed not open. It does not form a Replication group whose initializing Node is down at the create, nor start one from a Shard without one, and has no lossy recovery: no Replication group starts anew under a new Shard incarnation. `thoth-ng-5eyq.26.7` (its part C7b) to `thoth-ng-5eyq.26.12` build them.

## References

- Thoth's [architecture on main](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/docs/design/architecture.md) and [Stage 2 clustering design](https://github.com/dbblackdiamond/thoth/blob/4dedd363/docs/design/clustering-design.md), especially sections 2, 8 and 9.
- [ADR-0017 on the In-sync set](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/docs/adr/0017-replication-by-an-in-sync-set-in-the-catalog.md) and [ADR-0018 on independent Segment construction](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/docs/adr/0018-each-replica-builds-its-own-segments.md).
- [Engine writer on main](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-engine/src/log/writer.rs#L303), [Stage 2 writer](https://github.com/dbblackdiamond/thoth/blob/4dedd363/thoth-engine/src/log/writer.rs#L562), [Stage 2 replication coordinator](https://github.com/dbblackdiamond/thoth/blob/4dedd363/thoth-server/src/coordinator/replicas.rs#L537) and [Catalog Raft storage](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-server/src/raft.rs#L194).
- Diego Ongaro and John Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf), especially sections 7 and 8 on log compaction and client interaction.
- Leslie Lamport, Dahlia Malkhi and Lidong Zhou, [Vertical Paxos and Primary-Backup Replication](https://lamport.azurewebsites.net/pubs/vertical-paxos.pdf), especially sections 3 and 4.3.
- [ShardHost initialization](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-server/src/host.rs#L89), [fetch and reranking by DocKey](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-server/src/shard_ops.rs#L198) and [distributed search rounds](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-server/src/coordinator/search.rs#L600).
- [Vespa Serving Scaling Guide](https://docs.vespa.ai/en/performance/sizing-search.html) on the cost of stored and searchable copies.
- [Stage 2 replication model and findings](https://github.com/dbblackdiamond/thoth/blob/4dedd363/spec/replication/README.md), [simulation timing constants](https://github.com/dbblackdiamond/thoth/blob/4dedd363/thoth-server/tests/simulation_replicas.rs#L116) and [search result checks](https://github.com/dbblackdiamond/thoth/blob/4dedd363/thoth-server/tests/simulation_replicas.rs#L1095).
- Engine sources on `main` for [Op id retention](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-engine/src/log/ops.rs#L87), [Batch metadata compaction](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-engine/src/log/compaction.rs#L1153) and [consistent Shard export](https://github.com/dbblackdiamond/thoth/blob/e38ca4ee/thoth-engine/src/log/shard_copy.rs#L125).
- OpenRaft 0.10.2 source in the pinned dependency, especially `src/docs/protocol/read.md` for read barriers, `src/storage/v2/raft_state_machine.rs` for applied state and snapshot installation, and `src/storage/helper.rs` for startup recovery.

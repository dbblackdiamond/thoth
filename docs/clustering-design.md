# Thoth clustering: design

Status: **accepted by the owner**, 2026-11-27 (draft 0.8). Epic `thoth-ng-yyyx`, whose description is the spec. Nothing here is built.

Clustering lets several Servers serve one set of Collections: a Collection's Shards spread over machines, a Shard can move between them, and, in a second stage, a Shard has several Replicas so that losing a machine loses neither data nor service. This document uses the vocabulary of `GLOSSARY.md`; its Cluster section holds the terms added for this design. It builds on `docs/api-layer-design.md` section 15, which lists what the Server already does so that a cluster can be added, and on the "Multi-tenancy and clustering" and "Crash recovery and replication boundaries" sections of the storage design.

Section 2 records the decisions taken with the owner. Sections 4 to 14 are the shape those decisions imply; section 15 lists what is still open.

## 1. Goal and scope

In scope:

- **Scale-out.** A Collection's Shards are held by different Nodes. Any Node accepts any client request and coordinates it.
- **A Catalog under consensus.** The Nodes agree on the Collections, the Nodes themselves, and where each Shard is.
- **Moving a Shard** from one Node to another while it serves, when an operator asks.
- **Replication.** A Shard has several Replicas, a write is acknowledged once every in-sync Replica has it, and a lost Primary Replica is replaced without losing an acknowledged write.

Not in scope, named so nobody assumes them:

- Automatic rebalancing when Nodes join, leave or fill up. The Move is the mechanism; a policy that triggers it comes later.
- Shard splits, and any change of a Collection's Shard count after creation.
- Clusters of hundreds of Nodes: separate control and data roles, gossip membership, a Catalog held in part.
- Atomicity across Shards: a batch stays atomic per Shard and a Delete job per Shard, as the client contract already says.
- Partial search results when a Shard is unreachable.
- Several regions, a remote storage tier, and per-Tenant quotas.
- Shipping built index files between Replicas as an optimisation. Each Replica derives its own (section 9.5).
- Awareness of racks or zones in Placement, and TLS between Nodes inside the Server.
- Backups of a cluster.

## 2. Decisions

| Date | Decision |
|------|----------|
| 2026-11-26 | One design covers scale-out and replication, and it is built in stages: Shards spread over Nodes with one copy each first, Replicas after. Placement, Primary terms and fencing are designed once, for both. |
| 2026-11-26 | Consensus is inside Thoth: the Nodes run a Raft group among themselves that holds the Catalog. No dependency on the Kubernetes API or on an external store; the same on Kubernetes and on bare machines. |
| 2026-11-26 | The design targets tens of Nodes and a few hundred Shards, tested at 3 to 5 Nodes. Every Node holds the whole Catalog and can coordinate any request. No gossip layer. |
| 2026-11-26 | A Shard moves to another Node online, when an operator asks on the admin listener. A Collection's Shard count stays fixed at creation. Automatic balancing can be added later on the same mechanism. |
| 2026-11-26 | Replication is by an In-sync set kept in the Catalog: a Shard's Primary Replica ships its Canonical log to its Secondary Replicas and acknowledges a Batch once every Replica of the In-sync set has synced it; the Catalog removes a failed Replica from the set, or names another Primary Replica under a higher Primary term. Two copies survive the loss of one. The Canonical log stays the only log. Not a Raft group per Shard, and not asynchronous copies (ADR-0017). |
| 2026-11-26 | A search that cannot reach one of its Collection's Shards fails with 503. No partial results. |
| 2026-11-26 | Nodes speak HTTP/2 with CBOR bodies to each other, on `axum` and `ciborium`, both already in the workspace. Messages evolve by defaulted fields, as the manifest does. Not gRPC. |
| 2026-11-26 | With several Replicas, any in-sync Replica may serve a search; a get of a Primary key is always answered by the Shard's Primary Replica and stays exact. |
| 2026-11-26 | A Shard is logical: a hash range and one history of Seqs. A **Replica** is one Node's copy, with its own Manifest, Packs and Segments. The engine's `Shard` type keeps its name; an open `Shard` is one Replica. |
| 2026-11-26 | **Leader** means the Node that leads the cluster, the standard sense, and is never said of a Shard or a Replica. |
| 2026-11-26 | No "learner". A Node is a **voter** or a non-voter. A Replica is in the In-sync set or **catching up**. |
| 2026-11-26 | One Catalog with one version: the Nodes, the Collections and each Shard's Placement and In-sync set. No separate placement map. |
| 2026-11-26 | One mode. A Server given no cluster to join is a cluster of one Node with one voter. A v1 data directory is converted at its first start from its newest catalog file, one way. |
| 2026-11-26 | A Node is its data directory, not its name or address. A Server that returns on an empty disk is a new Node; the old one is removed by an operator, never by the cluster's guess. |
| 2026-11-26 | Stages 1a and 1b ship as scale-out without high availability: with one copy per Shard and no partial results, a Collection is unsearchable while any Node holding one of its Shards is down. Availability comes with stage 2. |
| 2026-11-26 | The single-Node gate at 100M documents (`thoth-ng-ds2.46`) is set aside for now. Clustering does not wait for it. |
| 2026-11-26 | A Move that refuses the Shard's writes for the whole copy is a milestone of stage 1b, not a released feature. Operators get Moves when they are online. |
| 2026-11-26 | `replicas` is a Collection setting, 1 by default, and can be altered. `min_in_sync` is a Collection setting, 1 by default: with fewer Replicas in sync the Shard refuses writes. The documentation names `replicas` 3 with `min_in_sync` 2 as the setup with no single-copy window. |
| 2026-11-26 | A Node that returns with its data rejoins by itself: its Replicas catch up and re-enter their In-sync sets. A Replica lost for good is replaced by an operator call until a balancer exists; a metric and readiness report every Shard below its `replicas`. |
| 2026-11-26 | Exact gets rest on a lease and so on clocks: a Primary Replica answers gets only while the lease its In-sync set grants it holds, and a Replica that takes over first waits that lease out. The bound on clock drift between Nodes is a written operating requirement. |
| 2026-11-26 | Each Replica builds its own Segments from its own log and runs its own compaction and merges. The index-build CPU is paid once per Replica. Shipping built Segments is a later optimisation. |
| 2026-11-26 | Independent searches promise freshness per Replica and no more: a document can appear in one search and be missing from the next. A pagination token names the Replica that answered for each Shard; later pages go to those Replicas while they are in sync, and to any in-sync Replica otherwise. |
| 2026-11-26 | Between Nodes: plain HTTP/2 on the cluster listener, one cluster key read from a file, encryption left to the network. The listener binds to loopback by default. TLS in the Server is later work. |
| 2026-11-26 | The Raft library is `openraft`, pinned exactly (ADR-0016). The owner has run it on another project. The first clustering task shows that a seeded simulation over `FaultFs`, a stepped clock and the in-memory transport replays identically. |
| 2026-11-26 | A Move copies the Shard's `pk`, `ops` and `vis` keyspaces by scanning a fjall snapshot on the source and bulk-loading on the destination (`Database::snapshot`, `Keyspace::start_ingestion`). It never relies on rebuilding them from the copied Packs; rebuild stays local crash recovery. |
| 2026-11-26 | The Replica that accepts a Shard's writes is its **Primary Replica**; every other Replica of the Shard is a **Secondary Replica**; the number that rises each time the Catalog names a Primary Replica is the Shard's **Primary term**. The bare word "primary" is never used: it is "Primary Replica" or "Primary key". "Master" and "slave" were considered and dropped: Thoth is to be published. |
| 2026-11-26 | A Node joins a cluster by an operator's API call, as nodes are added to a Kubernetes cluster. No joining from configuration. |
| 2026-11-26 | A Schema definition becomes active for a Collection once every in-sync Replica of every Shard has it. A Replica enters an In-sync set only once it can serve every active definition. So no change of Primary Replica and no choice of Replica turns a search into `index_not_ready`. |
| 2026-11-26 | The bar for a search across Nodes, measured at the end of stage 1a's first search slice: on the droplet setup at 10M MS MARCO, a 4-Shard Collection spread over 4 Nodes has a search p99 no worse than the same Collection on one Node, and more searches per second, at unchanged recall. If not, the search rounds are redesigned before anything is built on them. |
| 2026-11-26 | The ceiling of 32 Shards per Collection stays until that benchmark exists, and is restated from it. |
| 2026-11-26 | While a Shard has no Primary Replica (a Move's hand-over, a failed Primary Replica), the Coordinator holds its writes and gets for the ingest wait, then answers 503 with `Retry-After`. Searches go on, on any in-sync Replica. A retried write is deduplicated by its Op id. |
| 2026-11-26 | Starting targets, both settings, tuned by measurement before stage 2 is done: a failed Secondary Replica stalls its Shards' writes for about 5 seconds; a failed Primary Replica stalls its Shards' writes and gets for about 15 seconds. |
| 2026-11-26 | Making a Replica that is not in sync the Primary Replica is an explicit operator call, never automatic and never a setting. It names the Shard and the Replica, and its answer reports the last Seq that Replica holds. |
| 2026-11-26 | Cluster operations on the admin listener require a management key. The read-only calls (metrics, stats, probes, listing Nodes and Placement) keep taking none. |
| 2026-11-26 | Nodes of two adjacent releases run together, from the first clustered release, so a cluster is upgraded one Node at a time. Every message between Nodes and every Catalog change tolerates fields it does not know; a test runs two versions together. Skipping a release is not supported. |
| 2026-11-26 | Recorded as ADRs: replication by an In-sync set kept in the Catalog (ADR-0017); each Replica builds its own Segments (ADR-0018). |
| 2026-11-26 | The join call is made on the Node being added, on its admin listener, with a management key. Its body names the cluster address of any Node of the cluster; that Node passes the request to the Leader. It is accepted only if the joining Node holds no Collection: the Node drops its own empty Catalog and takes the cluster's. It joins holding no Replicas, and both sides must hold the same cluster key. Every Server starts as a cluster of one, so the first Node is the one the others join and every Node has the same configuration. In Kubernetes a person, a Job or a documented `postStart` hook makes the call. |
| 2026-11-26 | Without a Leader (the voters have no majority) a Shard whose Replicas are untouched keeps serving searches, gets and writes. Only what needs a Catalog change stops: creating a Collection, a Move, replacing a failed Replica. So the lease that keeps gets exact is held between a Primary Replica and its own In-sync set, and is not granted by the Leader. |
| 2026-11-26 | When voters are lost for good and no majority can return, a recovery call on one surviving Node makes it the only voter. It states its price (a Catalog change the lost voters accepted and this Node never received is gone) and reports the Catalog version the Node holds; the operator picks the survivor with the highest. Built in stage 1a. |
| 2026-11-26 | Removing a Node is refused while any Placement names it. A live Node has its Replicas moved off first; a dead Node has them replaced on other Nodes first, which needs stage 2. In stages 1a and 1b a Node lost for good takes its Shards' documents with it: the ways out are recovering the disk or dropping the Collections. No call recreates a Shard empty. |
| 2026-11-26 | At creation the Leader places each Replica on the Node holding the fewest Replicas, never two Replicas of one Shard on one Node, and refuses a create that asks for more `replicas` than there are Nodes. No awareness of racks or zones; an operator corrects a Placement with Moves. |
| 2026-11-26 | The cluster has a **voter count**, 3 by default, which an operator sets to 1, 3 or 5. Nodes become voters in the order they join until the count is reached; later Nodes do not vote, and the join call says nothing about voting. The number of voters is always odd: a cluster of 2 Nodes keeps 1 voter and gets 3 when the third joins. When a voter is removed, its seat goes to the Node that is up with the most recent Catalog, the lowest Node id breaking ties. A voter that is down keeps its seat until an operator acts: one call takes the vote away from a named Node, and may name the Node that takes over. The Leader is always a voter. The Node listing and a metric report the voters, the voter count and any voter that is down. |
| 2026-11-27 | An operator call marks a Node **draining**: nothing new is placed on it, by a create or as a Move's destination, while its Replicas are moved off. The same call takes the mark away. |
| 2026-11-27 | When the voter count is lowered, the Leader keeps its seat and the voters that joined most recently lose theirs. |
## 3. What the cluster starts from

The Server was built with this in mind (`docs/api-layer-design.md` section 15), and the engine carries part of it already:

- The Coordinator reaches a Shard only through the shard ops of `thoth-server/src/shard_ops.rs`. In a cluster a shard op on another Node is an RPC.
- The Catalog is a sequence of immutable versions, each change one record, and long operations (a drop, a Backfill) are Catalog states finished by an idempotent reconcile.
- Routing is by hash range (`BLAKE3(collection_id ‖ pk)`), ids are derived and not counted, search is query then fetch, and the client contract promises nothing across Shards.
- Every DocKey names its Origin shard, Op id deduplication is per Shard, and `Shard::replay` reads the Canonical log from a Seq.
- The manifest format already has `RetentionPin`, a durable hold for "a replica bootstrap", with no producer yet.
- The Codebook trainer already converges the Shards of a Collection on one version and names its seam for a catalog (`vector/trainer.rs`).

What does not exist: commit is one local `sync_data`; a Shard has no notion of a Replica, of a Primary Replica or of a Primary term; the Catalog and each Collection's field dictionary are files on one disk; the Schema changes per Shard (`thoth-ng-ds2.42`); Codebook versions are agreed within one Engine only (`thoth-ng-8ta`); BM25 statistics are per Shard.

Three facts of today's code constrain the design and are easy to miss:

1. **The search seam is not clean.** `search_clauses` returns the Shard's `SearchView`, an in-process handle that `rerank`, `rescore` and `fetch` then read through. Epic `thoth-ng-s2ev`, now closed, added `search_clauses_pooled`, one call over all of a Collection's Shards, and `TextBound`, a pruning threshold the Shards of a search share in memory. Both are right within a Node and cannot cross Nodes as they are (section 6).
2. **A Shard is not only its directory.** Its PK directory, Operation directory and visibility worker state are the `pk`, `ops` and `vis` keyspaces of the Engine's one fjall Database, shared with every other Shard of the Node. Copying `shard-{n}/` does not copy a Shard (section 8).
3. **Background workers append to the Canonical log.** The visibility worker writes a Delete job's resolved DocKeys and its `DeleteJobDone` through the same log as client Batches. On a Secondary Replica those records arrive from the Primary Replica, so the worker must not write them there (section 9).

## 4. Shape

A **Node** is a Server that is a member of a cluster. There is one kind: every Node holds the Catalog, coordinates client requests, and hosts the Replicas the Catalog places on it. One binary, `thoth-server`, and one mode: a Server that is given no cluster to join is a cluster of one Node, with a Raft group of one voter. There is no separate single-Server code path to keep working.

```text
client ── HTTP/JSON ──▶ any Node            api listener, unchanged
operator, Prometheus ─▶ any Node            admin listener: + cluster operations (keyed)
Node ── HTTP/2, CBOR ─▶ Node                cluster listener (new): shard service, replication,
                                            file copy, Catalog consensus messages

  http          unchanged
  coordinator   as today, but a shard op goes to the Node the Catalog names
  shard service the shard ops, served to other Nodes
  replication   log shipping, Secondary Replica apply, bootstrap of a new Replica      (stages 1b, 2)
  catalog       a state machine applied from the Raft log
  host          per Replica held here: as today
thoth-engine    one Engine per Node
```

**Three listeners.** The API and admin listeners stay as they are. A third, the cluster listener (`server.cluster_bind`), carries everything Nodes say to each other. It takes a cluster key read from a file, the same on every Node, and binds to loopback unless configured otherwise. Operator calls for the cluster go on the admin listener, as the API design planned, and require a management key; the read-only calls there keep taking none.

Built (`thoth-ng-yyyx.14`, `thoth-server/src/transport/http2.rs`): a call is `POST /` over HTTP/2 without TLS, the request's CBOR in and the answer's out, the cluster key sent as `Authorization: Bearer <key>` on every call and checked, in constant time against its hash, before the body is read; 401 without it or with another, which the caller reads as a refusal, not as a Node it cannot reach. The listener is bound only when `server.cluster_key_file` is set: a Server without a cluster key is a cluster of one that nobody reaches. A Node is reached at `server.cluster_address`, by default the address `cluster_bind` binds, and required when that binds every interface; a Node without a cluster key, which no Node reaches, is listed at its id. The client keeps one connection per Node. Raft messages, joins and file copies (section 8.2) go over it; the shard service does not yet. A Raft message waits for its answer as long as openraft's deadline for it (`RPCOption::soft_ttl`: three quarters of the heartbeat interval for an append, of the snapshot timeout for a snapshot), a join 10 seconds; past it the Node is unreachable and openraft backs off. A Join no longer carries the key's hash: the call itself proves the key.

**Node identity.** A Node generates a UUIDv7 at its first start and keeps it in its data directory. The Catalog knows a Node by that id; its addresses can change. In Kubernetes the workload becomes a StatefulSet of several pods, each with its own volume, and the existing headless Service gives each a stable name.

**The transport is behind a seam.** Node-to-Node calls go through one trait with a real HTTP/2 implementation and an in-memory one that can delay, drop, reorder and partition, as `Fs` has `RealFs` and `FaultFs`. Section 14 depends on it.

## 5. The Catalog under consensus

### 5.1 Content

The Catalog gains what a cluster shares. Everything a Node needs to route a request or to decide what it must host is in it; nothing that changes at the rate of writes is.

- **Nodes**: id, cluster and API addresses, state (`joining`, `active`, `draining`, `removed`), and whether it votes. Beside them, the cluster's **voter count**. Built (`thoth-ng-yyyx.23`): a Node is `active` or `draining`; `joining` is not used (section 13), and a removed Node leaves the Nodes, its id kept in `removed`, as is each lost Node a recovery takes out (section 13).
- **Collections**: as today, and the two things that are per Collection but live on one disk today: the **field dictionary** (name to field id, assigned by the Catalog change that declares the field) and, per vector definition, the **Codebook version** with the hash of its file.
- **Per Shard**, beside its hash range: its **Placement** (the Nodes holding its Replicas), which of them is the **Primary Replica**, the **Primary term**, and the **In-sync set**; a Replica placed and not in the set is catching up (section 8). With one copy, the Placement, the Primary Replica and the In-sync set are the same single Node.
- **Per Index definition**: whether it is active Collection-wide, the activation epoch `thoth-ng-ds2.42` asks for (section 7.2).

Liveness is not in the Catalog. Heartbeats go to the Leader and stay in memory; only the decisions they cause (a Replica leaves an In-sync set, a Primary Replica is replaced) are Catalog changes. For Nodes, the Catalog's Raft group is that heartbeat: the Leader reads each Node's last acknowledgement from openraft's progress (section 13, `thoth-ng-yyyx.11`).

Built in stage 1a (`thoth-ng-yyyx.15`): each Shard in the Catalog holds, beside its hash range, `placement`, `primary_replica`, `primary_term` and `in_sync`. Applying a create places its Shards (section 6.4), each Primary Replica at Primary term 0, the term a Replica opens with before it is told one (INVARIANTS CL1). A Collection of a Server of before holds none of them: it is placed on its one Node when the change that records that Node, the Raft group's first membership entry, is applied, so alike on every Node and again from the log after a cut. `GET /cluster/placement` on the admin listener lists every Shard's, without a key.

### 5.2 The Raft group

- **Voters and non-voters.** The cluster's voter count is 1, 3 or 5, and 3 by default; the other Nodes receive the log as non-voters. Every Node therefore holds the whole Catalog, and the majority needed does not grow with the cluster. The Leader is always one of the voters. Section 13 says which Nodes vote.
- **One change is one log entry**, applied in order on every Node. The Catalog version is the count of applied changes. A change is checked when applied, against the state it applies to: a name already taken, a stale Primary term (section 9), a Tenant's Collection limit.
- **Storage.** The Raft log and its snapshots are written through the engine's `Fs` seam, so `FaultFs` tests them. A snapshot is the whole Catalog, which is small; today's `catalog-{version}` file is that snapshot's ancestor. A v1 data directory starts its cluster of one from its newest catalog file. Built for a cluster of one (`thoth-ng-yyyx.7`): the Node's id is `node-id` in the data directory; a v1 directory's newest readable catalog file becomes its first `raft-snapshot`, after which its catalog files are removed, so a v1 Server never starts again on a Catalog that is behind; the Catalog's Nodes follow the membership. A membership entry that changes the Nodes is a Catalog change and counts in the version, so that one version is one Catalog on every Node; the first, which records the Node that started the cluster, does not, so a cluster of one keeps the versions of before (`thoth-ng-yyyx.9`). A Node votes in the Catalog when it is a voter of any config of the membership, so a promotion through a joint membership is one version, at its joint entry; the entry that ends the joint membership changes no Node (`thoth-ng-yyyx.10`). A vote taken away is two: the joint entry seats the successor, the entry that ends it takes the vote (`thoth-ng-yyyx.11`). A voter count is one version, and the count the Catalog holds already none; the seats it changes are one more, at the joint entry for a promotion and at the entry that ends it for a demotion, the voters losing their seat voting in the joint membership (`thoth-ng-yyyx.12`). A blank entry is not a change. A snapshot is never left beneath a log that is not purged up to it: openraft would send a Node that joins the log from its first entry, without the snapshot, and so without a v1 directory's Collections.
- **Reading.** A Node routes from its applied snapshot without asking anyone, as requests read the in-memory snapshot today. A snapshot can be stale; section 6.1 says how staleness is caught where it matters.
- **Without a Leader** (the voters have no majority) the Catalog cannot change: no Collection can be created or altered, no Shard moved, no Primary Replica replaced, no failed Replica removed from an In-sync set. Searches, gets and writes keep working on every Shard whose Replicas are untouched, because none of them needs a Catalog change (section 9.3 for the lease). A Shard that loses a Replica meanwhile stops acknowledging writes until there is a Leader again. A Node that starts meanwhile waits 30 seconds for a Leader, then serves the Catalog it applied; when the voters are lost for good, the recovery call of section 13 makes a surviving Node the only voter.
- **Implementation.** `openraft` (ADR-0016).

### 5.3 Reconcile, per Node

Today a Catalog change is committed by its write and a reconcile brings the Shards into line. That shape carries over unchanged, with one difference: each Node reconciles only what the Catalog places on it. It opens the Replicas it should hold, aligns their Schema, installs the Codebook version the Catalog names, drops what a `dropping` Collection or a finished Move no longer places there. Reconcile stays idempotent and runs at start and after each applied change.

A call that waits for an outcome (an alter returns once every in-sync Replica's Schema is changed; a create once every Replica is open) waits for the Nodes concerned to report the Catalog version they have reconciled to. A Node that is down makes the call time out with the change committed and the reconcile pending, which is what a restart does today.

Built in stage 1a (`thoth-ng-yyyx.16`), for opening Replicas and aligning their Schema. A Node opens the Replicas of the Shards whose Placement names it and touches no other Collection; a Node alone in its Catalog holds every Shard, so a single Server is as it was. At start it reconciles every Collection with a Shard placed on it. Each Raft group's state machine signals every batch of entries it applies and every snapshot it installs, and a thread of the Coordinator then reconciles, under the lock a change and its reconcile hold, each active Collection whose version is above the Node's reconciled version, and records the version of the Catalog it read as its new reconciled version. A change the Node makes is reconciled the same way within its request, so the thread finds it done. The reconciled version advances only while every Shard of the Node is open; it is held in memory, 0 until the start's reconcile, and set back to 0 when a join replaces the Node's Catalog, whose versions the cluster's do not continue; a snapshot that takes the Catalog back, as a recovered Node's that lacks changes this one applied, takes it back to the snapshot's version before the Catalog shows. A `dropping` Collection is left to its drop task (`thoth-ng-yyyx.17`).

A Node asks another for its reconciled version with one call on the cluster listener (`Reconciled(version)`), which the Node answers once it has reconciled to that version, or after a second with the version it has. A create, once committed and reconciled on the Node that took it, asks each other Node its Shards are placed on, again every 100 ms after an answer below the create's version or no answer, until nine tenths of the request deadline have passed. A Node that has not reported by then makes the create answer 503 `cluster_unavailable`, the message naming the Nodes and saying the Collection is created; the Node opens its Replicas when it applies the change, or at its start, and the same create sent again returns the Collection once every Replica is open. An alter does not wait for other Nodes yet (`thoth-ng-yyyx.21`). Until shard ops go between Nodes (`thoth-ng-yyyx.18`, `thoth-ng-yyyx.19`), a request that needs a Shard placed on another Node (a write, a get, a search, a Delete job) is answered 503 `cluster_unavailable`; getting or listing the Collection reports the index state of the Shards the Node holds.

## 6. Shard operations across Nodes

### 6.1 Routing and stale Catalogs

The Coordinator looks up the Shard in its Catalog snapshot and calls the shard op on a Node the Catalog names for it: the one holding its Primary Replica for a write or a get, one holding an in-sync Replica for a search (section 9.4). That is a function call when the Node is itself, an RPC otherwise. Every shard RPC carries the Shard's Primary term as the caller knows it.

- A Node whose Replica is not what the caller takes it for at that Primary term (the Primary Replica, or an in-sync Replica) refuses, and names the Catalog version it has applied.
- The caller waits until its own snapshot reaches that version, routes again and retries once; a second refusal is a 503. This is safe for writes because the Op id deduplicates.
- A Node that cannot be reached makes the request fail as an unavailable Shard does today: 503 for that Shard's part of a batch, 503 for a search.
- While a Shard has no Primary Replica (a hand-over, a failed Primary Replica), the Coordinator holds its writes and gets for the ingest wait before answering 503 with `Retry-After`.

### 6.2 The unit of a search RPC is a Node, not a Shard

`thoth-ng-s2ev` makes a search of several Shards in one Engine cost close to a search of one: their work is dealt from one pool, they share the text pruning bound, and the rerank runs once. To keep that, a Coordinator sends each Node **one** call naming all the Shards of the Collection that Node should answer for, and the Node runs today's pooled search over them. Across Nodes nothing is shared within a round.

A search becomes up to four rounds, each one call per Node involved:

1. **Clauses.** Each Node returns, per Shard, each ranked clause's best candidates as `(DocKey, native score)` and the Shard's freshness. Vector candidates come back unreranked, as `search_clauses_unreranked` returns them today.
2. **Rerank**, when there is a vector clause. The Coordinator keeps the best approximate candidates of the whole Collection and each Node reranks its part exactly.
3. **Rescore**, when the request has one, over the fused window.
4. **Fetch** of the hits to return.

**No view crosses the wire.** Rounds 2 to 4 name DocKeys, which are stable across Segment merges and compaction, and each runs on a new view. A candidate that died since round 1 is dropped, as the API design already accepts (its section 9.3). A Node whose Shards are all local to the Coordinator keeps today's single pinned view.

What this costs, to be measured before it is accepted: three or four network round trips where one process has none, and each Node pruning text to its own top-k without the others' bound. A two-phase text bound across Nodes is possible later and not planned.

### 6.3 Closing the seam before there is a cluster

The three places where the API design says the shard ops seam is not clean can be closed in the single Server, before any Node exists, and are the natural first slice:

- the search's view handle, by the DocKey rounds above, kept as the path used when Shards are remote;
- the pending Delete job cap, which reads each Shard's manifest in the Coordinator: becomes a shard op;
- a definition's `index_state`, read from each Shard's manifest by the host: becomes part of what a Node reports (section 7.2).

### 6.4 The other calls

- **Writes.** A batch is split by Shard as today; each part goes to its Shard's Primary Replica. Nothing else changes: parts are atomic per Shard, the response lists each Shard's outcome.
- **Get.** To the Primary Replica of the Primary key's Shard.
- **Delete jobs.** One job per Shard with one job id, submitted to each Primary Replica. Their states are collected by RPC.
- **Create.** One Catalog change names the Collection, its field ids, its Shards and the Placement of each, chosen by the Leader: each Replica goes to the Node holding the fewest Replicas, never to a draining Node and never two Replicas of one Shard on one Node, and a create asking for more `replicas` than there are Nodes not draining is refused. Smarter placement, by bytes and load, comes with automatic balancing.
  Built with one Replica per Shard (`thoth-ng-yyyx.15`). The Leader decides by applying the change: it carries the Collection and the Collection limit of the Node that took the request, and applying it refuses a name the Tenant holds and a Tenant at its limit, then places each Shard in turn on the active Node holding the fewest Replicas, the lowest Node id breaking ties; a `dropping` Collection's Replicas count, since they are still held. Every Node applying the entry places and refuses alike. A Node that is not the Leader passes the change to the Leader over the transport and returns once it has applied it; with no Leader known or reached, or none that commits it within 30 seconds (a Leader cut off from the voters' majority commits nothing), the create is answered 503 `cluster_unavailable`. A create refused when applied is answered from the Catalog that refused it, which the Node holds by then: as the request's own checks answer, 409 or the existing Collection of the same declaration. Each Node then opens the Replicas placed on it, and the create returns once every one is open (section 5.3, `thoth-ng-yyyx.16`).
- **Drop.** The `dropping` state as today; each Node removes its Replicas and reports; the Collection leaves the Catalog when all have.
- **Metrics and stats.** Per Node. `GET /stats` counts what that Node coordinated.

## 7. What is Collection-wide

### 7.1 Field dictionary

It moves into the Catalog: the Catalog change that declares a field assigns its id, deterministically, on every Node. The engine's `FieldDictionaryStore` remains as the local copy a Node's reconcile writes from the Catalog, in the same files. Field ids still change only with the Catalog, so a document write never waits on it.

Built in stage 1a (`thoth-ng-yyyx.8`). Each Collection in the Catalog holds `field_ids`, every name ever declared (dropped ones included) to its id. Applying a create or an alter gives each declared name without an id the next one, in name order: no clock, no randomness, so every Node reaches the same ids from the same entry. A change that would pass the 65,536 ids is refused. The local copy's only write is `FieldDictionaryStore::extend`, which takes the Catalog's names in id order and refuses a list that would renumber an id; reconcile calls it before it opens a Shard or builds a codec, so a cut between a Catalog change and the local write is finished by the next start's reconcile.

A Collection created before then has no `field_ids` (a converted `catalog-*` file, or a Raft log or snapshot written by `thoth-ng-yyyx.7`); applying an alter to it assigns none. Its first reconcile records its local copy's names in the Catalog, one `Change::FieldDictionary`, and the declared names the copy lacks (a cut between that Server's catalog write and its reconcile) take the next ids, in name order, as its reconcile would have given them. The seeding is done there, not in the conversion, because reconcile is where the copy is opened anyway and it covers data directories converted before this change too. It is crash-safe because it is a Catalog commit: until it is durable the local copy is the only record and nothing writes it, so a cut before it seeds again from the same copy at the next start, and a cut after it leaves the Catalog as the record.

### 7.2 Schema changes and the activation epoch

Each Node applies a Schema change to its Replicas and reports, per Index definition, the state on each. When every in-sync Replica of every Shard reports a definition `Active`, one Catalog change marks it active for the Collection, and searches use it from that version on. Until then a search that needs it is refused `index_not_ready`, as today. A Replica enters an In-sync set only once it can serve every active definition, so no change of Primary Replica and no choice of Replica makes an active definition unready again; the price is that a slow or catching-up Replica delays an alter. A replacement definition takes over from the old one at that same Catalog change on every Replica, not at each one's own completion: this is the engine change `thoth-ng-ds2.42` describes.

### 7.3 Codebooks

One Node trains for a (Collection, vector definition): the one holding the Primary Replica of the Collection's lowest-numbered Shard, so the Catalog names the trainer and nothing is elected. It samples the other Shards through a shard op, trains, and proposes the new version and its file's hash as a Catalog change. Each Node then copies the file from the trainer, checks the hash (section 8.2) and installs it in its Replicas with the existing `install`. The list-count schedule counts the entries of the Collection's Shards on every Node, which the Nodes report. This is `thoth-ng-8ta`.

### 7.4 BM25 statistics

They stay per Shard, and become per Replica: `N`, `df` and `avgdl` are read from a Replica's own Segments. Hash routing keeps Shards alike. Collection-wide statistics need a round before the query, and remain not planned.

## 8. Moving a Shard

A Move is: add a Replica, bring it up to date, hand over, remove the old one. It is the same mechanism a new Replica needs in stage 2, which is why it comes before replication and not beside it.

1. **Start.** An operator names a Shard and a destination Node, which must not be draining. A Catalog change adds the destination to the Shard's Placement, **catching up**: it receives the log and is not in the In-sync set, so nothing waits on it.
2. **Bootstrap.** The source takes a durable Pin on its current manifest (the first producer of `RetentionPin`, which GC must then honour). The destination copies the pinned Packs and derived files, checking each file's hash (section 8.2), and receives the Shard's `pk`, `ops` and `vis` keyspaces from one snapshot taken with the Pin, and the frames of the Canonical log that bring its log up to them (section 8.1).
3. **Catch up.** The source ships the Canonical log from the end of the bootstrap's frames on, and the destination appends the frames as they are, with the Seqs they carry. While the pin is held the source compacts nothing past the pinned manifest's last Packed Seq, so the log there, the bootstrap's own frames included, stays whole Batches (INVARIANTS CL9, CL10). The destination runs its own derived workers.
4. **Hand over.** When the new Replica is within a small distance of the source's log end and can serve every active definition (section 7.2), the source stops accepting appends and answering gets for this Shard and ships the rest. The stop is a fence in the source's writer, not a flag read on entry: the writer commits every Batch queued before it, refuses every later one, and names the last Seq it committed, which is where the shipping ends, so no write is acknowledged past what the destination receives (`thoth-ng-yyyx.42`). One Catalog change then puts the destination in the In-sync set and makes it the Primary Replica under the next Primary term. Writes and gets for this Shard wait at the Coordinator for the length of this step (section 6.1): the time to ship a tail and commit one Catalog change. If the change is not made, the source resumes.
5. **Retire.** A Catalog change removes the source from the Shard's Placement. Its reconcile then removes the Replica's files and keyspaces, through the path a dropped Shard takes today.

A failure at any step before the hand-over's Catalog change leaves the source serving. Moving a Secondary Replica is the same without the change of Primary Replica: the new Replica enters the In-sync set and the old one leaves the Placement. A catching-up Replica that dies is removed by a Catalog change and its partial files by its Node's reconcile. A crash of either Node is resumed by reconcile, from the Catalog's record of the step.

**The pin lives as long as the Catalog lists the Move.** The source's retention pin holds back GC, and, while it is held, compaction past its Seq (CL9), so a pin left behind by a dead Move would grow the Shard's disk and slow its reads with no error. A pin is therefore never released by a timer, which could free files the destination is still copying or frames it still has to follow; it is tied to the Catalog:

- The pin's holder is the Move's id, which the Catalog change that starts the Move assigns.
- The source Node's reconcile, which runs at start and after every applied change, releases every pin whose holder is not a Move the Catalog lists for that Shard. A Move that retires, is abandoned, or loses its catching-up Replica releases its pin through the change that records it; a crash keeps the pin, because the Catalog still lists the Move and it resumes.
- A Move that stops making progress (no file copied, no Seq acknowledged by the destination) for `cluster.move_stall_timeout` is abandoned by a Catalog change the Leader proposes, and an operator can cancel a Move by one call. Either way the abort is a Catalog change, so both Nodes' reconciles clean up: the source releases its pin, the destination removes its partial files.
- Once the source ships its log (step 3), the pin's Seq follows the Seq the destination has made durable, so compaction waits only for the tail not yet shipped, not for the whole Move. Before log shipping, the source refuses the Shard's writes for the whole Move, and nothing accumulates behind the pin.
- Each Node reports, per Shard, the age of its oldest retention pin and the Seqs compaction is held back from, so a stuck Move shows before the disk does.

Open in this section (section 15): a Shard moved back to a Node it left.

### 8.1 Lining the keyspace copy up with the Manifest

The three keyspaces are not at a Seq. One fjall snapshot holds every keyspace of the Engine at one fjall sequence number, and each directory records the Seq it has applied the log through under its `m` key, in the same fjall batch as its entries. The copy is matched to the pinned Manifest through those keys.

**The rule.** Holding the Shard's visibility turn (the lock every visibility step holds), the source pins its committed Manifest `M`, takes one snapshot of the Database, reads its committed Seq `L`, and lets the turn go. The destination receives `M`'s Packs and derived files, the three keyspaces scanned through the snapshot, and the frames of the Canonical log from `M`'s last Pack through `L`, which it writes as its active log. Then it opens the Shard. The scans, the file copies and the frames come after the turn is released: the turn covers a pin and a snapshot, microseconds, once it has waited out at most one step.

Read through the snapshot, with `H` the highest horizon of any compaction whose output `M` lists:

- `ops` and `pk` are applied through one Seq `A`, and `H <= A <= L`. One fjall batch writes both. The writer applies them after the group's sync and after it moves the committed Seq, so `L`, read last, is never below `A`. Compaction never passes `pk_directory_seq` (CC2), and the snapshot comes after the Pin.
- `vis` is applied through `V`, and `H <= V <= visibility_seq <= L`, with `visibility_seq` the one `M` holds. A step publishes its generation and only then applies `vis`, both inside the turn, so every apply the snapshot shows belongs to a generation `M` already holds. Compaction's horizon never passes the Seq `vis` has made durable (CC2, VG3), and the snapshot comes after the Pin. The visibility worker and the seals read only the committed prefix, so neither `visibility_seq` nor `M`'s `committed_seq` passes `L`.

**Why it is safe.** Each bound is a state the engine's crash recovery already opens from, so the destination opens the copy through the paths a restart takes:

- A directory behind the log replays the missing Batches from the frames (P3, L6). One ahead of the log refuses to open. `A <= L` keeps it behind. The frames are what makes that hold: `A` is past `M`'s last Pack whenever the active log holds a Batch, which under writes is always.
- `vis` behind the Manifest replays forward to `visibility_seq` without producing exclusions (VG3). One ahead refuses to start: it cannot be taken back, and rebuilding it would miss the Puts compaction has dropped. `V <= visibility_seq` keeps it behind.
- Both replays read only Seqs past `H`, which no compaction rewrote: every compaction output ends at or below its horizon (CC2). So they find every Put they need.
- `M` is never ahead of the copied log (M4), because `visibility_seq` and `committed_seq` are at most `L`.

The turn is what keeps `vis` behind. Without it, a step can publish a newer generation and apply `vis` between the Pin and the snapshot: `vis` then arrives ahead of `M`, and the destination's visibility worker refuses it (`LogError::Inconsistent`). Taking the snapshot before the Pin trades that gap for its mirror: a compaction published between the two may have dropped Puts past `V` that the replay of `vis` needs (`H > V`). The export also checks `V <= visibility_seq` through the snapshot and refuses a copy that fails it, so a bad copy is never handed over.

The copy answers searches as the source did through `M`, whose Segments and visibility generation it holds, and gets and Op ids as the source did at `L`, where its log ends. Catching up goes on from `L + 1`.

Built as `Shard::export` (the Pin is the durable `RetentionPin`, which the caller releases once the copy is done) and `Engine::import_shard` (INVARIANTS MV1, MV2), and shown by `thoth-engine/tests/shard_copy.rs`: a copy taken while the Shard is written to, sealed, derived and stepped answers every get, search and Op id lookup as the source did, then carries on with its own workers to exactly the live Revisions; it opens on the copied keyspaces byte for byte, replaying nothing; an export whose `vis` is ahead of its Manifest is refused. The import keeps a marker in the Shard directory until its last step, so a crash at any step leaves a directory that opens as the whole Shard or is refused and imported again. The imported Replica is a Secondary Replica under the source's Primary term; the hand-over makes it the Primary Replica under the next.

**Cost.** Measured on one Apple M3 Max laptop, release build, at 1M documents written in Batches of 100, twice (`measure_the_directory_copy`): the three keyspaces copied in 5.5 and 5.8 s, about 5.7 µs a document. `pk` and `vis` hold one entry per live Primary key, about 26 MiB each with these short keys; `ops` two per Batch inside the retention window, 0.7 MiB. Scanning through the snapshot costs about 0.15 to 0.2 µs an entry; the bulk load about 2 µs an entry, plus about 0.4 s a keyspace, mostly its syncs. Upserts lengthen `vis` values by the predecessors they keep. Measured at 10M documents on plexsrv (Linux 5.15, i7-8086K 6 cores / 12 threads, 31 GiB, WD SN750 NVMe, ext4 on LVM), release build, Batches of 100, one run (`thoth-ng-yyyx.41`): the three keyspaces copied one after the other in 8.3 s, about 0.83 µs a document. `pk` took 4.0 s and `vis` 4.2 s (10M entries, 257.5 MiB each), `ops` 0.09 s (200k entries, 7.6 MiB), and 0.51 GiB is sent. That is six times under the 50 s a linear extrapolation from the laptop gave: on plexsrv a scan and a load together cost about 0.4 µs an entry, where the laptop's load alone cost about 2 µs. Why the laptop is slower is not measured. These figures are for the keyspace copy only. They leave out the Directory files, which are copied besides (section 8.2), and the network. They are a Linux/NVMe figure with short synthetic keys, not the droplet's at MS MARCO.

### 8.2 Copying a file between Nodes

A Codebook's file (section 7.3) and a Move's Packs and derived files (step 2) go from one Node to another the same way, built in `thoth-server/src/file_copy.rs` (`thoth-ng-yyyx.37`). Files can be far larger than memory.

- **Offered, by name.** The Node that holds a file offers it under a name (`Offers::offer`) until it withdraws it; the Node that copies it asks for that name, never for a path, so no request reaches a file the Node did not offer. Whoever starts the copy hands the copier the name and the file's BLAKE3 hash: the Catalog change that names a Codebook version, the Move. The Node's one handler on the cluster listener serves the files and passes every other message on to the Raft group (`file_copy::handler`): a file request is a variant no Raft message or join has.
- **In chunks.** The transport carries whole messages, so the copier asks for the file a chunk at a time: a request names the file and an offset, and its answer holds at most 4 MiB from there and the file's length. One call is in flight, so either side holds about a chunk whatever the file's size, well under the listener's message bound, and the same calls go over the in-memory transport and the cluster listener. A streamed body would save a round trip a chunk, but needs a second kind of call on both; at 1 Gb/s a chunk takes about 34 ms, against a round trip of under a millisecond between Nodes of one site.
- **Checked, then in place.** The copier writes the chunks through `Fs` to its name with `.tmp` added, hashing them as they arrive. Only a file that hashes to the hash given is synced, renamed to its name and its directory synced; any other is refused and its `.tmp` removed, and a file already at that name stays as it was. So a file at its name is always the whole of it.
- **Retried.** A call with no answer (a dropped connection, a lost message, 30 s of silence) is sent again from the same offset, after 20 ms, doubled up to a second, up to 8 times in a row; then the copy fails, removes its `.tmp`, and its caller decides (a Move's stall timeout, a Codebook's next reconcile). A refusal is not retried: a name not offered, another cluster key, a chunk that does not follow. A crash leaves at most a `.tmp`, which the next copy to that name removes before it starts from the beginning: resuming from it would mean hashing its bytes again and trusting a tail no sync covered.

Shown by the tests of `file_copy.rs`, over the in-memory transport (a lossy network, a partition that heals and one that does not, a power cut at each step of the copier's writes, a hash that does not match, names not offered and paths), and by `thoth-server/tests/processes.rs`, where a 300 MiB file goes from one process to another over the cluster listener in about a second on a laptop, in a test build, and a Server refuses every name it did not offer.

## 9. Replication

### 9.1 The rules

A Shard has `replicas` Replicas, a Collection setting. One is the Primary Replica; the others are Secondary Replicas. The Catalog holds the In-sync set, of which the Primary Replica is always a member, and the Shard refuses writes while the set is smaller than the Collection's `min_in_sync`.

- **CL1. One Primary Replica per Primary term.** A Shard's Primary term only grows, and only a Catalog change sets it. A Catalog change names at most one Primary Replica for a Primary term.
- **CL2. Acknowledged means on every in-sync Replica.** The Primary Replica acknowledges a Batch once it and every other member of the In-sync set have synced it to their Canonical log.
- **CL3. Shrinking the set needs the Catalog.** A Primary Replica that cannot reach a Secondary Replica asks the Catalog to remove it from the In-sync set, under its own Primary term. Only once that change is committed may the Primary Replica acknowledge without that Secondary Replica.
- **CL4. A new Primary Replica comes from the In-sync set** of the latest committed Catalog. By CL2 and CL3 any member holds every acknowledged Batch.
- **CL5. Lower Primary terms are refused.** Every replication message and shard op carries a Primary term. A Replica refuses one below its own and adopts a higher one once the Catalog shows it.
- **CL6. Only the Committed prefix is consumed.** The directories, the visibility worker, the derived workers, seals and reads see a Batch only once it is committed, on the Primary Replica as on a Secondary Replica. Today committed and locally durable are the same thing; they separate here.
- **CL7. Only the Primary Replica writes.** Client Batches and the background workers' own records are appended by the Primary Replica alone. A Secondary Replica's log is a copy.
- **CL8. A Replica's data outlives its Catalog entry.** A Node deletes a Replica's files only after the Catalog no longer lists it for that Shard.

These go to `INVARIANTS.md` when built.

### 9.2 Commit

The Primary Replica appends and syncs a Batch as today, and ships the frames. A Secondary Replica appends them as they are, syncs, and answers with the Seq it has durable. The committed Seq is the lowest durable Seq of the In-sync set; the Primary Replica acknowledges Batches up to it and tells the Secondary Replicas with its next shipment. A Secondary Replica that joins the In-sync set does so by a Catalog change the Primary Replica proposes once the Secondary Replica holds the log up to the committed Seq, is keeping up, and can serve every active definition (section 7.2).

### 9.3 Failures

- **A Secondary Replica fails or stalls.** Acknowledgements wait until the Primary Replica has had it removed from the In-sync set (CL3): a detection timeout plus one Catalog change, about 5 seconds as the starting target. It rejoins catching up.
- **The Primary Replica fails.** Nodes heartbeat to the Leader. When a Shard's Primary Replica is silent past a timeout, the Leader proposes a Catalog change naming another member of the In-sync set as Primary Replica, under the next Primary term. Writes and gets wait for the detection, the rest of the lease and that change: about 15 seconds as the starting target.
- **The new Primary Replica's log** may hold Batches the old Primary Replica never acknowledged. They stay: they become committed once the In-sync set has them. Clients that got no answer retry with their Op id and are deduplicated either way.
- **A Secondary Replica's log may differ from the new Primary Replica's** past the committed Seq. The Secondary Replica cuts its log back to where the two agree and copies from there. To find that point, a Primary Replica's first record in a Primary term is a **Primary term marker**, a new record kind. CL6 keeps this simple: nothing derived, and no sealed Pack, ever held the part that is cut.
- **A deposed Primary Replica that is cut off** cannot acknowledge a write: it cannot reach its In-sync set (CL2) and cannot shrink it under a stale Primary term (CL3). It could still answer a get from stale state, so gets rest on a **lease**. Each in-sync Secondary Replica grants the Primary Replica a lease of fixed length and renews it each time it acknowledges a shipment or a heartbeat; the Primary Replica answers gets only while every one of them holds. A Secondary Replica that a Catalog change makes the Primary Replica first waits until the lease it last granted has run out, by its own clock plus the drift bound. The Leader grants nothing, so gets go on without one. A Shard whose In-sync set is the Primary Replica alone needs no lease: no Catalog change names another Replica over it without its taking part (CL4; in a Move's hand-over the source stops serving first, section 8).
- **Every in-sync Replica is lost.** The Shard is unavailable until one returns. Making a catching-up Replica the Primary Replica can lose acknowledged writes; it is an explicit operator call that names the Shard and the Replica and reports the last Seq that Replica holds, never automatic and never a setting.

### 9.4 Reads

A search goes, per Shard, to one member of the In-sync set, the local one first. A get goes to the Primary Replica. Two consequences for clients, both within what the contract says today but new in practice. Successive searches can be answered by Replicas at different freshness, so a document can appear in one search and not in the next. And two Replicas can compute different pages, so a pagination token names the Replica that answered for each Shard: later pages go to those Replicas while they are in sync, and to any in-sync Replica otherwise.

### 9.5 Derived structures on each Replica

Every Replica derives its own Segments from its own log, runs its own compaction and its own Segment merges (ADR-0018). Replicas therefore differ in Packs, Rowsets, Segments and ordinals, and agree on Seqs and DocKeys, which is all that crosses a Node boundary. The cost is the derive CPU once per Replica; the gain is no new file-shipping protocol and no coupling between one Replica's merge schedule and another's. A new Replica starts from a copy (section 8) and diverges from there.

## 10. What changes for clients

Little, by design of the v1 contract:

- Any Node answers any request. A load balancer or a Service in front of the Nodes replaces the single address.
- A Collection gains the settings `replicas` and `min_in_sync` in stage 2, both 1 by default. Until then every Shard has one copy.
- 503 gains causes: a Shard whose Node is down, and a Shard with no Primary Replica (a Move's hand-over, a failed Primary Replica). For the second the Coordinator first holds the write or the get for the ingest wait. All are retryable, and a retried write is deduplicated by its Op id.
- Limits that are per Server become per Node: the request memory budget, the searches in flight. `/metrics` and `/stats` are per Node.
- With Replicas, successive searches can differ in freshness, and a pagination token names the Replica that answered for each Shard (section 9.4).
- "Durable once acknowledged" keeps its meaning and gains strength with Replicas: on every in-sync Replica.
- With one copy per Shard (stage 1), a lost Node makes its Shards unavailable until it returns with its volume. A Collection with a Shard there is unsearchable meanwhile. On a network volume nothing is lost; on local NVMe the Shards are.

## 11. Engine changes this needs

Recorded now so their size is not a surprise. Each is additive.

For Shards on several Nodes (stage 1a):

1. Rerank, rescore and fetch by DocKey on a new view (largely there: `search_rerank` and `search_rescore` take keys already).
2. A shard op that returns a sample of a Shard's vectors, and the trainer split into training and installing a version named from outside.
3. A definition's activation and its predecessor's retirement on an outside signal (`thoth-ng-ds2.42`).

For a Move (stage 1b):

4. A Secondary Replica's append: frames with the Seqs they already carry, no Op id admission, no assignment of Seqs.
5. A reader of the Canonical log's frames from a Seq, held back from compaction and GC by a `RetentionPin`, and GC honouring those pins.
6. Export and import of a Shard's `pk`, `ops` and `vis` keyspaces, lined up with the Manifest as section 8.1 says: a scan through one snapshot, in key order, and a bulk load into empty keyspaces created with the options a Shard opens them with, then a sync of the Database before the Shard opens (the keyspaces' creation is in its journal, which the Engine persists by hand).
7. A Replica's role: as a Secondary Replica it refuses client appends and its visibility worker writes nothing to the log.
8. A Primary term on the Shard, and the Primary term marker record in `thoth-format`, with golden files.

For replication (stage 2):

9. A committed Seq distinct from the durable one, and every consumer of the log bounded by it (CL6).
10. An append that waits for the In-sync set, within `append_batch_within`'s bound.
11. Cutting back the uncommitted end of a Secondary Replica's active log.
12. The lease a Primary Replica holds from its In-sync set, for gets, on the `Clock` seam.

## 12. Stages

**Stage 0, before any Node.** `thoth-ng-s2ev` has landed, so the search shard ops no longer move. The seam is closed in the single Server (section 6.3). The transport seam and its in-memory implementation exist.

**Stage 1a, a cluster with fixed placement.** Node identity and the cluster listener. The Catalog as a Raft state machine, first as a cluster of one, then several Nodes joining. The join call, the voters, and the recovery call for voters lost for good. Placement at creation. The shard service and routing with Primary terms. The field dictionary, Schema activation and Codebooks through the Catalog. Reconcile per Node. Kubernetes manifests for several Nodes. The search across Nodes is measured against its bar (section 2) as soon as its first slice exists, not at the end of the stage. At the end, a Collection spans Nodes and adding a Node helps new Collections only.

**Stage 1b, moving a Shard.** A catching-up Replica: bootstrap, log shipping, the Secondary Replica's append. The hand-over and the retire. The admin calls. At the end, an operator can spread existing Shards onto new Nodes and drain a Node.

**Stage 2, replication.** `replicas` and `min_in_sync`. The in-sync commit. Adding and replacing a Replica by operator call. Heartbeats, failure detection, the change of Primary Replica. Cutting back a Secondary Replica's log. Searches on Secondary Replicas. The lease. At the end, a Node can be lost without losing data or, after the detection timeout, service.

Stage 1b carries most of the replication machinery; stage 2 adds the commit rule and automatic decisions on top. That is the reason Moves come first.

Stage 1b can itself be delivered in two steps, the first a subset of the second so nothing is thrown away:

- **A Move that refuses writes for the whole copy.** The source freezes the Shard's log (client appends and its own workers' records), the destination copies the files and the keyspaces, and the hand-over and retire follow: section 8 without its step 3. Searches and gets are answered by the source throughout. Writes to that one Shard are refused, retryably, for as long as the copy takes: minutes for a Shard of 10M documents, by its size over the network's rate. It needs engine changes 6 and 8 and the freeze of change 7, and none of the log shipping.
- **Log shipping** (changes 4 and 5, the rest of 7) then shortens the refusal to the hand-over.

The first step is a milestone and is not released: operators get Moves when they are online.

## 13. Operating a cluster

- **Starting one.** Every Server starts as a cluster of one, so the first Node is the one the others join and every Node has the same configuration.
- **Joining.** The join call is made on the Node being added, on its admin listener. Its body names the cluster address of any Node of the cluster, which passes the request to the Leader. It is accepted only if the joining Node holds no Collection and holds the same cluster key: the Node drops its own empty Catalog and takes the cluster's, and holds no Replicas until a create or a Move places some on it. In Kubernetes a person, a Job or a documented `postStart` hook makes the call.
  Built (`thoth-ng-yyyx.9`), and over the cluster listener between processes (`thoth-ng-yyyx.14`): `POST /cluster/join` with `{"address": ...}` and a management key, answered with the Node listing once the Node holds the cluster's Catalog; `GET /cluster/nodes` without a key. The cluster key is `server.cluster_key_file`, optional: a Node without one neither joins nor is joined. The joining Node first asks the Node named whether its cluster would add it (a call the Node named refuses unless both hold the same cluster key; a member already is answered at once, so the call can be repeated, as a `postStart` hook does on every start). It then checks it holds no Collection and belongs to no other cluster, marks the join under way in its data directory (`join`), drops its own Raft log and snapshot, marks that done, and asks again; the Node named adds it, or passes it to the Leader, which adds it as a non-voter. It returns once the Catalog it applies lists it, and removes the mark. A cut before the mark leaves the Node a cluster of one that no Node has heard of; from the mark on, its next start finishes the join, and fails if the cluster does not answer within 30 seconds rather than start a cluster of its own. A joined Node is `active`, and joins as a non-voter, which the Leader then promotes if a seat is due (the next bullet); the state `joining` is not used, the call returning only once the Node has caught up. A Node restarted on its data directory rejoins by itself: the Leader sends it what it missed, and its start waits at most 30 seconds for that, then goes on, on the Catalog the Node applied (it failed until `thoth-ng-yyyx.13`: a survivor of voters lost for good must start to be recovered). Its cluster address is recorded when it starts its cluster or joins one, and again at a start that finds it changed (`thoth-ng-yyyx.44`, built on `thoth-ng-yyyx.14`'s record by a Leader): so a Server first started without a cluster key, listed at its id, is listed at its address once it has one, and a Node restarted on a new port, or a pod rescheduled with a new IP and no stable name, is listed at its new address. Before it waits for what it missed, as the Leader reaches it only at the address the membership holds, the Node sends a join of a member at its new addresses to itself, then to each Node its Catalog lists until one answers; the Node that leads records it, and any other passes it on to the Leader. The record is one membership change (`ChangeMembers::SetNodes`), so one Catalog change, and openraft dials the Node at its new address from then on. The Leader refuses a cluster address another Node holds, to a member as to a new Node (`thoth-ng-yyyx.46`): openraft would dial one process for two ids and count its answers for both. A new Node at a listed Node's address, as a Server on an empty volume at the stable name of a Node still listed (Kubernetes, a lost volume), is refused from its first ask, 409 `join_refused`, before it drops anything, and joins once that Node is removed (Removing a Node, below). Not recorded within the start's 30 seconds (no Leader answers, or the address is refused), the address stays as it was, which fails no start: the Node starts on the Catalog it applied, as one with no Leader does, and asks again at its next start. A cut at any point leaves the old address or the new one. The Placement is recorded at creation (section 6.4), but until each Node opens what it names (`thoth-ng-yyyx.16`), a Node of a cluster of several opens at its start only the Collections whose directory it holds.
- **Voters.** Nodes become voters in the order they join, until the cluster's voter count is reached (3 by default; an operator sets it to 1, 3 or 5). The number of voters is always odd: a cluster of 2 Nodes keeps 1 voter and gets 3 when the third joins. When a voter is removed, its seat goes to the Node that is up with the most recent Catalog, the lowest Node id breaking ties. A voter that is down keeps its seat, because the cluster never decides that a Node is gone: an operator call takes the vote away from a named Node, the seat is filled the same way, and the call may name the Node that takes over. When the voter count is lowered, the Leader keeps its seat and the voters that joined most recently lose theirs.
  Built (`thoth-ng-yyyx.10`): the voter count is in the Catalog, 3 until an operator call sets it (`thoth-ng-yyyx.12`), and each Node records the Catalog version that added it, which is the join order. The Leader decides: whenever it leads and the Catalog it has applied has fewer voters than the largest odd number its voter count and its Nodes allow, it makes the first joined non-voters voters, in one membership change (openraft's `change_membership`, a joint membership then the uniform one), proposed only while the membership is still the one that Catalog was read from. So the Leader that adds a Node promotes once it has applied the add; if it stops between the add and the promotion, or halfway through the promotion, leaving a joint membership, the Leader after it, itself restarted or another, does it or finishes it. The join call does not wait for the promotion. The Leader is always a voter: openraft elects only voters, and no promotion removes one. The Node listing gives each Node's `voter` and the cluster's `voter_count`.
  Built (`thoth-ng-yyyx.11`): **down** and **far behind** are the Leader's view, from openraft's progress of each Node, held in its memory only (section 5.1). A Node is down when it has acknowledged no heartbeat or append of the Leader for 3 seconds (`raft::DOWN_AFTER`, 60 heartbeats), or none since that Leader was elected; the Leader itself never is. A Node is far behind when it lacks more than 100 entries of the Leader's log (`raft::FAR_BEHIND`, the changes kept between snapshots, past which what it lacks may be purged). Nothing acts on a Node that is down: it keeps its seat. The operator call is `POST /cluster/nodes/{id}/unseat` with a management key and an optional `{"successor": id}`, made on any Node, which passes it to the Leader. The Leader chooses the Node that takes the seat by a function of what it sees and nothing else (`raft::successor`): the Node named, or the Node with the least of its log missing, the lowest id breaking ties, among the Nodes that do not vote, are not down and are not far behind; a named Node that fails any of those is refused, and so is the Leader's own seat. It then makes one membership change (openraft's `change_membership_if`, all the voters replaced), proposed only while the membership is the one the choice was made from: its joint entry seats the successor, the uniform one takes the vote, each a Catalog version; the Node that lost its vote stays a non-voter. A Leader cut between the two leaves the joint membership, which the Leader after it ends, keeping the Node that lost its vote as a non-voter (`seat_voters` ends a joint membership without removing any Node). The Node listing gives each Node's `down`, asked of the Leader by the Node that answers, and the gauge `thoth_cluster_voters_down` counts the voters down on the Leader, 0 on every other Node.
  Built (`thoth-ng-yyyx.12`): the operator call is `PUT /cluster/voter-count` with `{"voter_count": n}` and a management key, made on any Node; a count other than 1, 3 or 5 is refused before anything changes, and again when applied. The count is a Catalog change of its own, committed through the Leader like any other, so every Node holds the same count at the same version; the membership follows it, made by the Leader's `seat_voters` as for a join (`Catalog::voters`): short of the seats the count allows, the first joined non-voters are seated; past them, the voters that joined most recently lose their seat, the Leader keeping its own, so the change never removes the Leader and causes no election. It is one `change_membership_if` (all the voters replaced, those that lose their seat kept as non-voters), proposed only while the membership is the one the Catalog was read from. A joint membership left by a Leader cut is ended first, to the config it was going to, and the seats are then checked again. The Catalog keeps changing throughout: the count is one entry, and the joint membership keeps a majority of both configs while their voters are up. A Leader cut after the count and before the membership change leaves the count in the log; the Leader after it, itself restarted or another, applies it and seats the voters. A cut halfway leaves a joint membership, which that Leader ends; for a lowered count, a voter losing its seat may be that Leader, and ending the joint membership then hands the Catalog to a voter that keeps its seat. Raising the count seats the next Nodes in join order whether or not they are up, as a join does. The call answers the Node listing once the Node it was made on shows the voters seated, or after 30 seconds.
- **Voters lost for good.** When no majority of voters can return, a recovery call on one surviving Node makes it the only voter. A Catalog change the lost voters accepted and that Node never received is gone; the call reports the Catalog version the Node holds, and the operator picks the survivor with the highest.
  Built (`thoth-ng-yyyx.13`): `POST /cluster/recover` with `{"lost": [<id>, ...], "confirm": true}` and a management key, on the survivor, naming the Nodes lost for good (`docs/api-layer-design.md` section 6.10). Without `confirm` it changes nothing and reports `held`, the Catalog version the Node holds (its snapshot with every entry of its Raft log applied, committed or not, as it applies them once it leads), and the Catalog the recovery would make: version `held` + 1, the lost Nodes gone, this Node the only voter, every other Node a non-voter. The operator asks each survivor and confirms on the one with the highest `held`. The call is refused, changing nothing, while the Node leads or hears from a Leader within a second, while a join is under way, when a Node named is the Node itself or not in its Catalog, and when the voters left without the Nodes named are a majority, which can elect a Leader. openraft has no call that changes a membership without a Leader, so the recovery stops the Node's Raft group and writes the state of a Leader of one: its committed vote, then its snapshot, the Catalog it holds with the membership changed, at a term and a log index above any the cluster used. A cluster's terms and log indexes are below 2^40 until its first recovery and from k × 2^40 on after its k-th, so the recovered Node's vote is above every Node's and its snapshot above every log id any Node holds, committed or not, in term and in index. The Node restarts its group and elects itself, the only voter; the other Nodes take it as their Leader by openraft's own rules and install its snapshot in place of their log, dropping what it lacks; the Leader seats voters among them as after a join, and never a lost Node, which is out of the membership. Every Node refuses a Raft message sent under an earlier recovery's term, and one carrying a log id of an earlier recovery than its term's (a Node that took the recovered Node's vote and not yet its snapshot): a lost Node that returns on its data directory, alone or with another it can elect a Leader with, keeps the Catalog of before to itself and never draws a Node of the recovered cluster back to it. It comes back only on an empty data directory, as a new Node. A cut before the snapshot is durable leaves the Node as it was, under a vote of the next recovery, and the call made again recovers it; after it, the Node starts recovered. A Shard placed on a lost Node stays placed there: in stages 1a and 1b its documents went with that Node (Removing a Node, below). Not supported, and not detected: recovering a second survivor apart, or bringing back a recovered Node once another was recovered; both make two clusters of one recovery count.
- **Removing a Node.** Refused while any Placement names it. A live Node is first marked draining by an operator call, so that nothing new is placed on it, and has its Replicas moved off, one Move per Shard; a dead Node has them replaced on other Nodes first, which needs stage 2. In stages 1a and 1b a Node lost for good takes its Shards' documents with it: the ways out are recovering the disk or dropping the Collections.
  Built (`thoth-ng-yyyx.23`): `POST /cluster/nodes/{id}/drain` with a management key marks the Node draining, a Catalog change made on any Node, and the same call with `{"draining": false}` takes the mark away; a Node in that state already changes nothing. The mark is the Catalog's: each membership entry rebuilds the Nodes from the membership and carries each Node's state over. A create places nothing on a draining Node, and is refused when every Node is draining (INVARIANTS PL1). `DELETE /cluster/nodes/{id}` with a management key, made on any Node but the one removed (which would never see its own removal), passes the call to the Leader, which decides from its applied Catalog, read with the membership it changes: it refuses its own removal (stop it, and remove it once another Node leads), a Node not draining, and one any Placement names, listing the Shards; then makes one membership change (openraft's `change_membership_if`, guarded by the membership it read, not keeping the Node). A Node that does not vote is taken out of the membership. A voter's seat is filled first when the Nodes left are due as many voters as stay (`Catalog::voters_due` without it), by the rule of the voter tickets (`raft::successor`, refused when no Node may take it), the joint entry seating the successor and the uniform one taking the Node out; otherwise its vote just goes, and the seat task brings the voters to an odd number. Because the Node is draining in the Catalog the Leader read, no create applied after that read places a Shard on it, so no Placement names a Node out of the cluster (INVARIANTS PL2). Applying a membership entry records each Node that leaves in the Catalog's `removed`; every Node refuses the join of a Node so recorded, 409 `join_refused`, so a removed Node that tries to join again with its old data is refused, and one on an empty data directory is a new Node. Out of the membership, a removed Node is sent nothing, and a vote it asks for wins nothing, its log lacking its removal; restarted on its data directory it waits 30 seconds for a Leader, then serves the Catalog it applied, to itself. It still knows the Leader, which takes nothing from it (`thoth-ng-yyyx.47`): each message that asks the Leader to change something, a Catalog change passed on, a vote taken or a removal, names the Node that sends it, and the Leader refuses it unless its membership lists that Node, which a removed one never is again. So a create, alter or drop made on a removed Node is answered 503 `cluster_unavailable`, a vote taken or a removal made on it 409, and nothing changes. A Node removed already is answered 200, so the call can be repeated. A Leader cut between the joint entry and the uniform one, or a seat task that ends the joint membership first, leaves the Node a non-voter, still draining: the call, which asks the Leader again until its wait is over, takes it out as one.
- **Operator calls** are on the admin listener. Those that change the cluster require a management key: join, mark a Node draining, remove a Node, set the voter count, take the vote from a Node, the recovery call, move a Shard, and in stage 2 add or replace a Replica and make a catching-up Replica the Primary Replica. Those that only read take none: list Nodes with the voters among them (`GET /cluster/nodes`), show the Collections' Placement (`GET /cluster/placement`).
- **Keys and configuration** are files, the same on every Node; distributing them is the operator's job, a Secret and a ConfigMap in Kubernetes.
- **Upgrades** are one Node at a time, so Nodes of two adjacent releases run together: every message and every Catalog change tolerates fields it does not know and defaults those it lacks. Skipping a release is not supported.
- **Reported**, by a metric and in the Node listing: every Shard below its `replicas` (which readiness reports too), the voters, the voter count and every voter that is down. The timeouts behind the two stall targets of section 2 are settings.

## 14. Testing

The engine's method, extended to several Nodes:

- **Simulation in one process.** Several Nodes over `FaultFs`, tokio's paused clock and the in-memory transport, driven from a seed: partitions, delays, drops, crashes at any write or message. A reference model checks that no acknowledged write is lost, that no two Primary Replicas act in one Primary term, that a get is exact, and that the Catalog is the same on every Node at the same version. A run of the Catalog's Raft group replays identically from its seed (`thoth-server/tests/raft_replay.rs`, ADR-0016): openraft's clock is its runtime's, so the simulation steps tokio's paused clock rather than a `ManualClock`, and its runtime wakes tasks in a fixed order.
- **Crash at every step** of a Move and of a change of Primary Replica, as `catalog_crash.rs` does for the Catalog.
- **Several processes on one machine**, through the real transport, for the HTTP/2 path and for two adjacent releases running together. Started (`thoth-server/tests/processes.rs`, `thoth-ng-yyyx.14`): each Server is the binary on a temporary data directory, its listeners on ports the system picks and read back from its log, stopped by SIGTERM; two Servers join and list the same Nodes, a call without the cluster key or with another is refused, a message with a field the release does not know is answered, and a cluster of one, or a joined Node that does not lead, restarted on another port is listed at its new address, the latter serving again (`thoth-ng-yyyx.44`). A file of 300 MiB, sparse so it is made at once, is copied from another process over its cluster listener (section 8.2). The suite runs in a few seconds and its waits are bounded at a minute, for a loaded machine.
- **Benchmarks**: the cost of the search rounds against one process; ingest with 1, 2 and 3 Replicas; the time a Shard refuses writes during a hand-over; the time to recover from a lost Primary Replica.

## 15. Open points

Nothing is open for the owner: section 2 holds every decision, and the owner confirmed this document on 2026-11-27.

To research or measure:

- **Shipping a compacted log**, settled (`thoth-ng-yyyx.32`). Compaction drops records and keeps each Pack's Seq range, so Seqs skip in a compacted Pack and its frames are never shipped: the reader refuses any Seq the log no longer holds. A retention pin records its manifest's last Packed Seq, and while it is held compaction takes no input past that Seq, so the log past it stays sealed Batches, whole, and a Replica copied from the pinned manifest follows it as frames from the next Seq. A Replica that needs a Seq at or below that is bootstrapped from files. The price is that the Packs sealed during a Move wait for compaction. That covers the bootstrap's own frames past the pinned Manifest's last Pack (section 8.1). INVARIANTS CL9 and CL10.
- **A Shard moved back to a Node it left.** The retire removes a Replica's keyspaces through the drop path (`remove_shard_keyspaces`), which marks the Shard's identity dropped on that Node for good, so a later Move back there is refused (`LogError::Dropped`). The retire needs a mark that an import lifts, or none.
- **The cost of the search rounds**, against the bar of section 2, and whether the rerank can ride with the clauses when a Node holds few Shards.
- **The lease.** Its length against the detection timeout and the stall targets, and the drift bound to require of the Nodes' clocks.
- **Heartbeats and timeouts**: the values, and what a slow disk or a long compaction does to them. The Catalog's group runs on openraft's defaults (a heartbeat every 50 ms, an election after 150 to 300 ms without one) and counts a Node down after 3 seconds without an answer (`thoth-ng-yyyx.11`), all untuned.

## 16. Vocabulary

The cluster terms are in `GLOSSARY.md`, section Cluster: Node, Leader, Voter, Cluster listener, Placement, Primary Replica, Secondary Replica, Primary term, In-sync set, Catching up, Move, Offered file. One more is used in this document only:

- **Primary term marker**: the first record a Primary Replica writes to the Canonical log under a new Primary term.

# Thoth Storage Engine

Vocabulary for the hybrid BM25 + vector search storage engine: a disk-first, multi-tenant Rust engine whose canonical documents are immutable and whose search structures are rebuildable derived views.

## Language

### Hierarchy

**Tenant**:
The top-level owner of collections; the unit of quotas and isolation.
_Avoid_: Account, customer, org

**Collection**:
A set of documents sharing one schema, field dictionary and codebooks, owned by a Tenant.
_Avoid_: Database, index (as a container), table

**Shard**:
A Collection's unit of placement: a range of the Primary key hash space and the one history of Seqs written for it. Held as one or more Replicas.
_Avoid_: Partition (reserved for ANN partitions), node

**Replica**:
One Node's copy of a Shard, with its own copy of the Canonical log and its own Manifest, Packs and derived structures. The Replicas of a Shard agree on Seqs and DocKeys and on nothing physical. Where this glossary says a Shard's Manifest, Schema, Segments, Indexing lag or Ingest throttle, it is each Replica's; in the code an open `Shard` is one Replica.
A Replica of a Shard that has a Replication group is a Data Replica or a Search-only Replica.
_Avoid_: Copy, instance, shard (when one Node's copy is meant)

**Engine**:
The in-process host of Shards, of any Collections. It owns what they share: the ingest budgets, the memtable budgets, the one fjall Database holding every Shard's PK and Operation directories, and the Codebook trainer.
_Avoid_: Node, instance, server

**Origin shard**:
The immutable lineage identity a Revision was first written under; preserved across shard moves and splits.

### Documents and identity

**Primary key**:
The client-supplied external identifier of a document within a Collection.
_Avoid_: ID, doc id, key (unqualified)

**Revision**:
One committed `Put` of a document: an immutable payload plus inline vectors. An upsert creates a new Revision; the old one is superseded, not mutated.
_Avoid_: Version, document (when the distinction matters)

**DocKey**:
The stable identity of a Revision: `(collection, origin shard, put seq)`. Never changes when the Revision's bytes move.
_Avoid_: Doc id, row id, location

**Seq**:
The monotonic position of any mutation in a Shard's canonical log. Every mutation has one; only a `Put` turns its Seq into a DocKey.
_Avoid_: LSN, offset, timestamp

**Current revision**:
The Revision the PK directory names for a Primary key. Exactly one per live Primary key.
_Avoid_: Latest, head

**Dead revision**:
A Revision the PK directory no longer names as current, because it was superseded or deleted by id. Eligible for removal by compaction.
_Avoid_: Garbage, stale, orphan

### Mutations

**Batch**:
The client's unit of atomic ingestion: a framed sequence of mutations bracketed by `BatchStart` and `BatchCommit`. Acknowledged all-or-nothing per Shard.
_Avoid_: Transaction, request, bulk

**Op id**:
The client-supplied idempotency key of a Batch; a retry with the same Op id and the same content is deduplicated.
_Avoid_: Request id, idempotency token

**Delete job**:
A `DeleteByFilter` command resolved asynchronously against its Snapshot cut into an explicit set of DocKey tombstones.
_Avoid_: Bulk delete, filter delete (as a noun)

**Snapshot cut**:
The committed Seq at which a Delete job evaluates "live": only Revisions live at the cut are targeted.
_Avoid_: Watermark (reserved for derived progress), as-of

**Tombstone**:
A durable record that a specific DocKey is excluded from reads.
_Avoid_: Deletion bitmap (that is an accelerator, not the authority), mark

### Canonical state

**Canonical log**:
The Shard's append-only mutation log; the only synchronous durable write on the ingest path of a Shard without a Replication group. With one, it holds only the Batches the group committed.
_Avoid_: WAL (that is the Replication WAL), journal, redo log

**Committed prefix**:
The leading portion of the Canonical log whose Batches are complete and durable under the active commit policy. Only it is authoritative.
_Avoid_: Flushed, synced

**Pack**:
A sealed, immutable canonical file covering a disjoint range of Seqs, written in Seq order. The active log becomes a Pack when sealed, in place; compaction writes new ones.
_Avoid_: Segment, canonical segment, doc file

**Committed tail**:
The memory-bounded overlay of committed mutations that derived structures have not yet absorbed; consulted first on point reads.
_Avoid_: Memtable, buffer, unindexed tail (that is a different, looser notion)

### Derived state

**Projection**:
An asynchronous, rebuildable columnar copy of a payload field built from the Canonical log. Raw vectors have none: their readers read the Packs (ADR-0009).
_Avoid_: Forward index, docvalues (as a synonym), cache

**PK directory**:
The derived map from Primary key to Current revision or deleted state.
_Avoid_: Primary index, id map

**Operation directory**:
The derived map from Op id to the outcome of its Batch, kept for the dedupe retention window.
_Avoid_: Dedupe cache, op log

**Segment**:
One unit of index build and merge, owning exactly one Rowset. Independent of Pack boundaries.
_Avoid_: Index segment (redundant), canonical segment, shard

**Rowset**:
An immutable, bounded set of Revisions in put-seq order that an index segment is built over; one per index segment, shared by all index definitions on it.
_Avoid_: Doc id space, segment (unqualified)

**Ordinal**:
A Revision's `u32` position within one Rowset. Meaningful only together with its Rowset id.
_Avoid_: Doc id, row number, physical position

**Index definition**:
One indexable interpretation of one field: `(field, index kind, definition hash)`. Has its own lifecycle and coverage: Registered, Backfilling, Active (every Segment carries it), Retired, then purged once no Segment carries it: only its id stays in the schema, as a tombstone, so it is never built again unless registered again. Kinds: text, filter, vector (one row per Put) and multi-vector (token vectors, 1..=`max_vectors` rows per Put; no Segment files yet, so Active once registered, ADR-0013).
_Avoid_: Index (when the generation is meant), mapping

**Backfill**:
Building a new or changed Index definition over existing Rowsets, from Projections (a vector definition: from the Packs), while the previous definition keeps serving.

**Activation**:
The Catalog change from which an Index definition is active for its Collection: searches read it from that Catalog version on, on every Node and Shard, and a definition it replaces of the same field and kind stops serving at that same version. It is made once every Node holding a Replica of the Collection has reported the definition Active on each Replica it holds; a create's definitions are active from the create. Distinct from a definition being Active on one Shard.
_Avoid_: Activation epoch (the design's earlier name), promotion, go-live

**Schema**:
A Shard's active fields and registered Index definitions, kept in its manifest.
_Avoid_: Mapping
_Avoid_: Reindex, rebuild (reserved for merges)

**Analyzer**:
The per-field pipeline that turns text into terms: tokenizer, lowercase, stop words, stemmer. Part of an Index definition's identity.
_Avoid_: Tokenizer (that is one stage), pipeline

**Impact tier**:
A subset of one term's postings in a Segment's text index, cut by BM25 tf part, with its own blocks and a bound (ADR-0014). A query reads a term's weak tier only for candidates that can still enter the top k.
_Avoid_: Tier alone (a Segment's merge tier is another thing), layer

**Codebook**:
The versioned, collection-level quantization parameters a vector index is built against: coarse centroids and the PQ centroids its codes use (older Codebooks hold SQ8 parameters instead, read until a retrain replaces them), and the drift baselines of the vectors held out of its training. The Shards of a Collection in one Engine share one version, trained across them and installed in each manifest by the Codebook trainer (ADR 0015); on a Server, the Catalog names the version every Replica on every Node installs, trained by the Collection's Trainer. A Segment's IVF lists name the version they were built with; after a new version is installed, an older one stays listed and searchable for the Segments whose lists still need it, and leaves once they are rebuilt.
_Avoid_: Centroids (that is one part), model

**PQ code**:
A vector's product-quantization code in an IVF list: the vector cut into `m` runs of dimensions (160 by default), each coded as the nearest of its 16 centroids, one nibble each (256 centroids and a byte each before thoth-ng-o1qu.4). A list holds its codes in blocks of 32 for fast scan. Always of the raw vector, never of its residual to a list centroid, so codes do not depend on a list (ADR 0012).
_Avoid_: Residual code, SQ8 (the one-byte-per-dimension code it replaced)

**ADC table**:
A query's asymmetric-distance table for one Codebook: per subspace, the query's term (squared L2, or inner product for inner product and cosine) against each of the 16 centroids, rounded to bytes (one bias per subspace, one step for all). Built once per query; a PQ code's distance is the sum of the `m` entries it picks, 32 codes at a time with byte shuffles.
_Avoid_: Lookup table, distance cache

**List-count schedule**:
How many lists a Codebook is trained with: the largest power of two at most the square root of the Rowset entries (dead revisions included) of the Collection's Shards in the Engine together (on a Server, of its Shards on every Node, which the Trainer asks), within `vector.ivf_list_count` and `vector.max_ivf_lists`, so lists double each time the Collection quadruples and stop at the cap (ADR 0011's C; the Shards' sum since thoth-ng-s2ev.1, ADR 0015). `VectorIndex::retrain_due` says when the installed Codebook falls behind it.
_Avoid_: Growth rule, nlist policy

**Codebook trainer**:
The Engine's background thread that keeps each Collection's vector definitions on one Codebook version across the Engine's Shards: each pass first installs the newest version any Shard holds in those behind it (convergence), then trains a version from a sample across the Shards and installs it in each when none is installed yet, one was lost, the list-count schedule wants more lists, or drift passes its threshold (ADR 0015).
_Avoid_: Retrainer, training job

**Drift**:
How much worse new vectors fit the installed Codebook than vectors of its training distribution did: their mean squared error to their list's centroid and to their decoded code, over the same errors of the vectors held out of its training (its baselines), the larger of the two ratios. Measured on each new Segment's first build, reported as `thoth_vector_codebook_drift`; above `vector.drift_retrain_ratio` it triggers a retrain (ADR 0015).
_Avoid_: Distribution shift (that is the cause), quantization error (that is one part)

**Resident lists**:
A Segment's whole IVF lists file kept in `memory.ann_resident_bytes`, verified once when loaded and admitted only into the pool's free room; a probe of it reads nothing from disk. A file the pool does not hold is probed list by list from disk (ADR 0011).
_Avoid_: List cache (it never evicts), hot lists

**Centroid group**:
One of about `sqrt(32 × nlist)` clusters of a Codebook's centroids, derived from them when the Codebook is first used to assign vectors. From 1,024 lists a vector is assigned among the centroids of its 32 nearest groups only, so a few percent of vectors land in a near but not the nearest list (ADR 0010). Queries rank every centroid.
_Avoid_: Super-centroid, coarse level, HNSW

**Coverage**:
The set of Seq ranges an Index definition or Projection has fully absorbed.
_Avoid_: Progress, lag (lag is the complement)

### Publication

**Index generation**:
An immutable published set of index artifacts for one or more Index definitions.

**Visibility generation**:
An immutable published set of DocKey exclusions (superseded, deleted-by-id, and completed Delete jobs).

**Manifest**:
The immutable per-Replica composition of canonical files, Index generations, a Visibility generation and derived checkpoints that a reader pins.
_Avoid_: Metadata file, superblock

**Pin**:
A reader's, job's or replica's hold on a Manifest and the files it references; nothing pinned is garbage-collected. A reader's pin lives in memory; a retention pin is durable, kept in the Manifest under its holder's name until the Shard releases it, as a Move's bootstrap needs, and holds compaction back past its Seq, which follows what the Move's destination holds once the source ships its log.
_Avoid_: Lock, lease

**Seal**:
The act of freezing a canonical file so it is immutable and may be indexed without a write lock. It rewrites no record: it appends a footer, writes a block directory and renames the log into place (ADR-0008).
_Avoid_: Flush, close, rotate

**Indexing lag**:
How far a Shard's search is behind its writes, in time: now minus the commit time of the oldest committed Seq that the Segments do not cover or the Visibility generation has not applied, or of the oldest Delete job not completed; 0 when caught up. The complement of Coverage and visibility together, measured in seconds rather than Seqs.
_Avoid_: Backlog (that is a count of Batches), freshness (that is the target)

**Ingest throttle**:
A Shard's rate limit on client appends while its Indexing lag is above `search.freshness_target`, set to a fraction of its recent derive rate, until the lag falls below `search.freshness_resume` (ADR-0007).
_Avoid_: Write stall (the PK directory's last-resort valve, ADR-0004), backpressure (the hard ingest budgets)

### Serving

**Server**:
The process that hosts one Engine and exposes it to network clients through the API. One Server owns one data directory.
_Avoid_: Node (kept for a member of a cluster), instance, daemon

**Catalog**:
The cluster's versioned record of its Nodes, its Collections and where each Shard's Replicas are. Per Collection: its Tenant, name, id, state, Shards with the hash range each owns, declared Fields and their Index definitions, the Index definitions active for it (Activation) and the reports toward the next ones, and its field dictionary, whose ids the change declaring each Field assigns. Per Shard: its Placement, its Primary Replica, its Primary term and its In-sync set. For a Shard with a Replication group: its Placement, each Replica in it as a Data Replica or a Search-only Replica, and its Shard incarnation; its Primary Replica, Primary term and Membership are the group's, not the Catalog's. Every change is one new immutable version, the same on every Node.
_Avoid_: Metadata store, registry, placement map, Schema (that is one Replica's)

**Field**:
A named top-level member of a document that the Collection's declaration lists, with the Index definitions it carries. A document member the Collection does not declare is refused.
_Avoid_: Column, attribute, property

**Coordinator**:
The part of the Server's handling of a request that is not local to one Shard: authenticate, look up the Collection, encode, route, fan out, merge.
_Avoid_: Router, gateway, broker

### Cluster

**Node**:
A Server as a member of a cluster. A Node is its data directory: a Server that starts on an empty one is a new Node, whatever its name or address. A Server that joins no cluster is a cluster of one Node.
_Avoid_: Host, machine, member, peer

**Leader**:
The Node that currently leads the cluster: Catalog changes pass through it, and it decides the changes a failed Node calls for. Never said of a Replica.
_Avoid_: Controller, master, coordinator (that is a request's)

**Voter**:
A Node whose agreement counts when the Catalog changes. The other Nodes, non-voters, hold the same Catalog without a say. A cluster has a voter count, 1, 3 or 5 as an operator sets it (3 by default): Nodes are seated in the order they join, as many as the largest odd number the count and the Nodes allow, and a count lowered takes the seats of the voters that joined most recently. The Leader is always a Voter, and keeps its seat when the count is lowered. A voter that is down (the Leader has had no answer from it for 3 seconds) keeps its seat until an operator call takes its vote; the seat then goes to a Node that is up and not far behind (lacking no more than 100 changes of the Leader's log).
Never said of a Replica: one that votes on its Shard's history is a Data Replica.
_Avoid_: Learner, observer

**Draining**:
The state of a Node an operator call marked so that no create places a Shard on it; the same call takes the mark away. A Node is removed from the cluster only while draining and named by no Placement, and once removed it is refused if it asks to join again: it comes back only on an empty data directory, as a new Node.
_Avoid_: Cordoned, decommissioning, evacuating

**Cluster level**:
The earliest release every Node of a cluster runs, as the Catalog records it: a release's `major.minor.patch`, so a build made before a version's tag is of that version's level. The Leader raises it by itself, by one Catalog change, once every Node is recorded at that release or a later one, and it never goes down; with `server.raise_cluster_level: manual` an operator's call raises it instead, holding it to keep going back possible. What an earlier release cannot read is used only at or above the level of the release that adds it; once a level is set, a Node of an earlier release neither joins nor is recorded at its start.
_Avoid_: Cluster version (the Catalog has a version), protocol version, feature flag, compatibility mode

**Cluster listener**:
A Node's third listener, for the other Nodes only: every call between Nodes goes to it, and carries the cluster key, the one secret every Node of a cluster holds. A Node is reached there at its cluster address.
_Avoid_: Peer port, internal API, RPC server

**Placement**:
Which Nodes hold a Shard's Replicas, as the Catalog records it. For a Shard with a Replication group it is what the Catalog asks for; what the group currently counts is its Membership.
_Avoid_: Assignment, allocation, placement map

**Reconcile**:
What a Node does at start and after each Catalog change it applies: it brings the Replicas the Catalog places on it into line with the Catalog, and records the Catalog version it reached, which it reports to the other Nodes. Then it reports to the Catalog the Index definitions not yet active that every Replica it holds has Active (Activation). Running it again changes nothing.
_Avoid_: Sync, converge, apply (that is the Catalog's, of a change)

**Primary Replica**:
The one Replica of a Shard that accepts its writes and answers gets of its Primary keys. For a Shard without a Replication group it is named by the Catalog, and only a Catalog change makes another Replica the Primary Replica. With one, the group elects it among its Data Replicas, and no Catalog change is involved. Never the bare word "primary": it is a Primary Replica or a Primary key.
_Avoid_: Leader (that is a Node), Shard leader, master, writer, owner, primary (alone)

**Secondary Replica**:
Every Replica of a Shard that is not its Primary Replica. Without a Replication group it copies the Primary Replica's Canonical log, and is in the In-sync set or Catching up. With one, it is a Data Replica or a Search-only Replica that applies the Batches the group committed.
_Avoid_: Follower, slave, backup, standby (it serves searches), secondary (alone)

**Primary term**:
A number per Shard that rises each time the Catalog names a Primary Replica for it, or, for a Shard with a Replication group, at each election of the group. A Replica refuses whatever is sent under a lower one. Always two words.
_Avoid_: Term (alone), epoch, generation

**In-sync set**:
The Replicas of a Shard that must each hold a Batch durably before it is acknowledged, as the Catalog records it. A Shard with a Replication group has none: a Batch is acknowledged once a majority of its Data Replicas hold it.
_Avoid_: ISR, quorum, replica set

**Catching up**:
The state of a Replica that copies its Shard's Canonical log and is not in the In-sync set: no acknowledgement waits for it.
_Avoid_: Learner, lagging, out of sync

**Move**:
Bringing up a Replica of a Shard on another Node and retiring the one it replaces, while the Shard serves, its writes included but for the Hand-over. The Catalog lists it on its Shard, under the id the change that starts it assigns and with its step, so a restarted Node takes it up where it stands; its source's retention pin is held under that id for as long as the Catalog lists it.
_Avoid_: Relocation, migration, rebalance (that is a policy that triggers Moves)

**Hand-over**:
The step of a Move at which its source stops serving the Shard's writes and gets, for good, ships the destination the tail of its log, and one Catalog change makes the destination the Primary Replica under the next Primary term. It is the only step of a Move at which the Shard's writes wait: one that meets it waits briefly at the Coordinator that routed it, or is refused with `Retry-After`.
_Avoid_: Handoff, cutover, switchover, failover (that replaces a lost Primary Replica; a search answer's `failover` member lists its Stale answers)

**Abort** (of a Move):
One Catalog change that abandons a Move before its hand-over, made by an operator's cancel or by the Leader once the destination makes no progress for the stall timeout, never at the catch-up while the source is down, the destination's copy maybe the Shard's only one: the destination leaves the Placement and removes what it copied, and the source is the Primary Replica again, under a Primary term above any the hand-over may have taken. A Move handed over is not aborted: it only finishes.
_Avoid_: Rollback (nothing is undone on the source), cancel (that is the operator's call that makes one)

**Trainer**:
The Node that trains a Collection's Codebooks: the one holding the Primary Replica of its lowest-numbered Shard, as the Catalog places it, so it is named, not elected. Where that Shard has a Replication group, it is the Node of lowest id among those holding its Data Replicas. It samples every Shard it reaches, trains a version, offers its file, and names the version and the file's hash in the Catalog; every Node then installs that version on the Replicas it holds. It retrains for the whole Collection when a Shard's Codebook is lost, the list count falls behind the entries of every Shard on every Node, or new vectors drift on a Node, as each Shard tells it; no other Node trains.
_Avoid_: Codebook trainer (that is the Engine's thread), Leader (that is the Catalog's), master

**Offered file**:
A file a Node lets the other Nodes copy, under a name, until it withdraws it. A Node copies one by its name, never by a path, and keeps it only if it hashes to the hash it was given: a Codebook's file, a Move's Packs and derived files, and the keyspaces and frames its source stages for it.
_Avoid_: Shared file, download, export (that is a Shard's)

### Replication

**Replication group**:
The Replicas of one Shard as the body that agrees on its history: its Data Replicas vote, and its Search-only Replicas follow. A Shard created with one Replica has none.
_Avoid_: Raft group, Shard group, cluster (that is the Nodes')

**Data Replica**:
A Replica that votes in its Shard's Replication group and counts toward the durability of an acknowledged Batch: a Batch is acknowledged once a majority of them hold it. It is indexed and serves searches as every Replica does.
_Avoid_: Voter (that is a Node), voting copy, indexed voter

**Search-only Replica**:
A Replica that applies its Shard's committed Batches and serves searches, and neither votes nor counts toward durability. It can be rebuilt from its Replication group at any time.
_Avoid_: Learner, read replica, Search Replica (every Replica serves searches)

**Membership**:
The Data Replicas and Search-only Replicas a Replication group currently counts, as the group itself agreed. The Placement is what the Catalog asks for; the Primary Replica brings the Membership to it, one change at a time.
_Avoid_: Configuration, In-sync set (that is a Shard's without a group), roster

**Replication WAL**:
Each Replica's log of the entries its Replication group proposes, in which the group agrees on their order before any is applied. It may hold entries that never commit; the Canonical log never does.
_Avoid_: Raft log, journal, second log

**Applied position**:
How far a Replica has applied its Replication group's committed entries to its Engine: the last entry applied and the last Seq it covers. An entry need not carry a Batch, so the entry can advance while the Seq stands still.
_Avoid_: Applied index, commit index (that is the group's), high-water mark

**Read barrier**:
A position in a Shard's history that its Primary Replica confirmed with a majority of Data Replicas after a get arrived. The get is answered once the Primary Replica's Applied position has reached it.
_Avoid_: Read index, lease, linearizable read

**Confirmation**:
A Replica's evidence that a position of its Shard's history was committed, obtained through a Read barrier and aged from the moment the Replica asked for it, on its own clock. A Replica answers an unflagged search only under one that is within the Freshness bound and that its Segments and Visibility generation cover.
_Avoid_: Heartbeat (it renews nothing), lease, probe (that is the asking)

**Freshness bound**:
The age past which a Confirmation no longer lets a Replica answer an unflagged search. Not `search.freshness_target`, which bounds a Replica's Indexing lag.
_Avoid_: Staleness limit, lease duration, freshness (alone)

**Stale answer**:
A Shard's part of a search answered by a Replica that may not answer it within the Freshness bound, from its own committed view, because the search asked `allow_stale` and none of the Shard's Replicas could answer it fresh. The answer lists the Shard in its `failover` member, a name of the API only: no Primary Replica is replaced, and the word means nothing else here.
_Avoid_: Failover (outside the API's `failover` member: replacing a lost Primary Replica is an election, or a Hand-over), dirty read, degraded read

**Replication checkpoint**:
A Replica's durable record, published with its Manifest, of how far it has applied its Shard's history: its Applied position, the Membership, the Shard incarnation, and the time and rules that make every Replica apply an entry alike.
_Avoid_: Checkpoint (alone: a Manifest holds derived checkpoints), snapshot

**Shard snapshot**:
A Shard's export together with the Applied position it covers, from which a Replica behind its group's Replication WAL is brought up.
_Avoid_: Snapshot (alone: a Snapshot cut is a Delete job's), backup, base copy

**Replica generation**:
One whole state of a Replica on its Node. Installing a Shard snapshot stages a new one beside the current one and switches to it once it is durable; until then the current one stays recoverable. The Node's durable selection record, kept outside the Shard directory, names the one the Replica serves.
_Avoid_: Generation (alone: Index and Visibility generations are a Manifest's), version

**Shard incarnation**:
A number per Shard that rises each time an operator starts its Replication group anew from one surviving Replica, or from none, accepting the loss. A Replica refuses whatever is sent under another than its own.
_Avoid_: Epoch, generation, Primary term (that rises at each election)

**Replica incarnation**:
The identity a Search-only Replica has in its Replication group, which the Catalog gives it as it places it, and gives it anew when its state on its Node is lost. Its group's Primary Replica takes the incarnation lost out of the Membership and adds the new one, which starts empty; nothing sent to the one lost reaches the new one. A Data Replica's identity in its group is its Node's.
_Avoid_: Replica id, learner id, Shard incarnation (that is the whole group's)

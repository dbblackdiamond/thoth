---
status: accepted
---
# Each Replica builds its own Segments; nothing derived is shipped between Replicas

The Replicas of a Shard exchange the Canonical log and nothing else. Each one builds its Rowsets, Segments, vector lists and kill sets from its own copy of the log, and runs its own compaction and merges (`docs/design/clustering-design.md` section 9.5). Replicas therefore agree on Seqs and DocKeys and differ in Packs, Segments and ordinals. A Move is the one exception, and only at its start: the new Replica begins from a copy of the files and diverges from there.

## Considered Options

- **Ship built Segments from the Primary Replica** (Lucene's segment replication). The index-build CPU is paid once per Shard, not once per Replica. Rejected for now: it needs a file-shipping protocol with its own pins and crash cases, it ties every Secondary Replica's merges and file retention to the Primary Replica's schedule, and a new Primary Replica would have to take over files it did not build. It stays possible later as an optimisation behind the same replication rules.

## Consequences

- The index-build CPU, the build memory and the merge I/O are paid once per Replica. Ingest capacity must be sized for that on every Node that holds a Replica.
- Nothing that crosses a Node boundary may name a Pack, a Segment or an ordinal: searches between Nodes name DocKeys, and a pagination token names the Replica that answered.
- Two Replicas at the same Seq can rank a tie differently or differ in approximate vector results, so a paged search stays on the Replicas that answered its first page while they are in sync.

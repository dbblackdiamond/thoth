# The replication prototype measured against a Collection of one copy

Bead `thoth-ng-5eyq.15`. Status: **tools built and checked on a laptop; no figures yet.** Each
table below is filled from one run on plexsrv, citing the results directory it came from. Every
results directory holds the commands run (`cmd.txt`), the commit and `uname -a` (`meta.txt`),
and the host's `lscpu`, memory and disk (`meta/host.txt`).

The measures are those of the replication design, section 12 (`docs/design/replication-wal-design.md`),
and the bead's comments: the heartbeat comparison, and the parameters marked
`shortcut: ... thoth-ng-5eyq.15` in the code (section 12 of this report).

## 1. Setup

| | |
|---|---|
| Host | plexsrv: Intel i7-8086K, 6 cores / 12 threads, 31 GB RAM, WD Black SN750 500 GB NVMe (ext4 on LVM), Ubuntu 22.04, kernel 5.15 |
| Commit | _fill: `meta.txt`_ |
| Dataset | `~/bench-data/cohere-1m`: 1M × 1024-dim f32 (Cohere Wikipedia embed-multilingual-v3), text from `corpus.jsonl`, `queries.fbin` and `queries.jsonl`, `gt-ip-k10-1M.ibin` |
| Collection | `bench`: `DOCS` documents (1,000,000 unless stated), `SHARDS` Shards (1), fields `text`, `cohort` (filter) and `embedding` (1024 dims, inner product), filled by the `api` workload in batches of `FILL_BATCH` (100) by 8 clients |
| (a) | One Node, a Collection of one copy, as on `main`: no cluster key, no Replication group |
| (b) | 4 Nodes on the same host, one cluster: each Shard's Replication group holds 3 Data Replicas (`data_replicas: 3`) and 1 Search-only Replica (`search_replicas: 4`), one on each Node |
| Server settings | Defaults (Freshness bound 30 s, probe interval 1 s, clock margin 100 ms, heartbeat 1 s), but `max_shards_per_collection: 1024` and `max_collections_per_tenant: 64`. Each Node's engine is sized to the whole host (`cpu.cores: 0`), unpinned |

`scripts/repl-measures/cluster.sh` starts the Nodes, each in its own directory with its own data
dir and ports, all on loopback (API on `PORT` + 10(I-1), admin +1, cluster listener +2). Node 1
starts the cluster; the others join it through `POST /cluster/join` on their own admin listener.
It creates a Collection, sending the create again while it answers 503 (each Shard's group not
yet led), and kills, stops, hangs and restarts Nodes by the PIDs it started. `cluster.sh W roles
bench` names which Node holds the Primary Replica, the other Data Replicas and the Search-only
Replica of Shard 0, from `/cluster/placement` and each Node's `thoth_replication_primary_replicas`.

## 2. Runbook

Run on plexsrv, under the benchmark lock, one step at a time or one sequence at a time. The
whole runs in about 3 hours (estimates below; replace them with the measured times).

**Prerequisites.**

```bash
git clone /path/to/thoth.bundle ~/thoth-repl && cd ~/thoth-repl
git checkout <commit> && git rev-parse HEAD            # the commit the report cites
export PATH="$HOME/.cargo/bin:$PATH"
cargo build --release                                  # thoth-server, thoth-bench, op-load
export SET=$HOME/bench-data/cohere-1m R=$HOME/repl-results W=$HOME/repl-work
df -h $HOME                                            # about 50 GB free
ulimit -n; ulimit -Hn                                  # cluster.sh raises the soft limit to the hard
```

Each command below is run as `flock /tmp/thoth-bench.lock thoth-bench/scripts/repl-measures/run.sh STEP`,
from the checkout. `THOTH_LOG` is left unset (the Server's default, INFO): both configurations
log alike.

| # | Step | What | Expected time | Disk under `W` at its peak |
|---|---|---|---|---|
| 0 | `meta` | host description into `R/meta/host.txt` | 1 s | 0 |
| 1 | `all-one` | (a): `fill one`, `writes`, `gets`, `fresh`, then the data deleted | 15 min | about 6 GB (3.6 GB for 1M documents, plus the write runs') |
| 2 | `all-repl` | (b): `fill repl`, `writes`, `gets`, `fresh`, `f1`, `f2`, `f3`, `f4`, `f5`, `f5i`, then the data deleted | 60 min (f5 and f5i: up to 15 min each) | about 35 GB: 4 Replicas × (3.6 GB of Shard + up to 3.5 GB of Replication WAL), the write runs' documents, and a staged Shard snapshot during f5 |
| 3 | `all-idle` | idle cost: (a) and (b) at 0, 1, 100 and 500 Shards a Node at a 1 s heartbeat; (b) at 100 and 500 at 2 s and 5 s; (b) at 500 at a 1 s heartbeat and a 5 s probe interval. Each its own Nodes, deleted after | 50 to 80 min (13 runs: settle 60 s, idle 120 s; a 500-Shard create on (b) waits until every group is led, longer at a 5 s heartbeat, up to the 20 min `cluster.sh create` allows) | under 1 GB (empty Shards) |
| 4 | `all-hb` | failover time at a 1, 2 and 5 s heartbeat, 3 kills each, a small Collection | 12 min | under 1 GB |

`run.sh` checks before each heavy step that `MIN_FREE_GB` (8) stays free, and stops otherwise.
Before step 2, read `R/fill-one/du.txt`: (b) holds about 4 × that, plus about as much again in
Replication WAL (each Replica keeps the last 10,000 to 11,000 entries, a batch of `FILL_BATCH`
documents each). If that and 8 GB do not fit, run step 2 with `DOCS=500000` and step 1 again
with it, so both configurations hold the same documents.

**Steps alone.** `run.sh fill one|repl` leaves its Nodes running; the steps after it (`writes`,
`gets`, `fresh`, `f1` to `f5i`) run against them; `run.sh clean` deletes them. A failed step
leaves the Nodes running: `run.sh stop` (data kept) or `run.sh clean`. A step run again keeps
the earlier run's directory as `R/<step>.<its time>` and writes a new `R/<step>`.

**Cleanup.** `run.sh clean` (stops the Nodes, deletes `W`); `rm -rf $W-idle $W-hb` if an idle or
hb step was interrupted. Results stay in `R`. Check that no `thoth-server` started from `W` still
runs: `pgrep -af "$W"`, then `kill` those PIDs only.

## 3. Write throughput and acknowledgement latency

`run.sh writes` (after `fill`): `op-load --kind write`, each run until its `--requests` or `DUR`
(60 s), to every Node in turn (to the Primary Replica's Node only for `-primary`). A write stores
new documents and is acknowledged once committed: on (b), once 2 of 3 Data Replicas hold it in
their Replication WAL and the Primary Replica applied it.

| Run | (a) docs/s | (a) p50 ms | (a) p99 ms | (b) docs/s | (b) p50 ms | (b) p99 ms | (b) 429 / 503 |
|---|---|---|---|---|---|---|---|
| batch 1, 1 client (serial) | | | | | | | |
| batch 1, 1 client, Primary Replica's Node only | n/a | n/a | n/a | | | | |
| batch 1, 8 clients | | | | | | | |
| batch 1, 64 clients | | | | | | | |
| batch 100, 1 client | | | | | | | |
| batch 100, 16 clients | | | | | | | |
| fill (`api`, batch 100, 8 clients) | | | | | | | |

Sources: `R/writes-{one,repl}/write-*.json`, `R/fill-*/api.json`.

## 4. Exact gets and the Read barrier

`run.sh gets`: `op-load --kind get` on `doc-<x>`, x random below `DOCS`, 1 and 64 clients for
60 s, to every Node in turn; then 500 gets a second for 60 s, for the CPU a get costs above
idle. On (b) a get goes to the Primary Replica, which takes a Read barrier (a quorum round of its
own) before it reads; on (a) it reads at once.

| | (a) | (b) | (b) less (a) |
|---|---|---|---|
| gets/s, 1 client | | | |
| p50 / p99 ms, 1 client | | | |
| p50 / p99 ms, 1 client, Primary Replica's Node only | n/a | | |
| gets/s, 64 clients | | | |
| p50 / p99 ms, 64 clients | | | |
| CPU ms per get at 500/s, all Nodes, idle subtracted | | | |

The Read barrier's cost is the last column: latency and CPU above a Collection of one copy. Sources:
`R/gets-*/get-*.json`, `an-cpu-idle.json`, `an-cpu-get-r500.json`.

## 5. Disk bytes written per ingested byte, and peak disk occupancy

Storage bytes written are `/proc/<pid>/io` `write_bytes`, summed over the Nodes (the bytes each
process caused to be written to storage, page-cache writeback included; logs included). The
ingested bytes are the request bodies `op-load` sent (JSON, vectors as base64 f16).

| | (a) | (b) all Nodes | (b) Primary Replica's Node | (b) each other Data Replica | (b) Search-only Replica |
|---|---|---|---|---|---|
| bytes written / ingested byte, batch 100, 16 clients | | | | | |
| bytes written / ingested byte, batch 1, 64 clients | | | | | |
| bytes written during the fill, per document | | | | | |
| data on disk after the fill (`du.txt`) | | | | | |

Peak occupancy during a Shard snapshot install (f5) and an interrupted one (f5i), sampled every
0.5 s (`--du`):

| | before | peak, the returning Replica's Node | peak, all Nodes | peak rise of the filesystem's used bytes | staged at the kill | left staged once caught up |
|---|---|---|---|---|---|---|
| install (f5) | | | | | n/a | |
| interrupted install (f5i) | | | | | | |

Sources: `R/writes-*/an-amp-*.json`, `R/fill-*/an-cpu.json`, `R/f5*/an-peak.json`,
`R/f5i-*/staged-at-kill.txt` and `R/f5*/staged-after.txt` (`du -sk` of each staged Shard
snapshot; an empty file: none).

## 6. Time to resume writes, exact gets and complete searches

Clients during each scenario: writes (20/s, batch 1), gets (20/s) and hybrid searches (10/s
without, 10/s with `allow_stale`), open loop, sent only to Nodes that stay up (a client of a
killed Node fails for want of a connection, not for the cluster). A complete search is answered
200 with every Shard fresh. `first ok` is from the event until the first answer 200 to a request
sent after it; `gap` the longest time without an answer 200.

| Scenario (event) | writes first ok / gap s | gets first ok / gap s | searches first ok / gap s | searches with `allow_stale`: flagged / refused |
|---|---|---|---|---|
| f1: Primary Replica's Node killed (SIGKILL) | | | | |
| f1: it restarts | | | | |
| f2: 2 of 3 Data Replica Nodes killed, Primary Replica's among them, 60 s | | | | |
| f2: both restart (resume from their start) | | | | |
| f3: Primary Replica's Node hung (SIGSTOP), 40 s | | | | |
| f3: it resumes (SIGCONT) | | | | |

Sources: `R/f{1,2,3}-*/an-resume.json`, `events.jsonl`.

## 7. Recovery after a short outage and past the Replication WAL's retention

| | outage | entries missed | ready after start, s | caught up after start, s | install seen | loopback bytes during catch-up |
|---|---|---|---|---|---|---|
| f4: a Data Replica's Node down `OUTAGE` s (30) under 100 writes/s | | | | | n/a | |
| f5: down past the retention, back by a Shard snapshot | | | | | | |
| f5i: as f5, killed while its Shard snapshot stages, started again | | | | | | |

Caught up: the returning Replica applied as many entries as the most advanced other Replica had
when it started. f5's recipe: the Data Replica X is killed; `ENTRIES` (15,000) writes commit; the
other Data Replica Y purges past X's position; the Primary Replica's Node stops by SIGTERM,
handing the role to Y, and starts again; X starts and Y sends it a Shard snapshot. Sources:
`R/f{4,5,5i}-*/an-catchup.json`, `installs.txt`, `an-cpu-install.json`.

## 8. Idle cost of many Shard groups

`run.sh all-idle`: Nodes started afresh, a Collection of N Shards created (on (b) every Node
holds a Replica of each Shard: 3 Data Replicas and the Search-only Replica), 60 s to settle, then
120 s sampled. Per Node; elections are rises of the summed Primary terms of its Replicas.
Network is the host's loopback (`/sys/class/net/lo/statistics`), which carries every Node's
traffic: the Server counts no transport bytes or messages of its own.

| Config | Shards a Node | CPU % of a core | RSS MiB | threads | context switches/s | loopback KB/s (host) | elections |
|---|---|---|---|---|---|---|---|
| (a) | 0 | | | | | | n/a |
| (a) | 1 | | | | | | n/a |
| (a) | 100 | | | | | | n/a |
| (a) | 500 | | | | | | n/a |
| (b) | 0 | | | | | | |
| (b) | 1 | | | | | | |
| (b) | 100 | | | | | | |
| (b) | 500 | | | | | | |

Sources: `R/idle-*/an-idle.json`.

## 9. Heartbeat: 1 s against 2 s and 5 s

`server.replication_heartbeat` (a measurement setting, default 1 s; the owner's 2026-12-16
decision: 1 s first, raised only if the idle CPU of many groups asks for it) sets each
Replication group's heartbeat, with an election timeout of 3 to 4 heartbeats. Scaled with it:
openraft's lease (the longest election timeout), the step-down margin (three longest
election timeouts: 12 s at 1 s) and a probe's wait (two heartbeats, at least 2 s). Fixed: a
get's Read barrier wait (2 s), a search's lease wait (1 s), a planned stop's hand-over waits (2 s
each, 5 s in all), the step-down check's 1 s poll, `search_probe_interval` (set to the heartbeat
in these runs), and the Catalog's own Raft (500 ms heartbeat).

| Heartbeat | probe interval | Shards a Node | CPU % a Node | context switches/s | loopback KB/s | writes resume after a Primary Replica's Node is killed, s (3 kills) | searches resume, s |
|---|---|---|---|---|---|---|---|
| 1 s | 1 s | 100 | | | | | |
| 1 s | 1 s | 500 | | | | | |
| 2 s | 2 s | 100 | | | | | |
| 2 s | 2 s | 500 | | | | | |
| 5 s | 5 s | 100 | | | | | |
| 5 s | 5 s | 500 | | | | | |
| 1 s | 5 s | 500 | | | | n/a | n/a |

The last row separates the probes' share from the heartbeats'. Failover times come from
`run.sh hb` on a Collection of one Shard: `R/hb-*/an-hb.json` holds, per kind, the longest time
without an answer 200 after each of the 3 kills and their median (from `R/hb-*/r*/an-resume.json`).
Report the median and the range. A new Primary Replica can lead only once the former one's lease
has run out, so a write's failover is expected near the lease plus an election timeout, about 7
to 8 heartbeats; a figure far from that needs explaining. "searches resume" is the
`search` kind (without `allow_stale`); give `search-allow-stale` beside it if it differs.

## 10. Freshness: probe latency, Confirmation age, Visibility lag, refused and flagged searches

Probe latency: each Replica's `thoth_replication_confirmation_age_seconds`, set as each probe
completes (the time since the probe was asked: its round trip, the wait for the heartbeat it
rides, and the wait until the Replica applied through it), sampled each second. Confirmation age
at view selection: `confirmation_age_ms` in each search answer, the age of the youngest
Confirmation whose Seq the answering view covers (`Freshness::check`). Under writes it is the
probe latency plus the time the view takes to reach that Seq, so it follows the Visibility lag
and is well above the probe latency: it is the figure to set against the Freshness bound (30 s
less the 100 ms margin). Visibility lag: for each Shard
part of an answer, the age at its send of the oldest write acknowledged before it that the part
does not cover (it covers Seqs through the lower of `indexed_seq` and `visibility_seq`); 0 when
it covers every acknowledged write.

| Condition | probe latency p50 / p99 ms (Search-only Replica) | Confirmation age p50 / p99 ms | Visibility lag p50 / p99 s | refused % | flagged % (`allow_stale`) |
|---|---|---|---|---|---|
| (a) normal load (`fresh`) | n/a | n/a | | | n/a |
| (b) normal load (`fresh`) | | | | | |
| (b) "partition", minority side: f2's 60 s without a quorum | | | | | |
| (b) hung Primary Replica: f3 | | | | | |
| (b) rebuild: f5 while the Replica installs | | | | | |

Sources: `R/fresh-*/an-freshness*.json`, `an-probe.json`, `R/f*/an-freshness*.json`.

## 11. Not measured, and why

- **A real network partition.** No root on plexsrv: no iptables, tc or network namespaces. The
  stand-ins are named in each row: SIGKILL (a crash), SIGSTOP (a hung Node: its process takes
  no CPU and answers nothing, its sockets stay open, so peers see timeouts, not refusals), and
  the loss of 2 of 3 Data Replicas (what a minority side sees: no Primary Replica, no quorum).
- **The isolated side of a partition.** With a real partition the former Primary Replica and a
  Search-only Replica beside it stay up and keep answering clients on their side, and must fail
  the read checks. A killed or stopped process answers no client, so this case is not
  reproduced here; the cluster simulation and `tests/freshness.rs` cover it.
- **Network traffic per Node, and by kind (heartbeats, probes, writes).** The Server counts no
  transport bytes or messages. Loopback counters give the host's total, every Node's traffic and
  the clients' together; the idle runs have no clients, so there the figure is the Nodes' own.
- **Search throughput and indexing lag at 5, 8 and 12 indexed Replicas with five Data
  Replicas** (design section 12, stage 4): one host of 6 cores cannot hold them apart.
- **Write latency during search scale-out** (stage 4): the prototype adds no Search-only
  Replica to a running Collection by an operation.
- **Crash and partition tests with compaction and Delete jobs**: correctness, not cost; the
  cluster simulation (thoth-ng-5eyq.14) and the crash tests check them.

## 12. The parameters the code's shortcuts leave to this bead

| `shortcut:` (file) | What it fixed provisionally | Figure that informs it |
|---|---|---|
| Freshness bound 30 s, probe interval 1 s, clock margin 100 ms (`thoth-server/src/config.rs`) | Defaults | Section 10: Confirmation age and Visibility lag against the bound; section 9's last row: the probes' idle cost |
| Every Replica probes, used by searches or not (`groups.rs`, `probe`) | One probe a Shard a second per Replica | Section 8 and section 9's last row |
| The heartbeat, a measurement setting (`groups.rs`, `beat`) | 1 s | Section 9 |
| Each Replication group holds its own write budget (`thoth-replication/src/group.rs`, `Budget::of`) | A Node's budget times its groups | Section 3's 429 / 503 column; RSS under concurrent writes |
| Backpressure refused at once, 429 (`groups.rs`) | No wait for budget | Section 3's 429 column |
| A Replica is known not to answer only once it refused (`groups.rs`, `search_copy`) | No readiness hints | Section 6: searches' gap after each event |
| The first stale Replica answers, however far behind (`coordinator/search.rs`) | No choice by coverage | Section 10: the flagged answers' lag in Seqs (`fo` in the timelines) |
| 64 Confirmations held (`thoth-replication/src/freshness.rs`) | Matters only below a probe interval of bound / 64 (0.47 s) | Not reached: no probe interval below 1 s is run |

## 13. Limitations

- **One host.** All 4 Nodes of (b) share one CPU of 6 cores, one NVMe and one page cache, so a
  write's three durable appends contend for one disk, and (b)'s Nodes compete for CPU with each
  other and with the clients. (a) has the host to itself. Absolute figures of (b) are worse than
  on 4 hosts; the comparison overstates the cost of replication.
- **Loopback network.** Round trips are microseconds, not the 100 to 500 µs of a LAN: Read
  barriers, probes and commits look cheaper than across hosts.
- **The partition stand-ins** of section 11.
- **One run each**, unless stated; elections are randomized, so failover times vary run to run
  (section 9 gives three each).
- **Plex Media Server** runs on plexsrv, idle; other benchmarks are held off by the lock.
- **The Mac runs** of these scripts (thoth-ng-5eyq.15) only checked that they work; none of their
  numbers is a result.

## 14. Found while building the tools

- **thoth-ng-5eyq.54, fixed before any figure here.** The Primary Replica of a group with a
  Search-only Replica kept a core busy at idle and wrote one INFO log line a turn: it let the
  Search-only Replica's log revert at each change of its metrics, and openraft sends its metrics
  at every turn of its core, changed or not, so each call woke the loop again. On a laptop, 4
  Nodes, one Shard: 149% of a core on the Primary Replica's Node (log lines filtered), 4.7 GB of
  log in 4 minutes; 0.5% after the fix (commit c8a57afc on `feat/new-ha-prototype`). Its fix
  re-allows once each half second at most. Measure on a commit that holds it.

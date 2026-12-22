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
| (a) | One Node of the same binary as (b) (this branch, at the commit cited, not `main`), alone with no cluster key, holding a Collection of one copy: no Replication group, no Replication WAL |
| (b) | 4 Nodes on the same host, one cluster: each Shard's Replication group holds 3 Data Replicas (`data_replicas: 3`) and 1 Search-only Replica (`search_replicas: 4`), one on each Node |
| Server settings | Defaults (Freshness bound 30 s, probe interval 1 s, clock margin 100 ms, heartbeat 1 s), but `max_shards_per_collection: 1024` and `max_collections_per_tenant: 64`. Each Node's engine is sized to the whole host (`cpu.cores: 0`), unpinned |

`scripts/repl-measures/cluster.sh` starts the Nodes, each in its own directory with its own data
dir and ports, all on loopback (API on `PORT` + 10(I-1), admin +1, cluster listener +2). Node 1
starts the cluster; the others join it through `POST /cluster/join` on their own admin listener.
It creates a Collection, sending the create again while it answers 503 (each Shard's group not
yet led), and kills, stops, hangs and restarts Nodes by the PIDs it started, printing the time
just before each signal. `cluster.sh W roles bench` names which Node holds the Primary Replica,
the other Data Replicas and the Search-only Replica of Shard 0, from `/cluster/placement` and
each Node's `thoth_replication_primary_replicas`, asking any Node that answers (not Node 1, which
a failure step may have killed or stopped), and fails unless exactly one Node reports a Primary
Replica within 60 s: the failure steps need a Collection of one Shard. It makes W afresh with a
`.repl-measures` marker, refuses a W without it, and refuses to start on a port anything listens
on.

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
| 1 | `all-one` | (a): `fill one`, `writes`, `gets`, `fresh`, then the data deleted | 20 min (`writes` waits after each run until the Node's writing settles, 5 s to 5 min) | about 6 GB (3.6 GB for 1M documents, plus the write runs') |
| 2 | `all-repl` | (b): `fill repl`, `writes`, `gets`, `fresh`, `f1`, `f2`, `f3`, `f4`, `f5`, `f5i`, then the data deleted | 70 min (`writes` as above; f5 and f5i: up to 15 min each) | about 35 GB: 4 Replicas × (3.6 GB of Shard + up to 3.5 GB of Replication WAL), the write runs' documents, and a staged Shard snapshot during f5 |
| 3 | `all-idle` | idle cost: (a) and (b) at 0, 1, 100 and 500 Shards a Node at a 1 s heartbeat; (b) at 100 and 500 at 2 s and 5 s; (b) at 500 at a 1 s heartbeat and a 5 s probe interval. Each its own Nodes, deleted after | 50 to 80 min (13 runs: settle 60 s, idle 120 s; a 500-Shard create on (b) waits until every group is led, longer at a 5 s heartbeat, up to the 20 min `cluster.sh create` allows) | under 1 GB (empty Shards) |
| 4 | `all-hb` | failover time at a 1, 2 and 5 s heartbeat, 3 kills each, a small Collection; each kill's window 20 s + 20 heartbeats (40, 60, 120 s) | 17 min | under 1 GB |

**Disk.** Each step estimates what it adds (`DIMS` × 4 bytes a document on each Replica, in its
Shard and, on (b), its Replication WAL, which keeps about the last 11,000 entries of `FILL_BATCH`
documents: about 15% over what 1M documents measured) and refuses to start unless that plus
`MIN_FREE_GB` (8) is free on `W`'s filesystem. At 1M documents: `fill one` 5 GB, `fill repl`
33 GB (so 41 GB free), `writes` 2 GB on (a) and 5 GB on (b), `f5` and `f5i` 6 GB (a staged
Shard snapshot beside the old data), the others 1 GB. A watchdog runs beside every step but
`meta`, `stop` and `clean`: when less than `MIN_FREE_GB` is free, it stops every Node of `W`,
`W-idle` and `W-hb` (SIGTERM, data kept), writes `R/disk-full`, and fails the step. If `fill
repl` is refused, run step 2 with `DOCS=500000` and step 1 again with it, so both configurations
hold the same documents.

**Steps alone.** `run.sh fill one|repl` leaves its Nodes running; the steps after it (`writes`,
`gets`, `fresh`, `f1` to `f5i`) run against them; `run.sh clean` deletes them. A failed step
leaves the Nodes running: `run.sh stop` (data kept) or `run.sh clean`. A step run again keeps
the earlier run's directory as `R/<step>.<its time>` and writes a new `R/<step>`.

**Cleanup.** `run.sh clean` stops the Nodes of `W` and deletes `W`. An `idle` or `hb` step that
fails cleans its own Nodes and data on its way out; if one was killed outright, run
`thoth-bench/scripts/repl-measures/cluster.sh $W-idle clean` and `cluster.sh $W-hb clean`: they
signal only the PIDs they started, and delete a directory only if it holds the `.repl-measures`
marker `cluster.sh start` writes. Results stay in `R`. Then check that no `thoth-server` started
from `W` still runs: `pgrep -af "$W"`, and `kill` those PIDs only.

## 3. Write throughput and acknowledgement latency

`run.sh writes` (after `fill`): `op-load --kind write`, each run until its `--requests` or `DUR`
(60 s), to every Node in turn (to the Primary Replica's Node only for `-primary`). A write stores
new documents and is acknowledged once committed: on (b), once 2 of 3 Data Replicas hold it in
their Replication WAL and the Primary Replica applied it. Before the first run, and after each,
the step waits until the Nodes' writing settles (under `SETTLE_BPS`, 1 MiB/s, over 10 s, at most
5 min): fill's flushes and compaction count in no run, and each run's own count with it (section
5). Each percentile is over the run's answers 200: quote n (`successful` in its summary) beside
it; batch 100 with 1 client sends 500 requests, so its p99 rests on 5.

| Run | (a) docs/s | (a) p50 / p99 ms (n) | (b) docs/s | (b) p50 / p99 ms (n) | (b) 429 / 503 |
|---|---|---|---|---|---|
| batch 1, 1 client (serial) | | | | | |
| batch 1, 1 client, Primary Replica's Node only | n/a | n/a | | | |
| batch 1, 8 clients | | | | | |
| batch 1, 64 clients | | | | | |
| batch 100, 1 client | | | | | |
| batch 100, 16 clients | | | | | |
| fill (`api`, batch 100, 8 clients) | | | | | |

Sources: `R/writes-{one,repl}/write-*.json`, `R/fill-*/api.json`.

## 4. Exact gets and the Read barrier

`run.sh gets`: `op-load --kind get` on `doc-<x>`, x random below `DOCS`, 1 and 64 clients for
60 s, to every Node in turn; then 500 gets a second for 60 s, for the CPU a get costs above
idle. On (b) a get goes to the Primary Replica, which takes a Read barrier (a quorum round of its
own) before it reads; on (a) it reads at once. Latency leaves out each run's first 5 s
(connections opened, caches warmed): `an-lat-get-*.json`, which give n; throughput is the
whole run's (`get-*.json`).

| | (a) | (b) | (b) less (a) |
|---|---|---|---|
| gets/s, 1 client | | | |
| p50 / p99 ms (n), 1 client | | | |
| p50 / p99 ms (n), 1 client, Primary Replica's Node only | n/a | | |
| gets/s, 64 clients | | | |
| p50 / p99 ms (n), 64 clients | | | |
| CPU ms per get at 500/s, all Nodes, idle subtracted | | | |

The Read barrier's cost is the last column: latency and CPU above a Collection of one copy. Sources:
`R/gets-*/get-*.json`, `an-lat-get-*.json`, `an-cpu-idle.json`, `an-cpu-get-r500.json`.

## 5. Disk bytes written per ingested byte, and peak disk occupancy

Two series, each from the last sample at or before a run's start to when the Nodes' writing
settled after it (section 3):

- **Bytes dirtied per Node**: `/proc/<pid>/io` `write_bytes`, summed over the Nodes. It counts
  the bytes a process dirtied for storage when it dirtied them: data later dropped before or after
  writeback still counts (a Replication WAL segment purged, a file deleted by compaction), and the
  filesystem's journal does not. The Servers' logs count too: each run's log bytes are in
  `log-bytes.txt` (a line a request at INFO), to subtract. A Node started inside a window counts
  from 0; what a Node did between its last sample and its end (SIGKILL) is lost.
- **Bytes written to the device**: sectors written to `W`'s block device (`/sys/dev/block/M:m/stat`
  x 512, no root needed), every process's, the journal included, Plex's and the clients' as well.

The denominator is the request bodies `op-load` sent (`body_bytes`): JSON with the vectors as
base64 f16 and the text, not the bytes a document takes once stored. A ratio of 3 on (b)
therefore does not mean each of 3 Replicas stored the document once.

| | (a) | (b) all Nodes | (b) Primary Replica's Node | (b) each other Data Replica | (b) Search-only Replica | device, (a) / (b) |
|---|---|---|---|---|---|---|
| bytes dirtied / request body byte, batch 100, 16 clients | | | | | | |
| bytes dirtied / request body byte, batch 1, 64 clients | | | | | | |
| bytes dirtied during the fill, per document | | | | | | |
| data on disk after the fill (`du.txt`) | | | | | | n/a |

Peak occupancy during a Shard snapshot install (f5) and an interrupted one (f5i): every 0.2 s from
the returning Replica's start, the bytes of the Shard snapshots it stages (its
`collections/*/*.snapshot.staged*` alone, cheap to walk) and the filesystem's used bytes; each
Node's whole directory only at the step's start and end (a walk of every file each tick would
perturb the host). `longest_step_s` in `an-staged.json` shows the 0.2 s loop kept pace.

| | each Node's data at start / end | peak staged, the returning Replica | peak rise of the filesystem's used bytes from its start | staged at the kill | left staged once caught up |
|---|---|---|---|---|---|
| install (f5) | | | | n/a | |
| interrupted install (f5i) | | | | | |

Sources: `R/writes-*/an-amp-*.json` (`per_ingested_byte`, `disk_per_ingested_byte`),
`log-bytes.txt`, `R/fill-*/an-cpu.json`, `R/f5*/an-peak.json`, `R/f5*/an-staged.json`,
`R/f5i-*/staged-at-kill.txt` and `R/f5*/staged-after.txt` (`du -sk` of each staged Shard
snapshot; an empty file: none).

## 6. Time to resume writes, exact gets and complete searches

Clients during each scenario: writes (20/s, batch 1), gets (20/s) and hybrid searches (10/s
without, 10/s with `allow_stale`), open loop, sent only to Nodes that stay up (a client of a
killed Node fails for want of a connection, not for the cluster). A complete search is answered
200 with every Shard fresh. Each event is stamped when its action was sent: a SIGKILL, SIGSTOP
or SIGCONT just before the signal (the moment peers can first notice), a restart when it was
asked. f2 sends SIGKILL to both Nodes in one call (`cluster.sh kill I J`), so the majority is
lost at one moment, the event's. `first ok` is from the event until the first
answer 200 to a request sent after it (in its window or a later one); `gap` the longest time
without an answer 200 until the next event. Windows are 20 s + 20 heartbeats (40 s at 1 s; f2's
outage at least 60 s, past the 30 s Freshness bound). A gap flagged `censored` ran to the
window's end: write it "> gap". Each row rests on one run.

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
when it started, read from its `/metrics` at the time scraped. "After start" counts from its
restart (`restart X`; in f5i the restart after the interrupted install). f5's recipe: the Data
Replica X is killed; `ENTRIES` (15,000) writes commit; the other Data Replica Y purges past X's
position; the Primary Replica's Node P stops by SIGTERM, handing the role to Y, and starts again;
X starts and Y sends it a Shard snapshot. P's stop has two events, `SIGTERM P sent` and `P gone
(term returned)`: no figure counts from them, and no client load runs before P is back. f5i
kills X as soon as it stages a Shard snapshot, and counts as interrupted only if no install
finished before the kill, the staging was still there after it, and an install followed the
restart (`interrupted.txt`; otherwise the step fails, its figures kept). `installs.txt`: installs
logged since X's last start. Sources: `R/f{4,5,5i}-*/an-catchup.json`, `installs.txt`,
`interrupted.txt`, `an-cpu-install.json` (CPU from X's start, its new process counted from 0).

## 8. Idle cost of many Shard groups

`run.sh all-idle`: Nodes started afresh, a Collection of N Shards created (on (b) every Node
holds a Replica of each Shard: 3 Data Replicas and the Search-only Replica), 60 s to settle, then
120 s sampled. Per Node, but elections, which are per Replication group: the rise of every
Replica's term, summed over the Nodes between the window's first and last scrape, divided by the
Replicas a group holds (4 on (b)), since one election raises each Replica's term by one; an
election that fails and the one after it count as two. `an-idle.json` flags the window if a Node
restarted or its Replicas changed between the two scrapes, which moves the sum without an
election; a flagged window gives no election figure. Network is the host's loopback
(`/sys/class/net/lo/statistics`), which carries every Node's traffic: the Server counts no
transport bytes or messages of its own.

| Config | Shards a Node | CPU % of a core | RSS MiB | threads | context switches/s | loopback KB/s (host) | elections per group in 120 s |
|---|---|---|---|---|---|---|---|
| (a) | 0 | | | | | | n/a |
| (a) | 1 | | | | | | n/a |
| (a) | 100 | | | | | | n/a |
| (a) | 500 | | | | | | n/a |
| (b) | 0 | | | | | | |
| (b) | 1 | | | | | | |
| (b) | 100 | | | | | | |
| (b) | 500 | | | | | | |

Sources: `R/idle-*/an-idle.json` (`elections.per_group`).

Elections under load are counted the same way over `writes`, `gets` and `fresh` on (b)
(`R/{writes,gets,fresh}-repl/an-elections.json`), and over `fill repl`: any there is spurious.

| (b) step | seconds | terms entered per group | flagged |
|---|---|---|---|
| `fill` | | | |
| `writes` | | | |
| `gets` | | | |
| `fresh` | | | |

## 9. Heartbeat: 1 s against 2 s and 5 s

`server.replication_heartbeat` (a measurement setting, default 1 s; the owner's 2026-12-16
decision: 1 s first, raised only if the idle CPU of many groups asks for it) sets each
Replication group's heartbeat, with an election timeout of 3 to 4 heartbeats. Scaled with it:
openraft's lease (the longest election timeout), the step-down margin (three longest
election timeouts: 12 s at 1 s) and a probe's wait (two heartbeats, at least 2 s). Fixed: a
get's Read barrier wait (2 s), a search's lease wait (1 s), a planned stop's hand-over waits (2 s
each, 5 s in all), the step-down check's 1 s poll, `search_probe_interval` (set to the heartbeat
in these runs), the Catalog's own Raft (500 ms heartbeat), `server.request_deadline` (30 s: a
request unanswered by then answers 504), and the Freshness bound (30 s).

What that does to the 5 s row: a failover takes about 35 to 40 s there, longer than the 30 s
deadline, so a write or get sent early in it answers 504 instead of waiting; `first ok` (the
first answer 200 to a request sent after the kill) still measures when service came back, and the
504s show in each run's `failed`. The step-down margin (60 s) also exceeds the deadline, and a
search sent while no Replica holds a Confirmation younger than the 30 s bound is refused (503).
The 5 s row's figures are therefore bounded by fixed timings the heartbeat does not move.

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
without an answer 200 after each of the 3 kills, whether each was censored (ran to the window's
end, 20 s + 20 heartbeats: 40, 60, 120 s), and their median (from `R/hb-*/r*/an-resume.json`).
Report the median and the range of the 3 (n = 3), a censored one as "> gap". A new Primary Replica can lead only once the former one's lease
has run out, so a write's failover is expected near the lease plus an election timeout, about 7
to 8 heartbeats; a figure far from that needs explaining. "searches resume" is the
`search` kind (without `allow_stale`); give `search-allow-stale` beside it if it differs.

## 10. Freshness: probe latency, Confirmation age, Visibility lag, refused and flagged searches

Probe latency: each Replica's `thoth_replication_confirmation_age_seconds`, sampled each second
(0.5 s in f5), quoted with n, the samples (about 120 in `fresh`). The Server sets it after each
probe, succeeded or not, to the age of the youngest Confirmation the Replica holds: while probes
succeed, the time since the last one was asked (its round trip, the wait for the heartbeat it
rides, the wait until the Replica applied through it), so a probe's latency; while they fail (f2,
f3 until a new Primary Replica leads), the time since the last success, which grows. So the
failure rows give that gauge's p50 and maximum per event window, not a latency, and say so;
`none_held` counts Replicas holding no Confirmation at all. Confirmation age
at view selection: `confirmation_age_ms` in each search answer, the age of the youngest
Confirmation whose Seq the answering view covers (`Freshness::check`). Under writes it is the
probe latency plus the time the view takes to reach that Seq, so it follows the Visibility lag
and is well above the probe latency: it is the figure to set against the Freshness bound (30 s
less the 100 ms margin). Visibility lag: for each Shard
part of an answer, the age at its send of the oldest write acknowledged before it that the part
does not cover (it covers Seqs through the lower of `indexed_seq` and `visibility_seq`); 0 when
it covers every acknowledged write.

| Condition | probe gauge p50 / p99 ms (n), Search-only Replica | Confirmation age p50 / p99 ms (n) | Visibility lag p50 / p99 s (n) | refused % | flagged % (`allow_stale`) |
|---|---|---|---|---|---|
| (a) normal load (`fresh`) | n/a | n/a | | | n/a |
| (b) normal load (`fresh`) | | | | | |
| (b) "partition", minority side: f2's 60 s without a quorum | | | | | |
| (b) hung Primary Replica: f3 | | | | | |
| (b) rebuild: f5 while the Replica installs | | | | | |

Sources: `R/fresh-*/an-freshness*.json`, `R/{fresh,f*}-*/an-probe.json` (per event window),
`R/f*/an-freshness*.json`.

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
- **Spurious elections under disk stalls.** Stalling one Node's disk takes root (cgroup I/O
  limits, dm-delay, a FUSE layer); none is available. Section 8 counts elections under the write
  runs' own disk load only, all Nodes sharing one disk, so a stall of one Node's disk alone is
  not reproduced.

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
- **The clients run on the same host** as the Nodes (op-load, and the `api` workload during
  `fill`): their CPU and memory come out of the Nodes' share, and their requests ride the same
  loopback, so the loopback counters hold the clients' traffic too, outside the idle runs.
- **Every request writes a timeline line** (op-load's `--timeline`, a JSON line of a few hundred
  bytes, buffered): at the write runs' rates a few MB, to the same disk, counted in the device
  series of section 5 (not in the Nodes' `write_bytes`).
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

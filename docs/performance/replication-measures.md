# The replication prototype measured against a Collection of one copy

Bead `thoth-ng-5eyq.15`. Status: **measured on plexsrv on 2026-12-22, at commit `c6bf82f2`, one
run of each step (three kills a heartbeat in section 9).** Each table cites the results directory
it came from, `plexsrv:~/repl-results/<dir>`. Every results directory holds the commands run
(`cmd.txt`), the commit and `uname -a` (`meta.txt`), and the host's `lscpu`, memory and disk
(`meta/host.txt`). The timelines (`tl-*.jsonl`), the samples (`samples.jsonl`) and the staged
Shard snapshot series (`staged.jsonl`) stay on plexsrv; every figure below comes from the
analyses (`an-*.json`), op-load and `api` summaries, events and `du` files beside them.

The measures are those of the replication design, section 12 (`docs/design/replication-wal-design.md`),
and the bead's comments: the heartbeat comparison, and the parameters marked
`shortcut: ... thoth-ng-5eyq.15` in the code (section 12 of this report).

## What the figures say

One host carries all 4 Nodes of (b), so each (b) figure below includes that contention (section
13). n is given beside each percentile in the sections.

- **Writes** (section 3). A serial write is acknowledged in 2.70 ms p50 on (b) against 0.97 ms on
  (a) (batch 1, 1 client), 2.06 ms when sent to the Primary Replica's Node itself. Throughput on
  (b) is 25% to 38% of (a)'s: 5,641 against 19,839 documents/s (batch 1, 64 clients), 30,080
  against 99,927 (batch 100, 16 clients). No write was refused (no 429 or 503).
- **Exact gets and the Read barrier** (section 4). 0.571 against 0.241 ms p50 (1 client);
  24,739 against 51,592 gets/s at 64 clients (48% of (a)'s).
- **Disk** (section 5). The fill of 1M documents dirtied 26.6 GB over (b)'s 4 Nodes (6.6 to 6.7
  GB each, the Search-only Replica's as much as a Data Replica's) against 4.07 GB on (a); each
  Replica then held 6.0 GB against 3.64 GB. A Shard snapshot install raised the filesystem's used
  bytes by up to 8.74 GB, twice the 4.38 GB staged.
- **Failures** (section 6). Primary Replica's Node killed: writes and gets resumed after 7.3 s,
  searches did not stop (0.1 s). Primary Replica's Node hung (SIGSTOP): 13.9 s, and writes sent
  8 to 13.5 s after the SIGSTOP were answered only about 20.9 s after it (thoth-ng-5eyq.55). 2 of
  3 Data Replicas lost: no write or get for the whole outage (> 60.5 s), complete searches refused
  from the Freshness bound on, and from about 45 s every search refused 429, `allow_stale` ones
  included (thoth-ng-5eyq.56).
- **Recovery** (section 7). After a 30.5 s outage a Data Replica caught up 3.5 s after its
  restart; past the Replication WAL's retention, by a Shard snapshot, 27.7 s (26.8 s after an
  interrupted install). No client request failed during either.
- **Idle cost** (section 8). It grows with the Shards a Node holds, on both: at 500 Shards (a)
  takes 52.0% of a core and 2,530 threads, (b)'s Data Replica Nodes 55.7% to 56.7% and 2,536
  threads; at 100 Shards 6.9% against 12.2% to 12.4%. No election in any idle run.
- **Heartbeat** (section 9). Write failover took 7.47, 14.87 and 36.86 s (medians of 3) at 1, 2
  and 5 s, about 7.4 heartbeats each; at 500 Shards a Data Replica Node took 55.7% to 56.7%,
  51.4% to 51.5% and 47.4% to 47.8% of a core, and the loopback carried 1,615, 852 and 377 KB/s.
  At 5 s the failover outlasts the 30 s Freshness bound: complete searches were held 12.2 to
  13.9 s, `allow_stale` ones flagged, and writes sent in the first 10 s answered 503.
- **Freshness** (section 10). Under normal load the Confirmation age at view selection was 3,042
  / 5,824 ms (p50 / p99), against a bound of 30 s; the Visibility lag was the same on (a) and (b)
  (2.55 / 5.03 s against 2.57 / 5.05 s).

## 1. Setup

| | |
|---|---|
| Host | plexsrv: Intel i7-8086K, 6 cores / 12 threads, 31 GB RAM, WD Black SN750 500 GB NVMe (ext4 on LVM, `/dev/mapper/ubuntu--vg-ubuntu--lv`, 50 GB free), Ubuntu 22.04, `Linux plexsrv 5.15.0-187-generic #197-Ubuntu SMP x86_64`, rustc 1.99.1 (`meta/host.txt`) |
| Commit | `c6bf82f2a8c08b49af33fe46876c34b771d69166` (`feat/new-ha-prototype`), working tree clean (`meta/host.txt`); built with `cargo build --release` |
| Run | 2026-12-22, 19:18Z to 20:49Z, each step under `flock /tmp/thoth-bench.lock`, default settings of `run.sh` (`meta.txt` of each step) |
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
whole ran in 91 minutes (19:18Z to 20:49Z).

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

| # | Step | What | Measured time | Disk under `W` (measured) |
|---|---|---|---|---|
| 0 | `meta` | host description into `R/meta/host.txt` | under 1 min (19:18Z) | 0 |
| 1 | `all-one` | (a): `fill one`, `writes`, `gets`, `fresh`, then the data deleted | 9 min (19:18Z to 19:27Z) | 3.64 GB after the fill (`fill-one/du.txt`); the peak over the step is in `samples.jsonl` (plexsrv), not in this report |
| 2 | `all-repl` | (b): `fill repl`, `writes`, `gets`, `fresh`, `f1`, `f2`, `f3`, `f4`, `f5`, `f5i`, then the data deleted | 23 min (19:27Z to 19:50Z) | 24.02 GB over the 4 Nodes after the fill (`fill-repl/du.txt`); 18.10 to 18.61 GB at f5's and f5i's start and end, the filesystem's used bytes up to 8.89 and 9.23 GB above each step's start (`f5*/an-peak.json`) |
| 3 | `all-idle` | idle cost: (a) and (b) at 0, 1, 100 and 500 Shards a Node at a 1 s heartbeat; (b) at 100 and 500 at 2 s and 5 s; (b) at 500 at a 1 s heartbeat and a 5 s probe interval. Each its own Nodes, deleted after | 45 min (19:50Z to 20:35Z) | not measured (no `du` in these steps) |
| 4 | `all-hb` | failover time at a 1, 2 and 5 s heartbeat, 3 kills each, a small Collection; each kill's window 20 s + 20 heartbeats (40, 60, 120 s) | 14 min (20:35Z to 20:49Z) | not measured |

49 GB were free on `/` before and after the run; no Node or work directory was left.

**Disk.** Each step estimates what it adds (`DIMS` × 4 bytes a document on each Replica, in its
Shard and, on (b), its Replication WAL, which kept about the last 11,000 entries of `FILL_BATCH`
documents then, and 101,000 since thoth-ng-5eyq.26.4: about 15% over what 1M documents measured) and refuses to start unless that plus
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
5). Each percentile is over the run's answers 200, n of them.

| Run | (a) docs/s | (a) p50 / p99 ms (n) | (b) docs/s | (b) p50 / p99 ms (n) | (b) 429 / 503 |
|---|---|---|---|---|---|
| batch 1, 1 client (serial) | 865.0 | 0.97 / 1.33 (20,000) | 332.1 | 2.70 / 9.36 (19,926) | 0 / 0 |
| batch 1, 1 client, Primary Replica's Node only | n/a | n/a | 442.6 | 2.06 / 3.72 (20,000) | 0 / 0 |
| batch 1, 8 clients | 5,125.0 | 1.47 / 2.61 (50,000) | 1,281.8 | 5.76 / 13.64 (50,000) | 0 / 0 |
| batch 1, 64 clients | 19,838.6 | 2.87 / 6.66 (50,000) | 5,640.8 | 10.02 / 28.06 (50,000) | 0 / 0 |
| batch 100, 1 client | 16,569.8 | 4.36 / 5.88 (500) | 5,873.9 | 15.43 / 25.68 (500) | 0 / 0 |
| batch 100, 16 clients | 99,927.4 | 12.20 / 25.92 (1,000) | 30,079.8 | 49.79 / 77.36 (1,000) | 0 / 0 |
| fill (`api`, batch 100, 8 clients) | 61,758.1 | 11.96 / 26.51 (10,000) | 11,647.7 | 64.02 / 160.24 (10,000) | 0 / 0 (no retry after 429) |

(b)'s documents a second against (a)'s: 0.384 (batch 1, 1 client), 0.250 (8 clients), 0.284 (64
clients), 0.354 (batch 100, 1 client), 0.301 (16 clients). (b)'s serial run stopped at `DUR`
after 19,926 of its 20,000 requests. Several runs are short, so their throughput rests on a few
seconds: on (a) batch 100 × 16 clients lasted 1.00 s, batch 1 × 64 clients 2.52 s, batch 100 × 1
client 3.02 s; on (b) 3.32, 8.86 and 8.51 s (`seconds` in each summary). The batch 100 × 1 client
p99 rests on 5 requests. A batch 100 request counts 100 documents. Both fills recalled 0.995 at
10 (0.9952 and 0.9953, 1,000 queries against the ground truth).

Sources: `plexsrv:~/repl-results/writes-{one,repl}/write-*.json`, `fill-{one,repl}/api.json`.

## 4. Exact gets and the Read barrier

`run.sh gets`: `op-load --kind get` on `doc-<x>`, x random below `DOCS`, 1 and 64 clients for
60 s, to every Node in turn; then 500 gets a second for 60 s, for the CPU a get costs above
idle. On (b) a get goes to the Primary Replica, which takes a Read barrier (a quorum round of its
own) before it reads; on (a) it reads at once. Latency leaves out each run's first 5 s
(connections opened, caches warmed): `an-lat-get-*.json`, which give n; throughput is the
whole run's (`get-*.json`). Every get was answered 200.

| | (a) | (b) | (b) less (a) |
|---|---|---|---|
| gets/s, 1 client | 911.0 | 942.5 | +31.5 |
| p50 / p99 ms (n), 1 client | 0.241 / 0.307 (50,151) | 0.571 / 0.812 (51,867) | +0.330 / +0.505 |
| p50 / p99 ms (n), 1 client, Primary Replica's Node only | n/a | 0.487 / 0.686 (51,864) | +0.246 / +0.379 |
| gets/s, 64 clients | 51,592.1 | 24,739.3 | −26,852.7 (−52%) |
| p50 / p99 ms (n), 64 clients | 0.793 / 2.214 (2,840,894) | 2.409 / 6.133 (1,360,830) | +1.616 / +3.919 |
| p50 / p99 ms (n), 500 gets/s | 0.234 / 0.288 (27,499) | 0.677 / 0.862 (27,499) | +0.443 / +0.574 |
| CPU ms per get at 500/s, all Nodes, idle subtracted | n/a (the idle window was not idle: below) | n/a (same) | n/a |
| CPU s over the 60 s at 500 gets/s, all Nodes, idle included | 4.01 (0.134 ms a get) | 38.09 (1.270 ms a get): the Primary Replica's Node 18.28, each other Node 6.54 to 6.66 | |

The Read barrier's cost is the last column: latency above a Collection of one copy. A get sent to
another Node than the Primary Replica's is forwarded to it: 0.571 against 0.487 ms p50 at 1
client. At 1 client the rate is not set by the latency alone (911/s on (a) is 1.10 ms a request
against a p50 of 0.24 ms), so (b)'s higher rate at 1 client is not a faster get.

The CPU a get costs above idle cannot be given: the 20 s idle window that opens `gets` began 3 s
after `writes` settled, and in it each Node of (b) dirtied 18.8 MB/s and the 4 Nodes took 1.33
cores in all (26.57 CPU s), more than the 0.63 cores of the 500 gets/s run after it; on (a) 3.0
MB/s and 0.053 cores. That background work is not in the window `writes` settled on, so section
5's ratios may leave out deferred work of the write runs. The Primary Replica's Node (Node 3, its
role from `fill-repl/roles.txt`; no election in `gets`) took 18.28 CPU s at 500 gets/s against
6.54 to 6.66 on each other Node.

Sources: `plexsrv:~/repl-results/gets-{one,repl}/get-*.json`, `an-lat-get-*.json`,
`an-cpu-idle.json`, `an-cpu-get-r500.json`, `events.jsonl`.

## 5. Disk bytes written per ingested byte, and peak disk occupancy

Two series, each from the last sample at or before a run's start to when the Nodes' writing
settled after it (section 3):

- **Bytes dirtied per Node**: `/proc/<pid>/io` `write_bytes`, summed over the Nodes. It counts
  the bytes a process dirtied for storage when it dirtied them: data later dropped before or after
  writeback still counts (a Replication WAL segment purged, a file deleted by compaction), and the
  filesystem's journal does not. The Servers' logs count too: each run's log bytes are in
  `log-bytes.txt` (a line a request at INFO): at most 5.1% of the bytes dirtied on (a) (batch 1,
  64 clients) and 0.84% on (b).
- **Bytes written to the device**: sectors written to `W`'s block device (`/sys/dev/block/M:m/stat`
  x 512, no root needed), every process's, the journal included, Plex's and the clients' as well.

The denominator is the request bodies `op-load` sent (`body_bytes`): JSON with the vectors as
base64 f16 and the text, not the bytes a document takes once stored. A ratio of 3 on (b)
therefore does not mean each of 3 Replicas stored the document once. On (b) the Primary Replica
was Node 3, the other Data Replicas Nodes 1 and 2, the Search-only Replica Node 4, through `fill`
and `writes` (`fill-repl/roles.txt`; no election in either).

| Bytes dirtied / request body byte | (a) | (b) all Nodes | (b) Primary Replica's Node | (b) each other Data Replica | (b) Search-only Replica | device, (a) / (b) |
|---|---|---|---|---|---|---|
| batch 1, 1 client | 2.769 | 23.508 | 5.864 | 5.887, 5.866 | 5.891 | 10.976 / 68.074 |
| batch 1, 1 client, Primary Replica's Node only | n/a | 28.230 | 7.128 | 7.034, 7.034 | 7.034 | n/a / 69.633 |
| batch 1, 8 clients | 3.018 | 22.116 | 5.595 | 5.511, 5.500 | 5.511 | 5.242 / 43.443 |
| batch 1, 64 clients | 1.766 | 11.104 | 2.813 | 2.764, 2.764 | 2.763 | 2.074 / 15.226 |
| batch 100, 1 client | 1.154 | 8.466 | 2.117 | 2.117, 2.116 | 2.117 | 1.400 / 9.103 |
| batch 100, 16 clients | 1.186 | 7.749 | 1.943 | 1.936, 1.935 | 1.935 | 1.218 / 8.074 |
| bytes dirtied during the fill, per document | 4,069 | 26,610 | 6,657 | 6,646, 6,663 | 6,644 | 4,265 / 27,945 |
| data on disk after the fill (`du.txt`) | 3.64 GB | 24.02 GB | 6.00 GB | 6.00, 6.03 GB | 6.00 GB | n/a |

The fill's window runs from its start to 10 s after its end (50.0 s on (a), 115.1 s on (b)), not
until its writing settled. The settled windows still leave out the background work seen at the
start of `gets` (section 4).

Peak occupancy during a Shard snapshot install (f5) and an interrupted one (f5i): every 0.2 s from
the returning Replica's start, the bytes of the Shard snapshots it stages (its
`collections/*/*.snapshot.staged*` alone, cheap to walk) and the filesystem's used bytes; each
Node's whole directory only at the step's start and end (a walk of every file each tick would
perturb the host). The 0.2 s loop kept pace: its longest step was 0.201 s in both
(`longest_step_s`).

| | the returning Replica's Node's data at start / end; all Nodes | peak staged, the returning Replica | peak rise of the filesystem's used bytes from its start | staged at the kill | left staged once caught up |
|---|---|---|---|---|---|
| install (f5) | 4.52 / 4.52 GB; 18.10 / 18.24 GB | 4.38 GB, 17.5 s after its start | 8.74 GB, 27.3 s after its start | n/a | none |
| interrupted install (f5i) | 4.57 / 4.63 GB; 18.24 / 18.61 GB | 4.44 GB, 17.0 s after its second start | 8.91 GB, 26.8 s after its second start | 4,116 KiB | none |

The filesystem's peak rise is about twice what was staged, and came just before the Replica
caught up (27.67 and 26.84 s after its start, section 7); it counts every process's writes on
`/`, the other Nodes' and the clients' too. The returning Replica's Node dirtied 8.75 GB (f5) and
9.01 GB (f5i) from its start to the step's end (`an-cpu-install.json`).

Sources: `plexsrv:~/repl-results/writes-*/an-amp-*.json` (`per_ingested_byte`,
`disk_per_ingested_byte`), `log-bytes.txt`, `fill-*/an-cpu.json`, `fill-*/du.txt`,
`f5*/an-peak.json`, `f5*/an-staged.json`, `f5i-*/staged-at-kill.txt` and `f5*/staged-after.txt`
(`du -sk` of each staged Shard snapshot; an empty file: none).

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
window's end: written "> gap". Each row rests on one run. A restart row covers the restart and
the "ready" window after it (0.55 s in f1, 6.27 s in f2): `first ok` from the restart, `gap` the
longer of the two windows'. The last column counts the `allow_stale` searches sent in the
window(s), flagged (answered with a stale Shard) and refused.

| Scenario (event) | writes first ok / gap s | gets first ok / gap s | searches first ok / gap s | searches with `allow_stale`: flagged / refused |
|---|---|---|---|---|
| f1: Primary Replica's Node killed (SIGKILL) | 7.31 / 7.31 | 7.31 / 7.31 | 0.09 / 0.10 | 0 / 0 of 405 |
| f1: it restarts | 0.03 / 0.06 | 0.05 / 0.05 | 0.05 / 0.10 | 0 / 0 of 306 |
| f2: 2 of 3 Data Replica Nodes killed, Primary Replica's among them, 60.5 s | 65.32 (4.78 after the restart) / > 60.5 | 65.32 (4.78 after the restart) / > 60.5 | 0.08 / > 30.9 | 190 / 118 (429) of 605 |
| f2: both restart (resume from their start) | 4.78 / 4.78 | 4.78 / 4.78 | 9.95 (3.70 after "ready") / > 6.27 | 21 / 79 (429) of 463 |
| f3: Primary Replica's Node hung (SIGSTOP), 40 s | 13.90 / 13.90 | 13.90 / 13.90 | 0.09 / 0.11 | 0 / 0 of 400 |
| f3: it resumes (SIGCONT) | 0.04 / 0.06 | 0.01 / 0.05 | 0.06 / 0.10 | 0 / 0 of 400 |

- **f1.** No write or get failed: those sent during the failover waited and were answered once a
  new Primary Replica led (811 writes sent in the window, all answered 200). Searches went on.
- **f2.** Writes and gets sent in the first 38.6 s were answered 503 (773 writes, 772 gets): a
  request is retried for 27 s, nine tenths of its 30 s deadline, then answered 503
  (`coordinator/route.rs`); those sent later waited, and were answered once the Nodes were back.
  Complete searches were answered until the Freshness bound, then none to the window's end: 138
  answered 503 and 80 refused 429. The `allow_stale` searches, read from the timeline
  (`plexsrv:~/repl-results/f2-majority-lost/tl-search-stale.jsonl`, 5 s buckets, from the kill):
  at 25 s 47 fresh and 3 flagged, at 30 to 40 s all flagged, at 45 s 37 flagged and 13 refused
  429, at 50 to 60 s all refused 429, and at 65 s, after the restart, 18 flagged and 32 refused.
  So from about 45 s every search was refused, `allow_stale` ones included, and the refusals went
  on until 4.7 s after the restart. Filed as **thoth-ng-5eyq.56** (liveness): the searches waiting
  for a fresh Confirmation fill the search admission, and the `allow_stale` ones find it full.
  The `allow_stale` gap is not in the table: it ends at the last refusal's answer, so it is a
  lower bound.
- **f3.** The gap was 13.9 s against 7.3 s for a kill, and the timeline shows longer waits than
  the gap: writes sent at 0.01 and 7.51 s after the SIGSTOP were answered at 13.92 and 13.90 s,
  those sent at 8.01 and 13.51 s only at 20.95 and 20.91 s, while one sent at 14.01 s was
  answered at 14.02 s (`plexsrv:~/repl-results/f3-primary-hung/tl-write.jsonl`). Routing keeps
  forwarding to the hung Node, whose process answers nothing but keeps its sockets open. Filed as
  **thoth-ng-5eyq.55** (liveness). No write, get or search failed in f3.

Sources: `plexsrv:~/repl-results/f{1,2,3}-*/an-resume.json`, `events.jsonl`, `roles.txt`, and the
two timelines named above.

## 7. Recovery after a short outage and past the Replication WAL's retention

| | outage | entries missed | ready after start, s | caught up after start, s | install seen | loopback bytes during catch-up |
|---|---|---|---|---|---|---|
| f4: a Data Replica's Node down `OUTAGE` s (30) under 100 writes/s | 30.53 s | n/a (f4 records no applied count at the kill); 3,053 writes were acknowledged while it was down | 2.61 | 3.50 | n/a | n/a (needs `f4-short-outage/samples.jsonl`, on plexsrv) |
| f5: down past the retention, back by a Shard snapshot | 14.91 s | 15,192 (168,377 applied at the kill, 183,569 the target) | 1.58 | 27.67 | 1 install | 4.44 GB from its start to the step's end (38.0 s), clients' traffic included |
| f5i: as f5, killed while its Shard snapshot stages, started again | 19.06 s, then killed 1.61 s after its start (4,116 KiB staged) and down 5.08 s | 15,331 (184,325 at the kill, 199,656 the target) | 1.06 | 26.84 | 1 install after the interrupted one; interrupted: yes | 4.51 GB from its second start to the step's end (37.5 s), clients' traffic included |

Caught up: the returning Replica applied as many entries as the most advanced other Replica had
when it started, read from its `/metrics` at the time scraped. "After start" counts from its
restart (`restart X`; in f5i the restart after the interrupted install). f5's recipe: the Data
Replica X is killed; `ENTRIES` (15,000 here, 115,000 by default since a Shard keeps 100,000) writes commit; the other Data Replica Y purges past X's
position; the Primary Replica's Node P stops by SIGTERM, handing the role to Y, and starts again;
X starts and Y sends it a Shard snapshot. P's stop has two events, `SIGTERM P sent` and `P gone
(term returned)`: no figure counts from them, and no client load runs before P is back. f5i
kills X as soon as it stages a Shard snapshot, and counts as interrupted only if no install
finished before the kill, the staging was still there after it, and an install followed the
restart (`interrupted.txt`; otherwise the step fails, its figures kept). `installs.txt`: installs
logged since X's last start.

In f5 the 15,000 writes took 3.6 s, Y had purged past X's position when they ended, and P's
planned stop took 0.53 s (both f5 and f5i). Every write, get and search sent while X was away,
installing and catching up was answered 200, fresh (`an-resume.json`). In f4, f5 and f5i the
returning Replica answered none of the searches up to 10 s after it caught up (`search-own`
counts 0; its `failed` entries labelled "200 stale" are fresh answers from other Replicas), so
when it serves searches again is not shown here. CPU from X's start: 21.12 CPU s on X's Node
in f5, 21.16 in f5i, 48.71 and 49.87 on all Nodes (`an-cpu-install.json`, its new process counted
from 0).

Sources: `plexsrv:~/repl-results/f{4,5,5i}-*/an-catchup.json`, `events.jsonl`, `installs.txt`,
`interrupted.txt`, `staged-at-kill.txt`, `an-cpu-install.json`, `an-resume.json`.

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

On (b) one Node holds no Primary Replica and writes nothing at idle: the Node of the Search-only
Replicas (Node 4 in the runs below). Its figure is given apart, in parentheses; the range is the
three Data Replica Nodes'.

| Config | Shards a Node | CPU % of a core | RSS MiB | threads | context switches/s | loopback KB/s (host) | elections per group in 120 s |
|---|---|---|---|---|---|---|---|
| (a) | 0 | 0.0 | 16.2 | 30 | 5.7 | 0.5 | n/a |
| (a) | 1 | 0.08 | 17.7 | 35 | 75.4 | 0.5 | n/a |
| (a) | 100 | 6.89 | 26.9 | 530 | 7,319 | 2.0 | n/a |
| (a) | 500 | 51.98 | 67.0 | 2,530 | 37,713 | 8.1 | n/a |
| (b) | 0 | 0.05 to 0.14 | 15.9 to 19.3 | 30 | 15.7 to 31.9 | 5.6 | n/a (no group) |
| (b) | 1 | 0.19 to 0.35 | 18.2 to 21.3 | 41 | 101 to 133 | 9.2 | 0 |
| (b) | 100 | 12.24 to 12.36 (10.40) | 46.5 to 59.6 (42.8) | 536 | 8,617 to 8,625 (8,121) | 335.1 | 0 |
| (b) | 500 | 55.69 to 56.70 (46.47) | 150.8 to 400.7 (134.5) | 2,536 | 43,613 to 43,907 (40,998) | 1,614.8 | 0 |

At 1 Shard (b) the Primary Replica's Node (Node 1) took 0.35% and the three others 0.19% each.
The idle cost follows the Shards on (a) too: 0.10% of a core and 5 threads per Shard at 500
(51.98% and 2,500 threads over the 0-Shard run's, over 500 Shards), 0.07% per Shard at 100. At 100 Shards (b)'s Data
Replica Nodes take 12.2% to 12.4% against 6.9% on (a); at 500, 55.7% to 56.7% against 52.0%.
Each figure is one run: differences of a few points are within what one run can tell apart.

Node 1 holds more memory than the others at 500 Shards in every (b) run, whatever its Replicas:
400.7 MiB against 150.8 to 152.0 at a 1 s heartbeat; 400.3 at 2 s; 630.9 at 5 s and 381.7 at a
1 s heartbeat with a 5 s probe interval, runs in which Node 1 held the Search-only Replicas (its
peers 145.1 to 153.9). Node 1 is the Node that started the cluster; no cause is claimed here. At
500 Shards each Data Replica Node also dirtied 66 to 68 KB/s at idle (1 s heartbeat), 74 KB/s at
2 s and 82 to 84 KB/s at 5 s; the Search-only Replicas' Node and (a) dirtied none.

Sources: `plexsrv:~/repl-results/idle-*/an-idle.json` (`elections.per_group`).

Elections under load are counted the same way over `writes`, `gets` and `fresh` on (b)
(`R/{writes,gets,fresh}-repl/an-elections.json`), and over `fill repl`: any there is spurious.

| (b) step | seconds | terms entered per group | flagged |
|---|---|---|---|
| `fill` | 110.1 | 0 | the first 5.0 s left out (the Collection created after the sampler started) |
| `writes` | 353.4 | 0 | no |
| `gets` | 263.3 | 0 | no |
| `fresh` | 120.1 | 0 | no |

## 9. Heartbeat: 1 s against 2 s and 5 s

`server.replication_heartbeat` (a measurement setting, default 1 s; the owner's 2026-12-16
decision: 1 s first, raised only if the idle CPU of many groups asks for it) sets each
Replication group's heartbeat, with an election timeout of 3 to 4 heartbeats. Scaled with it:
openraft's lease (the longest election timeout), the step-down margin (three longest
election timeouts: 12 s at 1 s) and a probe's wait (two heartbeats, at least 2 s). Fixed: a
get's Read barrier wait (2 s), a search's lease wait (1 s), a planned stop's hand-over waits (2 s
each, 5 s in all), the step-down check's 1 s poll, `search_probe_interval` (set to the heartbeat
in these runs), the Catalog's own Raft (500 ms heartbeat), `server.request_deadline` (30 s; a
routed call is retried until 27 s, nine tenths of it, then answered 503), and the Freshness bound
(30 s).

Idle cost, per Node (the Search-only Replicas' Node in parentheses, as in section 8; it is
Node 1 in the 2 s run of 100 Shards and in the 5 s and 1 s / 5 s runs of 500):

| Heartbeat | probe interval | Shards a Node | CPU % a Node | context switches/s | loopback KB/s | elections |
|---|---|---|---|---|---|---|
| 1 s | 1 s | 100 | 12.24 to 12.36 (10.40) | 8,617 to 8,625 (8,121) | 335.1 | 0 |
| 1 s | 1 s | 500 | 55.69 to 56.70 (46.47) | 43,613 to 43,907 (40,998) | 1,614.8 | 0 |
| 2 s | 2 s | 100 | 9.83 to 9.93 (8.87) | 7,856 to 7,875 (7,591) | 176.1 | 0 |
| 2 s | 2 s | 500 | 51.44 to 51.55 (45.63) | 39,522 to 39,586 (38,045) | 852.0 | 0 |
| 5 s | 5 s | 100 | 8.14 to 8.20 (7.54) | 7,478 to 7,499 (7,309) | 82.7 | 0 |
| 5 s | 5 s | 500 | 47.44 to 47.80 (44.31) | 37,134 to 37,254 (36,274) | 376.6 | 0 |
| 1 s | 5 s | 500 | 52.41 to 52.66 (46.49) | 38,872 to 39,008 (37,501) | 1,008.6 | 0 |

The last row separates the probes' share from the heartbeats'. Against (a)'s 51.98% at 500
Shards, (b)'s Data Replica Nodes take 3.7 to 4.7 points more at 1 s, and 4.2 to 4.5 points less
at 5 s; one run each, so differences of a few points are within noise.

The readiness hints the probes carry (`thoth-ng-5eyq.26.3`), measured on the same step at 500
Shards a Node, a 1 s heartbeat and a 1 s probe interval, 120 s windows:
`thoth-bench/scripts/repl-measures/hints-cost.sh` runs the build before them (`50cec6fd`, binary
SHA-256 `8e0f8e77…`) and the build with them (`1579a5ea`, `e0d7c3f6…`) in turn, twice. No run
held an election.

| run | CPU % a Data Replica Node | CPU % the Search-only Replicas' Node | context switches/s a Node | loopback KB/s |
|---|---|---|---|---|
| before, 1 | 58.75 to 59.48 | 48.22 | 46,556 to 49,615 | 1,648.7 |
| with hints, 1 | 56.12 to 56.98 | 46.81 | 45,823 to 48,268 | 2,125.1 |
| before, 2 | 56.32 to 57.18 | 46.70 | 46,202 to 49,188 | 1,633.0 |
| with hints, 2 | 55.12 to 55.34 | 45.45 | 45,229 to 47,619 | 2,109.2 |

The hints show no cost in CPU or context switches. Both fall from one run to the next whatever
the build: the first run before the hints is the highest, then the first with them about equal
to the second before them, then the second with them. So the differences are the host's drift,
within noise. Loopback rises by 476 KB/s, 29 % (2,117.2 against 1,640.9, each build's two runs
averaged). That is about 320 bytes for each probe and its answer: 1,500 probes a second cross
the transport (3 of each Shard's 4 Replicas; the Primary Replica asks itself), and each answer
carries every Replica's hint. Source: `plexsrv:~/repl-results/hints-cost/summary.txt`.

Failover, from `run.sh hb` on a Collection of one Shard (2,000 documents): the longest time
without an answer 200 after each of 3 kills of the Primary Replica's Node, their median and
range (n = 3); none censored (windows 40, 60 and 120 s).

| Heartbeat | writes, s | gets, s | complete searches, s | `allow_stale` searches, s | `allow_stale` flagged, of 1,200 a kill | writes and gets answered 503, a kill |
|---|---|---|---|---|---|---|
| 1 s | 7.47 (7.46 to 7.55) | 7.47 (7.47 to 7.56) | 0.10 (0.10 to 0.11) | 0.10 (0.10 to 0.11) | 0 | 0 |
| 2 s | 14.87 (14.71 to 15.01) | 14.87 (14.71 to 15.01) | 0.10 (0.10 to 0.11) | 0.11 (0.10 to 0.11) | 0 | 0 |
| 5 s | 36.86 (36.13 to 37.12) | 36.85 (36.12 to 37.11) | 13.84 (12.21 to 13.90) | 0.11 (0.10 to 0.12) | 122, 138, 138 | 189 to 209 writes, 187 to 205 gets |

A new Primary Replica can lead only once the former one's lease has run out, so a write's
failover was expected near the lease plus an election timeout, about 7 to 8 heartbeats: it took
7.47, 7.44 and 7.37 heartbeats.

At 5 s the failover (36.1 to 37.1 s) outlasts the 30 s Freshness bound, and the figures agree
with what that predicts. The last Confirmations, taken before the kill, run out at about 30 s,
before a new Primary Replica can confirm; until it does, no Replica holds a Confirmation inside
the bound. So complete searches were held, not refused (all 1,200 of each kill were answered
200, fresh), for 12.2 to 13.9 s; the `allow_stale` ones
were answered at once but 122 to 138 flagged, the last of them sent 41.3 to 42.2 s after the
kill, about the failover plus one 5 s probe interval. At 1 and 2 s the failover (7.5 and 14.9 s)
stays inside the bound: no search was held or flagged. Writes and gets sent in the first 9.4 to
10.4 s after the kill were answered 503 (their 27 s of retries ran out before the failover); those
sent later waited and were answered 200. The 5 s row's figures are therefore bounded by fixed
timings the heartbeat does not move. Confirmation age at a 5 s heartbeat is not computed: `hb`
runs no freshness analysis, and its timelines stay on plexsrv.

Sources: `plexsrv:~/repl-results/idle-repl-n{100,500}-hb*/an-idle.json`, `hb-{1s,2s,5s}/an-hb.json`,
`hb-*/r{1,2,3}/an-resume.json`.

## 10. Freshness: probe latency, Confirmation age, Visibility lag, refused and flagged searches

Probe latency: each Replica's `thoth_replication_confirmation_age_seconds`, sampled each second
(0.5 s in f5), quoted with n, the samples. The Server sets it after each probe, succeeded or not,
to the age of the youngest Confirmation the Replica holds: while probes succeed, the time since
the last one was asked (its round trip, the wait for the heartbeat it rides, the wait until the
Replica applied through it), so a probe's latency; while they fail (f2, f3 until a new Primary
Replica leads), the time since the last success, which grows. So the failure rows give that
gauge's p50 and p99 per event window, not a latency, and say so; `none_held` (0 in every window)
counts Replicas holding no Confirmation at all. Confirmation age at view selection:
`confirmation_age_ms` in each search answer, the age of the youngest Confirmation whose Seq the
answering view covers (`Freshness::check`). Under writes it is the probe latency plus the time the
view takes to reach that Seq, so it follows the Visibility lag and is well above the probe
latency: it is the figure to set against the Freshness bound (30 s less the 100 ms margin).
Visibility lag: for each Shard part of an answer, the age at its send of the oldest write
acknowledged before it that the part does not cover (it covers Seqs through the lower of
`indexed_seq` and `visibility_seq`); 0 when it covers every acknowledged write. Searches without
`allow_stale` give the Confirmation age, Visibility lag and refused columns; `allow_stale` ones the
flagged column. `fresh` writes 50 a second; the failure steps 20.

| Condition | probe gauge p50 / p99 ms (n), Search-only Replica | Confirmation age p50 / p99 ms (n) | Visibility lag p50 / p99 s (n) | refused % | flagged % (`allow_stale`) |
|---|---|---|---|---|---|
| (a) normal load (`fresh`) | n/a (no Replication group) | n/a (no Confirmation) | 2.55 / 5.03 (1,200) | 0 (of 1,200) | n/a |
| (b) normal load (`fresh`) | 9 / 39 (120) | 3,042 / 5,824 (1,200) | 2.57 / 5.05 (1,200) | 0 (of 1,200) | 0 (of 1,200) |
| (b) "partition", minority side: f2's 60.5 s without a quorum | gauge, not a latency: 30,000 / 60,000 (61), growing from the kill | 10,847 / 29,657 (387 answered) | 0.0 / 4.81 (387): no write acknowledged after the kill | 36.0 (218 of 605: 138 answered 503, 80 refused 429) | 31.4 (190 of 605), and 19.5 refused 429 (118) |
| (b) hung Primary Replica: f3's 40 s | gauge: 25 / 9,981 (40) | 3,400 / 10,481 (400) | 1.52 / 5.02 (400) | 0 (of 400) | 0 (of 400) |
| (b) rebuild: f5 from the returning Replica's "ready" to its catch-up, 25.8 s | 8 / 29 (52) | 2,945 / 5,644 (258) | 2.61 / 5.17 (258) | 0 (of 258) | 0 (of 258) |

The Visibility lag is the same on (a) and (b) under the same load; replication adds nothing to it
that one run can show. In f1's window after the kill the Confirmation age reached 12,638 ms p99
(n = 405) and the Search-only Replica's gauge 8.0 s, still inside the bound; at a 5 s heartbeat
the failover outlasts the bound (section 9). In f2 the refused searches include the searches
refused 429 while waiting searches filled the search admission (section 6,
**thoth-ng-5eyq.56**).

Sources: `plexsrv:~/repl-results/fresh-*/an-freshness*.json`, `{fresh,f*}-*/an-probe.json` (per
event window), `f*/an-freshness*.json`.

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
- **The CPU a get costs above idle** (section 4): the idle window before it held background
  writing.
- **From the series that stay on plexsrv** (computable there, not computed for this report):
  loopback bytes during f4's catch-up, each step's peak disk occupancy over its whole run, the
  Confirmation age at a 5 s heartbeat, and the Seqs a flagged answer lags by.

## 12. The parameters the code's shortcuts leave to this bead

| `shortcut:` (file) | What it fixed provisionally | Figure that informs it |
|---|---|---|
| Freshness bound 30 s, probe interval 1 s, clock margin 100 ms (`thoth-server/src/config.rs`) | Defaults | Section 10: Confirmation age 3,042 / 5,824 ms (p50 / p99) under normal load, 12,638 ms p99 after a kill; section 9: at a 5 s heartbeat the failover outlasts the bound; section 9's last row: the probes' idle cost |
| Every Replica probes, used by searches or not (`groups.rs`, `probe`) | One probe a Shard a second per Replica | Section 8 and section 9's last row |
| The heartbeat, a measurement setting (`groups.rs`, `beat`) | 1 s | Section 9 |
| Each Replication group holds its own write budget (`thoth-replication/src/group.rs`, `Budget::of`) | A Node's budget times its groups | Section 3: no 429 or 503 in any write run on (b), one group; RSS under concurrent writes is in `writes-repl/samples.jsonl` (plexsrv), not computed here |
| Backpressure refused at once, 429 (`groups.rs`) | No wait for budget | Section 3: no 429 in any write run |
| A Replica is known not to answer only once it refused (`groups.rs`, `search_copy`) | No readiness hints | Section 6: searches' gap after each event; f3's writes forwarded to the hung Node (thoth-ng-5eyq.55) |
| The first stale Replica answers, however far behind (`coordinator/search.rs`) | No choice by coverage | Section 10: the flagged answers' lag in Seqs (`fo` in the timelines), not computed here (section 11) |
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
- **Short runs.** Some write runs lasted 1 to 9 s (section 3); their throughput rests on those
  seconds.
- **One run each**, unless stated; elections are randomized, so failover times vary run to run
  (section 9 gives three each).
- **Plex Media Server** runs on plexsrv, idle; other benchmarks are held off by the lock.
- **The Mac runs** of these scripts (thoth-ng-5eyq.15) only checked that they work; none of their
  numbers is a result.

## 14. Found while building the tools, and by the measurements

- **thoth-ng-5eyq.54, fixed before any figure here.** The Primary Replica of a group with a
  Search-only Replica kept a core busy at idle and wrote one INFO log line a turn: it let the
  Search-only Replica's log revert at each change of its metrics, and openraft sends its metrics
  at every turn of its core, changed or not, so each call woke the loop again. On a laptop, 4
  Nodes, one Shard: 149% of a core on the Primary Replica's Node (log lines filtered), 4.7 GB of
  log in 4 minutes; 0.5% after the fix (commit 50717005 on `feat/new-ha-prototype`). Its fix
  re-allows once each half second at most. The figures here are on a commit that holds it.
- **thoth-ng-5eyq.55 (liveness), from f3.** With the Primary Replica's Node hung, routing kept
  forwarding writes to it: writes sent 8 to 13.5 s after the SIGSTOP were answered about 20.9 s
  after it, 7 s after service had resumed (section 6).
- **thoth-ng-5eyq.56 (liveness), from f2.** With the majority lost, searches waiting for a fresh
  Confirmation fill the search admission: from about 45 s after the loss every search was refused
  429, `allow_stale` ones included, until 4.7 s after the Nodes restarted (sections 6 and 10).

## 15. Re-measured after .55 and .56 (2026-12-24)

f1, f2 and f3 again on configuration (b), on commit 5ebb6918 (`feat/new-ha-prototype` with both
fixes), the same host, dataset and runbook; results in `~/repl-results-fix` on plexsrv. Times are
from the failure event; "max" is the longest any op sent during the failure waited.

| Failure (b) | Before the fixes | After |
|---|---|---|
| Primary Replica's Node killed (f1, reference) | writes and gets max 7.7 s | max 7.2 s |
| Primary Replica's Node hung (f3) | writes and gets max 13.9 s; those sent in the first 10 s answered by 21.0 s | max 7.2 s; answered by 10.0 s, as killed |
| 2 of 3 Data Replicas lost (f2), default searches | 503 after 27.0 s; 80 refused 429 | 503 after 12.0 s (10 heartbeats + 2 probe intervals); none 429 |
| 2 of 3 Data Replicas lost (f2), `allow_stale` searches | 118 of 605 refused 429 | all 605 answered (309 flagged `failover`) |
| 2 of 3 Data Replicas lost (f2), writes and gets | 503 after 27 s, as designed | unchanged |

- f3 is the first check of .55 over the real HTTP/2 transport against a stopped process; the
  tests only had the in-memory fault.
- Writes and gets still wait nine tenths of the deadline at quorum loss: .56 changed searches
  only.


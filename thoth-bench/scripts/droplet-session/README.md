# Droplet session scripts

The scripts that run droplet session 3 (bead thoth-ng-aywd) unattended: blocks A-K of the epic,
on one Server host and one client host in the same VPC. They promote session 2's scratch scripts
(2026-11-26). The orchestrator runs on the client and drives the Server over ssh, so the Mac
can sleep.

## Files

| File | Host | What it does |
|---|---|---|
| `common.sh` | Server | Sourced: paths and `systemctl`/`journalctl` for root, or for the user's systemd without root. |
| `server-setup.sh` | Server | Builds `thoth-server` at the checkout's HEAD (`new`) and at 05b6c88 (`base`, session 2's binary), installs both, the engine configs, keys and the `thoth-server` unit, and opens 8080 to the VPC. Rerunnable; `SKIP_BUILD=1` redoes only the configs and the unit. |
| `restart.sh` | Server | Restarts the Server with a binary, a config, a data dir (wiped or kept), page cache dropped or kept, and unit properties and env vars, one argument each. Fails if the cgroup did not apply a `CPUQuota` or `MemoryMax` given. Also `restart.sh stop`, `key`, `identity`. |
| `samplers.sh` | Server | `start`/`stop` the per-step samplers (`proc.log` every 1 s, `metrics.log` every 5 s, `server-warn.log` at the end); `perf <s>` profiles the Server. |
| `ingest.sh` | client | One `thoth-bench --workload api` run: ingest, time until searchable, recall@10 (per nprobe with `recall_nprobes`), optionally the search mix. Writes its `bench.yaml`. |
| `sweep.sh` | client | `search-load` at each user count: mode `bm25`, `vector` or `hybrid`, warmup, duration, optional `--nprobe`. |
| `session.sh` | client | The orchestrator: blocks A-K, resumable, one log line per step, the bench lock per step. |
| `analyze.py` | anywhere | The tables for docs/performance/performance.md from a results dir, or every measure of one step. `python3 -I`. |
| `selftest.sh` | Linux | The checks that need no Server, with stubs: property quoting over ssh, the resume logic, arguments, the derived configs. |

The engine configs (`server-setup.sh` writes them into `/etc/thoth/`, each derived from a shipped
file; a derivation that changes nothing fails the setup):

| Config | From | Used by |
|---|---|---|
| `c16` | `config/thoth-server-16g.yaml` (max_indexing_cores 4, max_searching_cores 12) | A, B, C, D, E, G, H, J |
| `c16-idx0`, `-idx8`, `-idx12` | `c16`, max_indexing_cores 0/8/12 | I (session 2's `c16-idx0`), G |
| `c16-cores4`, `-cores8`, `-cores16` | `c16`, cpu.cores N and max_searching_cores 3N/4 (c16's 12 of 16) | F, with CPUQuota N x 100% |
| `k8s` | `deploy/kubernetes/base/thoth-server.yaml` as shipped | (base of the next one) |
| `k8s-s6` | `k8s` plus max_searching_cores 6, as session 2 ran it (exxg.3) | E, MemoryMax=8G CPUQuota=800% |
| `4g` | `config/thoth-server-4g.yaml` | E, `$E4G_PROPS` |

Session 3 also ran `k8s-s6-bc64`, `k8s-s6` with block_cache_bytes 64Mi (thoth-ng-qdob, step
`E-k8s-bc64`). The pod config has shipped 64Mi since, so that arm is gone.

The data dirs live in `/var/lib/thoth/<name>`; `restart.sh` points the configs' `data_dir`
(`/var/lib/thoth/data`) at one with a symlink. `d10-1s` and `d10-4s` (B) stay for C, D, E, F, J;
`scratch` is wiped by each of A, G, H and I. Three 10M dirs at once (~87 GB) is the peak.

## The blocks

| Block | Steps (`results/<step>/`) |
|---|---|
| A | `A-identity` (commits, lscpu, kernel, memory, disks of both hosts); `A-ingest-1m-1s` (1M, recall per nprobe, 60 s of the search mix) |
| B | `B-ingest-1s`, `B-ingest-4s`: 10M (9,966,682) into `d10-1s`/`d10-4s`, recall@10 per nprobe, filtered latency from the search mix, 120 s of settling sampled |
| C | `C-<bm25,vector,hybrid>-<1s,4s>`: users 25 to 800, 20 s warmup, 90 s each |
| I | `I-base-4m-4s`: base binary, `c16-idx0`, 4M, 4 Shards; compare with session 2's `r4m-new-4s` |
| J | `J-perf-<1s,4s>`: hybrid at 200 users, perf for 60 s in the middle |
| D | `D-np<32..512>-<1s,4s>`: vector at 100 users per nprobe |
| E | `E-c16`, `E-k8s`, `E-4g`: hybrid at 50 to 200 users on `d10-4s`, page cache dropped at each start |
| F | `F-cores<4,8,16>-<1s,4s>`: hybrid at 6, 12, 19 and 25 users per core |
| G | `G-idx<4,8,12>-<1s,4s>`: 4M ingests |
| H | `H-ingest-search`: a 10M 4-Shard ingest, 100 hybrid users from 60 s in for 480 s |
| K | `K-manifest`: `$SESSION/MD5SUMS` over the results |

Each step dir: `restart.log` (the `ready` line names the binary's commit, the config, and the
cgroup's `cpu.max` and `memory.max`), `proc.log`, `metrics.log`, `server-warn.log`, perf files
(J), and `client/` (`phases`, `vmstat.log`, `net.log`, then `bench.yaml`, `run.json`,
`ingest.log` or `search-<users>.log` and `.json`). A step that exits 0 gets a `done` file. A
rerun of `session.sh` skips every step with one and redoes the others from scratch (a failed
step leaves no marker). `BLOCKS="E F"` runs only those blocks.

## Running it on the droplets

Assumed: two Ubuntu 24.04 droplets in one VPC, root on both, your key on both; the Server a
g-16vcpu-64gb (lscpu should say Xeon Platinum 8358, as in session 2), the client 8 vCPU. Below,
`$SERVER` is the Server's private (VPC) address and `$S`, `$C` the two hosts as the Mac reaches
them. The Server's VPC address: on it, `ip -4 -br addr show eth1`, or
`curl -s http://169.254.169.254/metadata/v1/interfaces/private/0/ipv4/address`.

**The Server** (`docs/performance/droplet-baseline.md` sections 1 and 2 for the clone and `baseline-setup.sh`):

```bash
git clone -b main https://github.com/dbblackdiamond/thoth.git /root/thoth-ng
bash /root/thoth-ng/thoth-bench/scripts/baseline-setup.sh > /root/setup.log 2>&1
bash /root/thoth-ng/thoth-bench/scripts/droplet-session/server-setup.sh > /root/server-setup.log 2>&1; echo $?
```

**The client:** the same clone (at the same path: `session.sh` calls the Server's copy of these
scripts at its own path, `SRV_SD` otherwise), `baseline-setup.sh`, then:

```bash
source ~/.cargo/env; cd /root/thoth-ng && cargo build --release -p thoth-bench --bins
apt-get install -y -qq zstd rsync
ssh-keygen -t ed25519 -N '' -f ~/.ssh/id_ed25519      # for the Server; then, from the Mac:
#   ssh $C cat .ssh/id_ed25519.pub | ssh $S 'cat >> .ssh/authorized_keys'
```

The data set into `/root/msmarco-api-set`: `docs/performance/droplet-baseline.md` section 8, with `$D`
the client. The 10M truth file comes with it from Spaces; the bench finds it by its size.

**Launch** on the client:

```bash
cd /root/thoth-ng/thoth-bench/scripts/droplet-session
SERVER=<server private IP> SRV_SSH=root@<server private IP> \
  setsid nohup bash session.sh > /root/session3.out 2>&1 < /dev/null &
```

| Env | Default | |
|---|---|---|
| `SERVER` | 127.0.0.1 | The Server's API address (port 8080). |
| `SRV_SSH` | empty | ssh target of the Server host; empty runs the Server-side scripts on this host. |
| `SRV_SD` | this dir | This directory on the Server host. |
| `SESSION` | `~/session3` | `session.log`, `now` (the step running), `management.keys` (fetched from the Server), `results/`, `MD5SUMS`. |
| `SET` | `~/msmarco-api-set` | The data set on the client. |
| `BIN` | `<repo>/target/release` | `thoth-bench` and `search-load`. |
| `BLOCKS` | `A B C I J D E F G H K` | |
| `NPROBES` | `32,64,128,256,512` | Recall@10 per value (A, B) and D's steps. |
| `E4G_PROPS` | `MemoryMax=6G CPUQuota=400%` | The `4g` arm's limits: its 4 GiB budget plus request bytes and allocator headroom. |
| `SKIP_LIMITS` | empty | Unit properties to drop, e.g. `CPUQuota`; the arm runs without it. |
| `BIG` | `10M` | The size of the full-size ingests (B and H), e.g. `40M` (`docs/performance/benchmark-runbook-40m.md`). The set needs that many rows and its truth file. |
| `SIZE`, `SHORT` | | The dry run, below. |

**Watch:** `ssh $C tail /root/session3/session.log` (one line per step: name, exit, seconds, the
`ready` line), `ssh $C cat /root/session3/now`.

**Stop:** kill the `session.sh` PID (`ps -eo pid,args | grep '[s]ession.sh'`); the step running
is redone on the next launch.

## Copy-off

The droplets never hold a key to your own hosts or to Spaces: pull from your workstation
after each block (`session.log` says `block X done`), and again at the end. Every step's
Server-side files are already on the client.

```bash
mkdir -p ~/thoth-combined/droplet-session3
rsync -a $C:/root/session3/ ~/thoth-combined/droplet-session3/
# after K:
cd ~/thoth-combined/droplet-session3/results && md5sum -c --quiet ../MD5SUMS && echo copy verified
```

On the Mac, `md5 -r` in place of `md5sum` and compare the sorted lists as in
`docs/performance/droplet-baseline.md` section 7. Destroy the droplets only after `copy verified`.

## Analysis

```bash
python3 -I analyze.py ~/thoth-combined/droplet-session3/results            # the tables
python3 -I analyze.py ~/thoth-combined/droplet-session3/results/C-hybrid-4s  # one step, every measure per phase
```

The tables: run identity; ingest (docs/s, time until searchable, recall@10, recall per nprobe,
Segments once settled); per block of searches, users against req/s, p50/p99, 429s, Server CPU,
CPU per search, disk reads, block cache misses, IO pressure, RSS and ingest lag, with each
step's peak throughput (C, D, E, F, H); and where the CPU goes (J). It reads session 2's
results too.

## Dry run on a Linux workstation

The dry run uses one Linux host for both sides, without root: `server-setup.sh` and `restart.sh` then run
the Server as a **`systemd --user` service** (`~/.config/systemd/user/thoth-server.service`)
with its files under `~/thoth-session`, the configs' binds on 127.0.0.1, and no cache drop. The
user manager usually delegates memory and pids but not cpu (`cat /sys/fs/cgroup/user.slice/user-$(id -u).slice/user@$(id -u).service/cgroup.controllers`), so `MemoryMax` arms run limited and `CPUQuota`
is dropped (`SKIP_LIMITS=CPUQuota`; without it, `restart.sh` refuses the arm, since cpu.max
would not apply). Ports 8080 and 8081 must be free. The user manager must outlive the ssh
session: `loginctl enable-linger`, or launch from a tmux kept open.

```bash
cd <repo>/thoth-bench/scripts/droplet-session
bash selftest.sh                                    # stubs only: "selftest ok"
bash server-setup.sh > ~/server-setup.log 2>&1; echo $?   # builds new and base
SIZE=1M SHORT=1 SKIP_LIMITS=CPUQuota SET=<set dir> SESSION=~/session3-dry \
  setsid nohup bash session.sh > ~/session3-dry.out 2>&1 < /dev/null &
```

`SIZE=1M` makes every ingest 1M documents (recall needs `gt-ip-k10-1M.ibin` in the set; without
it the run reports recall not measured), and `SHORT=1` takes 5 s warmups, 15 s levels, the
first two user counts of each sweep, 20 s of settling and 10 s of perf: the whole queue in well
under an hour. Each step takes `/tmp/thoth-bench.lock`, so it waits for, and blocks, other
benchmarks on that host.

# spread-bar

The spread-search bar (`docs/design/clustering-design.md`, sections 2 and 6.2): the same Collection of N
Shards on one Node, then spread one Shard per Node over N Nodes, compared on recall, latency, CPU
per search and searches a second.

| File | What it does |
|---|---|
| `run.sh` | The run, from the client host. Its header has every setting. Two modes: one host (`thoth-ng-yyyx.25`: two setups, each ingesting, the Nodes pinned to core sets), and `HOSTS` (`thoth-ng-yyyx.66.1`: one Node per host over ssh, one ingest measured on Node 1 alone, then again once Moves spread its Shards). |
| `srv.sh` | The Servers' side, on each Node's host: start, join, Move, CPU, placement, stop. It stops only the Servers it started, by the PID it recorded. |
| `summarize.py` | `summary.md` and `summary.json` from a results dir: recall, latency and CPU per search at each rate, searches a second at saturation, the projection; in `HOSTS` mode the RTTs, the Moves, each phase's seconds and the bar's three checks. `--self-check`. |
| `profile.py` | Where a search's CPU goes, from `run.sh`'s `PROFILE_S` traces (macOS). |
| `local-set.py` | A set for a laptop: Cohere vectors with made-up text. |

## HOSTS mode on a laptop

Four Nodes on this host, `SSH=local` standing in for ssh (the same commands, run through bash),
each with its own ports (`PORT` + 10 per Node) and work dir, sized to a core set:

```bash
python3 -I thoth-bench/scripts/spread-bar/local-set.py ~/thoth-datasets/cohere-wiki-en-v3 ~/thoth-datasets/spread-bar-local 1000000
HOSTS='127.0.0.1 127.0.0.1 127.0.0.1 127.0.0.1' SSH=local NODE_CORES='0-2 3-5 6-8 9-11' \
  RATES='20 50' DURATION=15s SWEEP_DURATION=10s \
  bash thoth-bench/scripts/spread-bar/run.sh target/release ~/thoth-datasets/spread-bar-local <results dir> 100000
```

## Droplets

The bar of `thoth-ng-yyyx.66`: 4M MS MARCO documents (the first 4M of `msmarco-api-set-40m`),
1,024 dims, 4 Nodes on 4 droplets and a client droplet driving the load. About $0.90 an hour;
the run takes about two hours.

| | Nodes, 4 | Client |
|---|---|---|
| Type | General Purpose, 4 dedicated vCPU, 16 GB (`g-4vcpu-16gb`) | CPU-Optimized, 4 vCPU, 8 GB (`c-4`) |
| Disk | the droplet's own SSD, never a volume: Node 1 holds the whole Collection, about 12 GB at 2.9 KB a document, in its page cache | 30 GB or more: the set is about 18 GB |

One region and one VPC, Ubuntu 24.04, root over ssh with the workstation's key
(`doctl compute size list` lists the sizes). No key to the owner's hosts or to Spaces goes on a
droplet: the set comes through presigned URLs, and the results are pulled from the workstation.
The client holds a key of its own, which opens the Nodes only.

On the workstation: `C=root@<client>` and `N1` to `N4` the Nodes as it reaches them (public
addresses), and `P1` to `P4` the Nodes' private (VPC) addresses (on each,
`ip -4 -br addr show eth1`). The client reaches the Nodes at their private addresses, over ssh
and for the searches; the Nodes reach each other there too.

**1. The client: the code and the binaries.** The branch with clustering, built once here, the
Server copied to the Nodes, which need no toolchain:

```bash
ssh $C 'git clone -b feat/clustering https://github.com/dbblackdiamond/thoth.git /root/thoth-ng &&
  bash /root/thoth-ng/thoth-bench/scripts/baseline-setup.sh > /root/setup.log 2>&1 &&
  source ~/.cargo/env && cd /root/thoth-ng && cargo build --release -p thoth-server -p thoth-bench --bins &&
  apt-get install -y -qq zstd && ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519'
for n in $N1 $N2 $N3 $N4; do ssh $C cat .ssh/id_ed25519.pub | ssh $n 'cat >> .ssh/authorized_keys'; done
ssh $C "for p in $P1 $P2 $P3 $P4; do
  scp -o StrictHostKeyChecking=accept-new /root/thoth-ng/target/release/thoth-server \
    /root/thoth-ng/thoth-bench/scripts/spread-bar/srv.sh root@\$p:/root/ || exit 1; done && echo shipped"
```

**Check:** `shipped`. Each Node needs bash, curl and ping, which the image has, and its ports
open to the VPC: Node i listens at 18080 + 10(i - 1) (API) and + 2 (cluster), on its private
address only (a Cloud Firewall, if one is attached, must allow them).

**2. The set: the first 4M documents, then the truth.** `spaces-fetch.sh` with `PREFIX_DOCS`
streams `base.fbin` and `corpus.jsonl` and stops each download at 4M rows, so only about a
tenth of the 40M set crosses (`docs/performance/benchmark-runbook-40m.md`, stage 3, for `KEY` and the
presigning on everest). `SHA256SUMS` lists the whole files, so only the files fetched whole are
checked; `PREFIX_SUMS=<file>` checks the cut ones too: `msmarco-4m.sha256`, beside this README,
lists the four files of the 4M set as made on plexsrv (`thoth-ng-yyyx.66.2`).

```bash
scp thoth-bench/scripts/spaces-fetch.sh thoth-bench/scripts/spread-bar/msmarco-4m.sha256 $C:/root/
ssh everest "bash -s -- $KEY s3://thoth-datasets/msmarco-api-set-40m" < thoth-bench/scripts/spaces-presign.sh \
  | ssh $C 'PREFIX_DOCS=4000000 PREFIX_SUMS=/root/msmarco-4m.sha256 bash /root/spaces-fetch.sh /root/msmarco-4m'
scp <the 4M truth file>/gt-ip-k10-4M.ibin $C:/root/msmarco-4m/
```

**Check:** `base.fbin` is 16,384,000,008 bytes, `corpus.jsonl` 4,000,000 lines, the four files
`OK`, and `gt-ip-k10-4M.ibin` 156,128 bytes, sha256 `9af5928e...42157e` (the exact top 10 of
each dev query over the first 4M rows: `vector_truth`, `docs/performance/benchmark-msmarco-api.md`, "Truth files"). Without it `run.sh`
refuses to start: recall could not be measured.

**3. Run**, on the client, detached. `RATES` are the fixed rates of the latency table, under one
Node's ceiling; the sweep then rises from `SWEEP_FROM` until p99 passes `SWEEP_P99_MS` or a search
is refused, then halves the gap between the last rate that held and the lowest that broke until
it is 5% of the rate held or less (`SWEEP_BISECT`), for each setup: the two setups' saturation
compares finer than a x1.4 step. `SEARCH_TURNS=4` runs 4 searches at a time on each Node's 4
cores, in both setups: one Node at its best, which the bar compares spreading with (on 4 cores,
4 turns held 1989/498/421 bm25/vector/hybrid searches a second where the default 2 held
1621/460/383, `thoth-ng-bpwv`).

```bash
ssh $C "cd /root/thoth-ng && HOSTS='root@$P1 root@$P2 root@$P3 root@$P4' \
  SRV_DIR=/root/spread-bar SRV_BIN=/root/thoth-server SRV_SCRIPT=/root/srv.sh \
  RATES='20 50 100' SWEEP_FROM=100 SWEEP_STEP=1.4 SEARCH_TURNS=4 \
  setsid nohup bash thoth-bench/scripts/spread-bar/run.sh target/release /root/msmarco-4m /root/y66 4000000 \
  > /root/y66.out 2>&1 < /dev/null &"
```

**Watch:** `ssh $C tail -3 /root/y66/run.log` (a line per step), `ssh $C cat /root/y66/times.txt`
(each phase's seconds once done). It stops on its own: the Nodes stopped, their data removed,
`summary.md` written. To stop it sooner, kill the `run.sh` PID on the client
(`ps -eo pid,args | grep '[r]un.sh'`): its trap stops the Nodes it started.

**4. Pull the results**, then destroy the droplets:

```bash
mkdir -p ~/thoth-combined/spread-bar-y66/nodes
rsync -a $C:/root/y66/ ~/thoth-combined/spread-bar-y66/
for n in $N1 $N2 $N3 $N4; do rsync -a $n:/root/spread-bar/ ~/thoth-combined/spread-bar-y66/nodes/; done
cat ~/thoth-combined/spread-bar-y66/summary.md
```

The Nodes' side is each Node's `config.yaml`, `server.log` and data size (`data_kib`) under
`nodes/n<i>/node<i>/`. The results hold addresses and a throwaway management key: they stay
off the public repo.

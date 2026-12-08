# Running the baseline on a DigitalOcean droplet

How to take a fresh droplet to a running baseline queue (bead thoth-ng-cw3p), and back to
results on the Mac. Droplet #1 (2026-11-16) followed these steps; its results are in
`linux/droplet-cw3p-1/` (untracked).

## 0. Before provisioning

- The code to measure is committed on `main`, pushed to `origin`, and the
  gates pass.
- For the profile runs (balanced, write, read): thoth-ng-ybri is fixed. Droplet #1's balanced 10M
  failed the vector and hybrid p99 gates once its 12 GiB block cache filled.
- Size: Memory-Optimized, 16 vCPU, 128 GiB, 400 GiB local NVMe, Ubuntu 24.04 LTS (about $1/h).
  A 40M run needs 305 GiB free on the data disk (`baseline.sh` refuses otherwise). Do not use a
  network block volume: an IOPS cap would change the latency gates.
- Your ssh key is on the droplet for `root`.

## 1. Ship the code (on the Mac)

The repo is public on GitHub (`origin`, github.com/dbblackdiamond/thoth): push the branch, and
the droplet clones it.

```bash
cd ~/Documents/perso/source/thoth-ng
git push origin main
D=root@<droplet-ip>
```

For a commit you do not want on GitHub, send a git bundle instead
(`git bundle create /tmp/thoth.bundle HEAD <branch>`, `scp` it, and clone from the bundle file).

## 2. Set up the host (on the droplet)

```bash
ssh $D
git clone -b main https://github.com/dbblackdiamond/thoth.git /root/thoth-ng
bash /root/thoth-ng/thoth-bench/scripts/baseline-setup.sh > /root/setup.log 2>&1; echo setup=$?
```

Ubuntu 24.04 droplet images ship git, so the clone works before `baseline-setup.sh` runs.

On a fresh droplet, first-boot apt may still hold its lock (setup exits 100, "Could not get
lock"): wait for it (`while pgrep -x apt-get >/dev/null; do sleep 5; done`) and rerun.

`baseline-setup.sh` installs build-essential, pkg-config, git, sysstat (iostat), python3, perf for
the running kernel, and Rust (rustup). It also sets `kernel.perf_event_paranoid=1`, persisted in
`/etc/sysctl.d/99-perf.conf`.

Check before launching:

| Check | Command | Want |
|---|---|---|
| setup | `tail -3 /root/setup.log` | `open-file hard limit: ...`, setup=0 |
| tools | `which perf iostat python3; source ~/.cargo/env; rustc -V` | all found |
| open files | `ulimit -Hn` | >= 20000 (droplet #1: 1048576) |
| disk | `df -h /` | >= 305 GiB free for 40M |
| CPU | `lscpu \| grep 'Model name'` | note it: droplet #1 was a Xeon Platinum 8358 |
| idle | `vmstat 1 5` | `st` (steal) column 0 |

`baseline.sh` raises the soft open-file limit to the hard one itself and records the machine, the
kernel settings and the data disk (`disk.txt`, e.g. `vda`) in each result directory.

## 3. Smoke check (30 min)

Run one 10M run first and compare it with droplet #1 before paying for the long queue. For the
profile runs, use `10M:balanced`: its vector p99 per 1 s tick should stay near the default's
(25-60 ms) after ~5M docs, not step to ~260 ms as on droplet #1.

```bash
cd /root/thoth-ng
setsid nohup thoth-bench/scripts/baseline-queue.sh /root/cw3p-results /root/cw3p-data 10M:balanced \
  > /root/queue.out 2>&1 < /dev/null &
```

Vector p99 per tick (columns: elapsed s, docs, ms):

```bash
awk -F, 'NR > 1 && NR % 30 == 0 {printf "%.0f %d %.0f\n", $2, $3, $155 * 1000}' \
  /root/cw3p-results/balanced-10m-*/soak.csv | tail
```

## 4. Launch the queue

```bash
cd /root/thoth-ng
setsid nohup thoth-bench/scripts/baseline-queue.sh /root/cw3p-results /root/cw3p-data \
  20M 40M 20M:balanced 40M:balanced 40M:write 40M:read > /root/queue.out 2>&1 < /dev/null &
```

- Each run takes the bench lock (`/tmp/thoth-bench.lock`), so runs never overlap. A failed run
  does not stop the queue.
- Results: `/root/cw3p-results/NAME/`, `NAME.tgz`, `NAME.log` (build output, then the gw.py and
  post.py summary). Each run's data dir is deleted at its end.
- Approximate wall clock on droplet #1's hardware: 10M 0.5 h, 20M 1 h, 40M 2.5-3 h. The queue
  above is about 11 h.

## 5. Watch it

```bash
ssh $D cat /root/cw3p-results/queue.log                    # start/end lines, real exit codes
ssh $D 'tail -1 /root/cw3p-results/*/soak.csv | cut -d, -f2,3'  # elapsed s, docs acked
ssh $D 'grep "soak gate" /root/cw3p-results/NAME/soak.log'  # gates, once a run ends
```

A run's `exit=1` means a gate failed (or the soak crashed). `NAME.log` shows which.

## 6. Stop or change the queue

Kill the queue script by PID, then the `flock` it may have queued. Do not use `pkill -f <path>`
over ssh: it matches the ssh command line itself and kills the session.

```bash
ps -eo pid,args | grep -E '[b]aseline-queue|[f]lock -x'
kill <queue pid>          # the running soak keeps going to its end
kill <waiting flock pid>  # only a flock not yet running baseline.sh
```

To change the plan, let the running soak end, then launch a new queue (it waits on the lock).

## 7. Copy results off, then destroy

On the Mac:

```bash
N=droplet-cw3p-<n>
mkdir -p linux/$N
rsync -a $D:/root/cw3p-results/ linux/$N/
rsync -a $D:/root/setup.log linux/$N/
ssh $D 'cd /root/cw3p-results && find . -type f -exec md5sum {} + | sort -k2' | awk '{print $1}' > /tmp/r
(cd linux/$N && find . -type f ! -name setup.log -exec md5 -r {} + | sort -k2) | awk '{print $1}' > /tmp/l
diff /tmp/r /tmp/l && echo copy verified
```

Destroy the droplet only after `copy verified` and `ps -eo args | grep -c '[b]aseline.sh'` prints
0 on it. Then note the results in bead thoth-ng-cw3p.

## 8. The MS MARCO API set from Spaces

The API benchmarks (`thoth-bench --workload api`, `search-load`; `docs/performance/benchmark-msmarco-api.md`)
read the 10M MS MARCO API set. A copy lives in the private Spaces bucket `thoth-datasets` (sfo3),
under `msmarco-api-set/`, uploaded on 2026-11-26:

| Object | Size | Uncompressed |
|---|---|---|
| `base.fbin.zst` | 24.1 GB | 40.8 GB |
| `corpus.jsonl.zst` | 1.3 GB | 3.5 GB |
| `queries.fbin.zst`, `queries.jsonl.zst`, `gt-ip-k10-4M.ibin.zst` | 9.6 MB | 16.4 MB |
| `gt-ip-k10-9966682.ibin.zst`: the truth of the full set, for recall@10 of a `docs: 9966682` run (thoth-ng-aywd.2, uploaded 2026-11-27) | 130 KB | 156 KB |
| `SHA256SUMS` | | the uncompressed files' checksums |

Two scripts copy it to a droplet without the Spaces key ever reaching it:

- `thoth-bench/scripts/spaces-presign.sh` runs on the host that holds the key and prints one
  presigned download URL per object, valid 6 h by default. It needs the aws CLI v2 and reads
  only the key file given (line 1: the access key id, line 2: the secret, each the last field
  of its line), never the host's `~/.aws`.
- `thoth-bench/scripts/spaces-fetch.sh` runs on the droplet. It streams each `.zst` object
  through zstd into the target directory, so no compressed copy lands on disk, then checks
  `SHA256SUMS`. It needs curl and zstd. With `PREFIX_DOCS=N` it keeps the set's first N
  documents and stops each download there (`thoth-bench/scripts/spread-bar/README.md`,
  "Droplets"); `spaces-fetch-test.sh` tests it against a local http server.

From the Mac, with `K` the host holding the key (`K=user@host`) and `KEY` its key file there:

```bash
D=root@<droplet-ip>
ssh $D 'apt-get install -y -qq zstd >/dev/null'
scp thoth-bench/scripts/spaces-fetch.sh $D:/root/
ssh $K "bash -s -- $KEY" < thoth-bench/scripts/spaces-presign.sh \
  | ssh $D 'bash /root/spaces-fetch.sh /root/msmarco-api-set'
```

- The URLs pass through the pipe only: they are not printed or written on the Mac. Anyone holding
  one can read that object until it expires, so do not paste them anywhere.
- The droplet needs 44.3 GB (41.3 GiB) free for the set. On 2026-11-26 the copy took 3.5 min from sfo3 to a
  droplet in sfo2 (`base.fbin` 188 s), and the last lines read `OK` for each of the five files.
- Then point `dataset_dir` in `bench.yaml` (and `--set` for `search-load`) at `/root/msmarco-api-set`.
- For the API benchmarks, put the set on a client droplet in the Server droplet's VPC and use the
  Server's private address: from a home connection, ingest measures the uplink, not thoth.

A whole API session (Server setup, the blocks of ingests and search sweeps, copy-off and
analysis) is scripted in `thoth-bench/scripts/droplet-session/` (its README.md).

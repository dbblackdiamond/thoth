# Running the baseline on a DigitalOcean droplet

How to take a fresh droplet to a running baseline queue (bead thoth-ng-cw3p), and back to
results on the Mac. Droplet #1 (2026-11-16) followed these steps; its results are in
`linux/droplet-cw3p-1/` (untracked).

## 0. Before provisioning

- The code to measure is committed on `feat/ds2-storage-engine` and the gates pass.
- For the profile runs (balanced, write, read): thoth-ng-ybri is fixed. Droplet #1's balanced 10M
  failed the vector and hybrid p99 gates once its 12 GiB block cache filled.
- Size: Memory-Optimized, 16 vCPU, 128 GiB, 400 GiB local NVMe, Ubuntu 24.04 LTS (about $1/h).
  A 40M run needs 305 GiB free on the data disk (`baseline.sh` refuses otherwise). Do not use a
  network block volume: an IOPS cap would change the latency gates.
- Your ssh key is on the droplet for `root`.

## 1. Ship the code (on the Mac)

The repo has no remote: send a git bundle.

```bash
cd ~/Documents/perso/source/thoth-ng
git bundle create /tmp/thoth.bundle HEAD feat/ds2-storage-engine
D=root@<droplet-ip>
scp /tmp/thoth.bundle thoth-bench/scripts/baseline-setup.sh $D:/root/
```

## 2. Set up the host (on the droplet)

```bash
ssh $D
git clone -b feat/ds2-storage-engine /root/thoth.bundle /root/thoth-ng
bash /root/baseline-setup.sh > /root/setup.log 2>&1; echo setup=$?
```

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

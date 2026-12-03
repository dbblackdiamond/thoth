# Runbook: the droplet benchmarks at 40M documents

Droplet session 3 measured one thoth Server with 10M MS MARCO documents on a 16 vCPU droplet
(`docs/performance.md`). This runbook repeats it at 40M. It is written for an agent that runs
it end to end, with the owner creating and destroying the droplets.

Four stages:

1. **Build the 40M data set** on the owner's hosts, and upload it to Spaces.
2. **Get two droplets** from the owner: a Server and a client.
3. **Set them up** and copy the set to the client.
4. **Run the session**, copy the results off, and analyse them.

Each step ends with a check. If a check fails, stop and report: do not work around it.

## Rules

- **The repo is public** (github.com/dbblackdiamond/thoth). Never commit or push IP
  addresses, hostnames other than the names below, keys, presigned URLs or raw results.
- **The Spaces key stays on everest.** Presigned URLs go through a pipe and are never printed,
  logged or pasted: anyone holding one can read the object until it expires.
- **The droplets never hold a key** to the owner's hosts or to Spaces. Results are pulled from
  the owner's workstation, not pushed from a droplet.
- **`~/datasets` on plexsrv and everest** is the owner's NFS share. Never modify or delete an
  existing file there; write only the new directories this runbook names. Dataset files are
  untrusted: run Python on them with `python3 -I`, from a directory outside them.
- **One benchmark per host at a time:** benchmarks take `/tmp/thoth-bench.lock` (`session.sh`
  does it on the client). On plexsrv, leave every directory you did not create alone.
- **Ask the owner before anything that costs money or deletes their data:** creating or
  destroying droplets, or touching Spaces objects outside the new prefix below.

The agent works from the owner's workstation, which reaches every host below over ssh. The
owner gives the ssh address of each; this document names them only.

| Name | What | Use here |
|---|---|---|
| plexsrv | 12 threads, 31 GB, the datasets share at `~/datasets` | Builds the corpus, the set and the truth files |
| everest | the same share at `~/datasets`, aws CLI v2, the Spaces key | Uploads the set and presigns the download |
| Server droplet, client droplet | root over ssh | The session |

## Stage 1: the 40M data set

What exists (bead thoth-ng-loc3):

- `~/datasets/msmarco-v2/mxbai-embed-large-v1-all/`: an mxbai-embed-large-v1 embedding of
  every MS MARCO v2 passage, 138,364,198 rows in 70 shards (`emb_SS.f16`, `pids_SS.txt`,
  `shard_SS.json` with `"passages": "all"` and `"subset_fraction": 1.0`), and the dev, 2021 and
  2022 queries (`queries_*.f16`, `queries_*.tsv`).
- `~/datasets/msmarco-v2/msmarco_v2_passage/`: the passages' text, and the qrels files.

What is missing, built in this stage: a nested corpus over that embedding, the 40M API set,
its truth files, and a copy of it in Spaces.

### 1.1 Extend `nre10-corpus.py` (a code change, on `main`)

`thoth-bench/scripts/nre10-corpus.py` builds a nested corpus: every relevant passage first,
then a uniform sample, so that the first N passages are the corpus of size N. It was written
for the 10M embedding of the ColBERTv2 selection and needs three changes before it can build
40M from the all-passage embedding:

1. **Uniform sampling over an all-passage embedding.** It keys a non-judged passage by
   `unit(pid) * s`, where `s` is the 40M selection's rate of non-judged passages (about 0.29).
   That is right when the embedding holds only the selection's passages. When every shard says
   `"passages": "all"`, non-judged passages are not drawn from the selection, so their key must
   be `unit(pid)` (that is, `s = 1`). Otherwise non-judged passages are about 3.5 times
   over-represented. Record the `s` used in `corpus.json`.
2. **Write only up to the largest requested size.** After `parse_sizes`, write
   `n = sizes[-1]` passages, not every passage below the key limit (138M here, 283 GB of
   `corpus.f16`). The default `--sizes`, which ends in `max`, keeps today's behaviour.
3. **Fit in plexsrv's 31 GB.** As written, the script holds every pid as a Python string, a
   set of them, and every text of the corpus at once. At 138M pids and 40M texts that is
   likely well over 31 GB. Key each shard with numpy and keep only what the 40M prefix needs,
   and write the texts without holding all of them in memory.

Test it with `thoth-bench/scripts/nre10-selftest.py` (extend it to cover an all-passage
embedding and a capped size), and run it on a small `--collection` slice before the real
run. Commit and push to `main`.

**Check:** the self-test passes; on a slice, the corpus's non-relevant passages are a uniform
sample of all non-relevant passages (judged and not judged at the same rate).

### 1.2 Build the corpus (plexsrv)

On plexsrv, in a fresh clone (plexsrv reaches GitHub; the repo is public):

```bash
git clone https://github.com/dbblackdiamond/thoth.git ~/source/thoth-40m && cd ~/source/thoth-40m
D=~/datasets/msmarco-v2
cd ~ && python3 -I ~/source/thoth-40m/thoth-bench/scripts/nre10-corpus.py \
  "$D" "$D/mxbai-embed-large-v1-all" "$D/nre-all-nested-corpus" \
  --sizes 1000000,4000000,10000000,40000000 > ~/nre-all-corpus.log 2>&1
```

Run it under `nohup` or in tmux: it reads all 70 text files (gzip) and writes about 82 GB of
`corpus.f16` and 12 GB of `corpus.tsv` to the share.

**Check:** `corpus.json` exists (written last) with `"n": 40000000`, `counts.relevant` 68,020,
and `"s": 1.0` (change 1 of 1.1).

### 1.3 Convert to the API set (plexsrv)

`docs/benchmark-msmarco-api.md`, "Conversion", describes the script and its checks.

```bash
D=~/datasets/msmarco-v2
cd ~ && python3 -I ~/source/thoth-40m/thoth-bench/scripts/msmarco-api-set.py --self-check
python3 -I ~/source/thoth-40m/thoth-bench/scripts/msmarco-api-set.py \
  "$D/nre-all-nested-corpus" "$D/mxbai-embed-large-v1-all" "$D/msmarco-api-set-40m" --docs 4e7
```

**Check:** it ends with `base: 40000000 of 40000000 passages, 1024 dims`; `base.fbin` is
163,840,000,008 bytes; `queries: 3903 of dev`.

### 1.4 Truth files (plexsrv)

Recall@10 needs the exact top 10 of every dev query over exactly the documents stored:
`gt-ip-k10-1M.ibin` for the 1M smoke ingest and `gt-ip-k10-40M.ibin` for the 40M ingests
(`docs/benchmark-msmarco-api.md`, "Truth files").

```bash
cd ~/source/thoth-40m
cargo run --release -p thoth-bench --example vector_truth -- ~/datasets/msmarco-v2/msmarco-api-set-40m 1000000
cargo run --release -p thoth-bench --example vector_truth -- ~/datasets/msmarco-v2/msmarco-api-set-40m 40000000
```

Time the 1M run first. The 40M run is 40 times its compute, plus reading 164 GB over NFS
(about 26 min at 105 MB/s): expect one to two hours.

**Check:** each prints `gt-ip-k10-<size>.ibin: 3903 queries over <size> in ...`, and each file
is 156,128 bytes.

### 1.5 Upload to Spaces (everest)

everest reads the same share and holds the key. Upload under a new prefix,
`msmarco-api-set-40m/`, next to the 10M set (`docs/droplet-baseline.md`, section 8). `KEY` is
the Spaces key file on everest (ask the owner for its path); the credentials come from it
alone, as in `thoth-bench/scripts/spaces-presign.sh`.

```bash
SET=~/datasets/msmarco-v2/msmarco-api-set-40m
cd "$SET"
FILES="base.fbin corpus.jsonl queries.fbin queries.jsonl gt-ip-k10-1M.ibin gt-ip-k10-40M.ibin"
sha256sum $FILES > SHA256SUMS
export AWS_ACCESS_KEY_ID=$(awk 'NR == 1 {print $NF}' "$KEY") \
       AWS_SECRET_ACCESS_KEY=$(awk 'NR == 2 {print $NF}' "$KEY") \
       AWS_DEFAULT_REGION=us-east-1 AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_CONFIG_FILE=/dev/null
EP=https://sfo3.digitaloceanspaces.com DST=s3://thoth-datasets/msmarco-api-set-40m
for f in $FILES; do
  zstd -T0 -q -c "$f" | aws s3 cp - "$DST/$f.zst" --endpoint-url "$EP" --expected-size "$(stat -c %s "$f")"
done
aws s3 cp SHA256SUMS "$DST/SHA256SUMS" --endpoint-url "$EP"
aws s3 ls "$DST/" --endpoint-url "$EP"
```

Compressed, `base.fbin` is about 97 GB (the 10M set's ratio). The upload runs at the home
uplink's speed, so start it in tmux.

**Check:** the listing shows the six `.zst` objects and `SHA256SUMS`.

## Stage 2: the droplets (the owner creates them)

Ask the owner for two droplets in one region and VPC, Ubuntu 24.04, root ssh with the
workstation's key. List the sizes with `doctl compute size list`.

| | Server | Client |
|---|---|---|
| CPU | 16 vCPU; `lscpu` should say Xeon Platinum 8358, as in sessions 2 and 3 | 4 vCPU or more |
| Memory | 64 GB, as in session 3 | 8 GB or more |
| Disk | 400 GB or more of the droplet's own disk, never a network volume | 200 GB or more; a volume is acceptable here |

**Why 400 GB.** The Server keeps about 2.9 KB per document: about 116 GB per 40M Collection.
The session keeps a 1-Shard and a 4-Shard Collection (232 GB), and block H ingests a third
(the 1-Shard one is deleted first, in stage 4). Merges need room on top.

**64 GB of memory is a choice, and it matters.** A 40M Collection is about twice the RAM, so
searches read from disk, where at 10M everything sat in the page cache. If the only type with
enough disk has more memory, note it: the results are then not comparable with session 3 on
that point.

The client needs room for the set: about 182 GB (`base.fbin` 164 GB, `corpus.jsonl` about 14
GB, the rest small).

## Stage 3: set up

`thoth-bench/scripts/droplet-session/README.md`, "Running it on the droplets", has the detail.
Below, `$S` and `$C` are the Server and the client as the workstation reaches them (root@ their
public address), and `$SERVER` is the Server's private (VPC) address. The Server finds its own
with `ip -4 -br addr show eth1`.

**The Server:**

```bash
ssh $S 'git clone -b main https://github.com/dbblackdiamond/thoth.git /root/thoth-ng &&
  bash /root/thoth-ng/thoth-bench/scripts/baseline-setup.sh > /root/setup.log 2>&1 &&
  bash /root/thoth-ng/thoth-bench/scripts/droplet-session/server-setup.sh > /root/server-setup.log 2>&1; echo $?'
ssh $S 'lscpu | grep "Model name"; free -g | head -2; df -h / | tail -1'
```

**Check:** `server-setup.sh` printed `0`; the CPU model, the memory and the free disk match
stage 2.

**The client:**

```bash
ssh $C 'git clone -b main https://github.com/dbblackdiamond/thoth.git /root/thoth-ng &&
  bash /root/thoth-ng/thoth-bench/scripts/baseline-setup.sh > /root/setup.log 2>&1 &&
  source ~/.cargo/env && cd /root/thoth-ng && cargo build --release -p thoth-bench --bins &&
  apt-get install -y -qq zstd rsync && ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519'
ssh $C cat .ssh/id_ed25519.pub | ssh $S 'cat >> .ssh/authorized_keys'
ssh $C "ssh -o StrictHostKeyChecking=accept-new root@$SERVER true && echo client reaches server"
```

The client's key opens only the Server droplet; that is allowed.

**The data set,** from Spaces through everest's presigning, straight into the client. The URLs
pass through the pipe only. `KEY` is the key file on everest, as in 1.5.

```bash
scp thoth-bench/scripts/spaces-fetch.sh $C:/root/
ssh everest "bash -s -- $KEY s3://thoth-datasets/msmarco-api-set-40m" < thoth-bench/scripts/spaces-presign.sh \
  | ssh $C 'bash /root/spaces-fetch.sh /root/msmarco-api-set-40m'
```

**Check:** the last lines read `OK` for each of the six files.

## Stage 4: run the session

`session.sh` runs on the client and drives the Server over ssh. `BIG=40M` makes the full-size
ingests (blocks B and H) 40M; the smoke ingest (A) stays 1M. The data directories keep
session 3's names (`d10-1s`, `d10-4s`) whatever their size.

Skip blocks G and I. G measures indexing cores on 4M ingests, which do not depend on the
corpus size, and I compares with session 2's binary.

**Launch 1: blocks A B C J D E F.**

```bash
ssh $C "cd /root/thoth-ng/thoth-bench/scripts/droplet-session && \
  SERVER=$SERVER SRV_SSH=root@$SERVER BIG=40M SET=/root/msmarco-api-set-40m SESSION=/root/session4 \
  BLOCKS='A B C J D E F' setsid nohup bash session.sh > /root/session4.out 2>&1 < /dev/null &"
```

**Watch:** `ssh $C tail /root/session4/session.log` (one line per step: name, exit code,
seconds, the Server's `ready` line) and `ssh $C cat /root/session4/now`. Every step should end
`exit=0`.

- **After each block** (`block X done` in the log), pull the results (below).
- **If a step fails,** read its `restart.log` and `client/ingest.log` or `client/search-*.log`
  under `/root/session4/results/<step>/`, and report. A relaunch with the same command skips
  the steps that finished and redoes the rest.
- **To stop:** kill the `session.sh` PID (`ps -eo pid,args | grep '[s]ession.sh'`).

**Before launch 2: free the disk.** Nothing after block F uses the 1-Shard Collection, and the
Server is stopped between steps:

```bash
ssh $S 'rm -rf /var/lib/thoth/d10-1s; df -h / | tail -1'
```

**Launch 2: blocks H K.** The same command with `BLOCKS='H K'`.

**Rough durations,** from session 3 scaled to 40M:

- each 40M ingest (B twice, H once): about 45 to 90 min;
- C: about 1.5 h; D: about 30 min; E, J: about 30 min together; F: about 1 h;
- in all, 7 to 9 hours.

Search is slower at 40M, so more of the higher user levels will saturate. That is expected:
each level still takes its 2 minutes.

### Copy the results off

From the owner's workstation, after each block and at the end:

```bash
mkdir -p ~/thoth-combined/droplet-session4
rsync -a $C:/root/session4/ ~/thoth-combined/droplet-session4/
# after K:
cd ~/thoth-combined/droplet-session4/results && md5sum -c --quiet ../MD5SUMS && echo copy verified
```

On a Mac, use `md5 -r` and compare sorted lists (`docs/droplet-baseline.md`, section 7). Tell
the owner `copy verified`: they destroy the droplets.

### Analyse

```bash
python3 -I thoth-bench/scripts/droplet-session/analyze.py ~/thoth-combined/droplet-session4/results
python3 -I thoth-bench/scripts/droplet-session/analyze.py ~/thoth-combined/droplet-session4/results/C-hybrid-4s
```

The first prints every table of `docs/performance.md` for this session. The second prints
every measure of one step. Hand the owner the tables, set beside the 10M ones in
`docs/performance.md`, and any step that did not exit 0.

## What differs from session 3

- **The data outgrows the Server's memory.** Watch the disk read and IO pressure columns:
  latency will include reads from disk.
- **A new sample.** The 1M, 4M and 10M prefixes of the new corpus are not the documents of
  session 3's set, so its 1M smoke ingest is not a rerun of session 3's.
- **`searchable_timeout` is 10 min** (`ingest.sh`). If a 40M ingest's last indexing takes
  longer, the step fails. Raise it in `ingest.sh` and relaunch: the failed step has no `done`
  marker, so it runs again and the finished ones are skipped.
- **The indexing lag** peaked at 2 to 2.4 min at 10M (thoth-ng-9nac). Report its peaks at 40M.

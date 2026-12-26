#!/usr/bin/env bash
# thoth-ng-5eyq.26.3: what the readiness hints carried by the probes cost an idle cluster, against
# the build before them. It runs run.sh's idle step (4 Nodes, each Shard 3 Data Replicas and
# SEARCH_REPLICAS Replicas in all, N Shards, a 1 s heartbeat and a 1 s probe interval) on each
# build in turn, ROUNDS times, alternating so that a drift of the host falls on both, then prints
# each run's CPU % and context switches/s a Node and the loopback KB/s, as section 9's idle table
# in docs/performance/replication-measures.md has them: its 1 s / 1 s / 500 row read 55.69 to
# 56.70 % a Node (46.47 on the Search-only Replicas' Node), 43,613 to 43,907 context switches/s
# (40,998) and 1,614.8 KB/s. bash 3.2 and 5.
#
#   hints-cost.sh BASE_BIN HINTS_BIN    the thoth-server binaries before the hints and with them
#
# Env: as run.sh (SET, R, W, PORT, SEARCH_REPLICAS, IDLE, SETTLE, ...), N (500), ROUNDS (2).
# Results: R/hints-cost/<base|hints>-<round>/idle-repl-n<N>-hb1s-probe1s/ as run.sh writes them,
# and R/hints-cost/summary.txt, which names each binary's SHA-256.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
usage="usage: hints-cost.sh BASE_BIN HINTS_BIN"
base=${1:?$usage}
hints=${2:?$usage}
for bin in "$base" "$hints"; do [ -x "$bin" ] || { echo "$bin: not an executable" >&2; exit 2; }; done
N=${N:-500} ROUNDS=${ROUNDS:-2}
out=${R:-$PWD/results}/hints-cost
mkdir -p "$out"
round=1
while [ "$round" -le "$ROUNDS" ]; do
  for build in base hints; do
    bin=$base
    [ "$build" = base ] || bin=$hints
    R=$out/$build-$round BIN=$bin "$here/run.sh" idle repl "$N" 1s 1s
  done
  round=$((round + 1))
done
python3 -I - "$out" "$N" "$base" "$hints" > "$out/summary.txt" << 'EOF'
import glob, hashlib, json, os, sys
out, n, base, hints = sys.argv[1:]
for name, path in (("base", base), ("hints", hints)):
    print(f"{name}: {path} sha256 {hashlib.sha256(open(path, 'rb').read()).hexdigest()}")
# Loopback in bytes a second as analyze.py gives it, and KB/s at 1,000 bytes a KB.
print(f"{'run':<10} {'node':>4} {'cpu %':>8} {'ctx/s':>10} {'replicas':>8} {'primary':>8} {'loopback B/s':>14} {'KB/s':>9}")
for run in sorted(glob.glob(os.path.join(out, "*-*"))):
    found = os.path.join(run, f"idle-repl-n{n}-hb1s-probe1s", "an-idle.json")
    if not os.path.exists(found):
        print(f"{os.path.basename(run):<10} no an-idle.json")
        continue
    a = json.load(open(found))
    bps = (a.get("loopback") or {}).get("bytes_per_s")
    lo = (f"{bps:.1f}", f"{bps / 1000:.1f}") if bps is not None else ("-", "-")
    for i, node in sorted(a.get("nodes", {}).items()):
        f = lambda k, fmt: format(node[k], fmt) if node.get(k) is not None else "-"
        print(f"{os.path.basename(run):<10} {i:>4} {f('cpu_pct', '.2f'):>8} {f('ctx_per_s', '.0f'):>10}"
              f" {f('replicas', '.0f'):>8} {f('primary', '.0f'):>8} {lo[0]:>14} {lo[1]:>9}")
    print(f"{os.path.basename(run):<10} elections: {a.get('elections')}")
EOF
cat "$out/summary.txt"

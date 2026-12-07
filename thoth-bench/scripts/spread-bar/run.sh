#!/usr/bin/env bash
# thoth-ng-yyyx.25: the spread-search bar on one host. The same Collection of N Shards (N = the
# core sets of SPREAD_CORES, 4 by default) on one Node, then spread one Shard per Node over N
# Nodes, at equal total resources: the one Node pinned to ONE_CORES, each of the N Nodes to its
# own set, the engine's read caches split alike (srv.sh). Each setup, back to back: start and
# form the cluster, ingest `docs` rows of the set through Node 1 (thoth-bench api: wait until
# searchable, then recall@10 through Node 1), wait until the Servers' CPU settles, then per
# search kind an uncounted warmup and one search-load run per rate (users = rate, one search a
# second each), the searches sent to every Node in turn, the Servers' utime + stime read before
# and after each run, and 10 s idle again at the end (the lower idle rate is subtracted later).
# Then summarize.py.
#
# Runs where the load generator runs: this host (LOAD_CORES pins it, off the Servers' cores), or
# a second host driving the Servers' host over ssh (SRV_SSH, SRV_HOST, and the SRV_* paths as
# that host sees them, in single quotes so that ~ expands there). The set is read here.
#
# With PROFILE_S (macOS, the Servers on this host), each kind is then searched once more at the
# first rate, uncounted, while xctrace's Time Profiler records every process for PROFILE_S
# seconds; only its samples table is kept (the trace also holds the environment), and
# profile.py breaks each setup's CPU per search down from it (thoth-ng-yyyx.74).
#
# On a laptop (thoth-ng-yyyx.74): nothing is pinned without taskset, each Node's engine only
# sized to its core set, and the reads of a 12-core engine contend on macOS (a pread per vector
# candidate, the block cache's lock) enough to cost more CPU than the 4 spread Nodes together,
# so the one Node is sized as one spread Node is. The set is real vectors with made-up text:
#   python3 -I local-set.py ~/thoth-datasets/cohere-wiki-en-v3 ~/thoth-datasets/spread-bar-local 1000000
#   ONE_CORES=0-2 RATES=50 DURATION=20s PORT=28080 PROFILE_S=10 \
#     run.sh target/release ~/thoth-datasets/spread-bar-local <results dir> 1000000
#   python3 -I profile.py <results dir>
#
# Usage: run.sh <release dir> <dataset dir> <results dir, new or empty> <docs>
set -euo pipefail
[ $# -eq 4 ] || { echo "usage: run.sh <release dir> <dataset dir> <results dir> <docs>" >&2; exit 2; }
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
REL=$(cd "$1" && pwd) SET=$(cd "$2" && pwd) DOCS=$4
mkdir -p "$3"
OUT=$(cd "$3" && pwd)
[ -z "$(ls -A "$OUT")" ] || { echo "$OUT is not empty" >&2; exit 2; }

ONE_CORES=${ONE_CORES:-0-11}                 # the one Node's cores
SPREAD_CORES=${SPREAD_CORES:-0-2 3-5 6-8 9-11}  # one Node per set, one Shard per Node
LOAD_CORES=${LOAD_CORES:-}                   # the bench's and search-load's cores here; empty: not pinned
RATES=${RATES:-20 50 100}                    # searches a second, the same total in both setups
MODES=${MODES:-bm25 vector hybrid}
DURATION=${DURATION:-60s}                    # each rate's timed run
WARMUP=${WARMUP:-10s}                        # each kind's uncounted run, at the first rate
PORT=${PORT:-18080}                          # Node i: PORT+10(i-1) API, +1 admin, +2 cluster
MEM_SCALE=${MEM_SCALE:-1}                    # each spread Node's read caches, x the engine's defaults
# Every Node's max_searches_in_flight (0: the Server's, 4 x its searching cores x the Nodes, 4 on
# one 3-core Node, 16 on each of 4). Each round another Node sends takes a place too (yyyx.53);
# before yyyx.73 the default, then 4 x the turns, refused 429s spread at 100/s. Above the cap,
# a search waits for an engine turn instead, as latency.
IN_FLIGHT=${IN_FLIGHT:-64}
SETTLE_CORES=${SETTLE_CORES:-0.1}            # idle: the Servers together use less, over 10 s
SETTLE_MAX=${SETTLE_MAX:-1200}               # seconds to wait for it, then go on (noted)
INGEST_CLIENTS=${INGEST_CLIENTS:-8}
SRV_SSH=${SRV_SSH:-}                         # ssh destination of the Servers' host; empty: this host
PROFILE_S=${PROFILE_S:-}                     # seconds of Time Profiler per kind (macOS); empty: none
if [ -n "$PROFILE_S" ] && { [ -n "$SRV_SSH" ] || ! command -v xcrun > /dev/null; }; then
  echo "PROFILE_S needs macOS's xcrun and the Servers on this host" >&2
  exit 2
fi
if [ -n "$SRV_SSH" ]; then
  for v in SRV_HOST SRV_DIR SRV_BIN SRV_SCRIPT; do
    [ -n "${!v:-}" ] || { echo "SRV_SSH needs $v, as the Servers' host sees it" >&2; exit 2; }
  done
fi
SRV_HOST=${SRV_HOST:-127.0.0.1}              # the Servers' host as this one reaches its APIs
SRV_DIR=${SRV_DIR:-$OUT/work}                # on the Servers' host: configs, logs, data (removed at stop)
SRV_BIN=${SRV_BIN:-$REL/thoth-server}
SRV_SCRIPT=${SRV_SCRIPT:-$HERE/srv.sh}

N=$(echo $SPREAD_CORES | wc -w | tr -d ' ')
DIMS=$(od -An -tu4 -j4 -N4 "$SET/base.fbin" | tr -d ' ')
BIND=0.0.0.0
case $SRV_HOST in 127.0.0.1 | localhost) BIND=127.0.0.1 ;; esac
FIRST_RATE=${RATES%% *}
W=

srv() {
  if [ -n "$SRV_SSH" ]; then
    ssh -o BatchMode=yes "$SRV_SSH" "$SRV_SCRIPT $W $*"
  else
    "$SRV_SCRIPT" "$W" "$@"
  fi
}
# Runs the load generator's command, pinned to LOAD_CORES. In the background and waited for, so a
# signal runs the traps at once, not once the command is done (bash defers them); $! is the
# command itself (taskset execs it), which cleanup stops too.
pin() {
  if [ -n "$LOAD_CORES" ] && command -v taskset > /dev/null; then
    taskset -c "$LOAD_CORES" "$@" &
  else
    "$@" &
  fi
  child=$!
  local status=0
  wait "$child" || status=$?
  child=
  return "$status"
}
log() { echo "$(date -u +%T) $*" | tee -a "$OUT/run.log" >&2; }
child=
cleanup() {
  [ -z "$child" ] || kill "$child" 2> /dev/null || true
  [ -z "$W" ] || srv stop > /dev/null 2>&1 || true
}
# 10 s of the Servers' CPU, kept in $1/cpu.txt as $2-start and $2-end; $busy: the cores they used.
idle() {
  local a b
  a=$(srv cpu)
  sleep 10
  b=$(srv cpu)
  printf '%s-start %s\n%s-end %s\n' "$2" "$a" "$2" "$b" >> "$1/cpu.txt"
  busy=$(awk -v a="$a" -v b="$b" 'BEGIN { n = split(a, x); split(b, y)
    for (i = 2; i <= n; i++) s += y[i] - x[i]; printf "%.3f", s / (y[1] - x[1]) }')
}
trap cleanup EXIT
trap 'exit 130' INT TERM

cat > "$OUT/params.env" <<EOF
DOCS=$DOCS
DIMS=$DIMS
SET=$SET
COMMIT=$(git -C "$REPO" rev-parse --short HEAD 2> /dev/null || echo unknown)
ONE_CORES=$ONE_CORES
SPREAD_CORES=$SPREAD_CORES
LOAD_CORES=$LOAD_CORES
RATES=$RATES
MODES=$MODES
DURATION=$DURATION
MEM_SCALE=$MEM_SCALE
IN_FLIGHT=$IN_FLIGHT
SRV_SSH=$SRV_SSH
SRV_HOST=$SRV_HOST
PROFILE_S=$PROFILE_S
TASKSET=$(command -v taskset > /dev/null && echo yes || echo no)
EOF

# setup name, read-cache multiple, core sets...
run_setup() {
  local name=$1 mem=$2 D=$OUT/$1
  shift 2
  W=$SRV_DIR/$name
  mkdir -p "$D"
  log "$name: starting $# Node(s) on cores $*"
  local ports
  ports=($(srv start "$SRV_BIN" "$BIND" "$PORT" "$mem" "$IN_FLIGHT" "$@"))
  [ ${#ports[@]} -eq $# ] || { log "$name: srv start gave ports '${ports[*]}'"; exit 1; }
  (umask 077; srv key > "$OUT/management.keys")
  cat > "$D/api.yaml" <<EOF
dataset_dir: $SET
docs: $DOCS
dims: $DIMS
shards: $N
ingest:
  closed: { clients: $INGEST_CLIENTS, docs: $DOCS }
  open: { rate: 1, duration: 0s, max_in_flight: 1 }
search:
  mix: { text: 1, vector: 1, hybrid: 1, filtered: 1 }
  closed: { clients: 1, duration: 0s }
  open: { rate: 1, duration: 0s, max_in_flight: 1 }
searchable_timeout: 2h
min_recall_at_10: 0
server:
  url: http://$SRV_HOST:${ports[0]}
  key_file: $OUT/management.keys
  tenant: default
EOF
  log "$name: ingest of $DOCS documents and recall, through Node 1"
  pin "$REL/thoth-bench" --config "$REPO/thoth-bench/config/default.yaml" --workload api \
    --workload-config "$D/api.yaml" --report "$D/api.json" 2> "$D/api.log" \
    || { log "$name: thoth-bench failed:"; tail -5 "$D/api.log" >&2; exit 1; }
  srv placement > "$D/placement.json"

  log "$name: waiting for the Servers' CPU to settle under $SETTLE_CORES cores"
  local start=$SECONDS
  while :; do
    idle "$D" idle
    awk -v b="$busy" -v m="$SETTLE_CORES" 'BEGIN { exit !(b < m) }' && break
    [ $((SECONDS - start)) -lt "$SETTLE_MAX" ] || { log "$name: not settled after $SETTLE_MAX s: $busy cores"; break; }
  done
  log "$name: idle at $busy cores"

  local urls=
  for p in "${ports[@]}"; do urls=$urls,http://$SRV_HOST:$p; done
  urls=${urls#,}
  for mode in $MODES; do
    log "$name: $mode, warmup $WARMUP at $FIRST_RATE/s"
    pin "$REL/search-load" --url "$urls" --key-file "$OUT/management.keys" --set "$SET" \
      --mode "$mode" --users "$FIRST_RATE" --duration "$WARMUP" --json "$D/warmup-$mode.json" \
      > "$D/warmup-$mode.txt" 2>&1 \
      || log "$name: $mode warmup failed, going on (yyyx.67): $(tail -1 "$D/warmup-$mode.txt")"
    for rate in $RATES; do
      log "$name: $mode at $rate/s for $DURATION"
      echo "$mode-$rate-start $(srv cpu)" >> "$D/cpu.txt"
      pin "$REL/search-load" --url "$urls" --key-file "$OUT/management.keys" --set "$SET" \
        --mode "$mode" --users "$rate" --duration "$DURATION" --json "$D/$mode-$rate.json" > "$D/$mode-$rate.txt"
      echo "$mode-$rate-end $(srv cpu)" >> "$D/cpu.txt"
    done
    if [ -n "$PROFILE_S" ]; then
      log "$name: $mode, profiled for $PROFILE_S s at $FIRST_RATE/s"
      srv pids > "$D/pids.txt"
      (sleep 3; xcrun xctrace record --template 'Time Profiler' --all-processes \
        --time-limit "${PROFILE_S}s" --output "$D/$mode.trace" > /dev/null 2>&1) &
      local tracer=$!
      pin "$REL/search-load" --url "$urls" --key-file "$OUT/management.keys" --set "$SET" \
        --mode "$mode" --users "$FIRST_RATE" --duration "$((PROFILE_S + 6))s" > "$D/profile-$mode.txt"
      wait "$tracer"
      xcrun xctrace export --input "$D/$mode.trace" \
        --xpath '/trace-toc/run[@number="1"]/data/table[@schema="time-profile"]' > "$D/$mode-profile.xml"
      rm -rf "$D/$mode.trace"
    fi
  done
  idle "$D" idle-after
  log "$name: idle at $busy cores after the searches"
  srv stop
  W=
  log "$name: stopped"
}

run_setup one $((MEM_SCALE * N)) $ONE_CORES
run_setup spread "$MEM_SCALE" $SPREAD_CORES
python3 -I "$HERE/summarize.py" "$OUT" | tee "$OUT/summary.md"

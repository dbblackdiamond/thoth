#!/usr/bin/env bash
# thoth-ng-yyyx.25: the spread-search bar on one host. The same Collection of N Shards (N = the
# core sets of SPREAD_CORES, 4 by default) on one Node, then spread one Shard per Node over N
# Nodes, at equal total resources: the one Node pinned to ONE_CORES, each of the N Nodes to its
# own set, the engine's read caches split alike (srv.sh). Each setup, back to back: start and
# form the cluster, ingest `docs` rows of the set through Node 1 (thoth-bench api: wait until
# searchable, then recall@10 through Node 1), wait until the Servers' CPU settles, then measure
# (below). Then summarize.py.
#
# Runs where the load generator runs: this host (LOAD_CORES pins it, off the Servers' cores), or
# a second host driving the Servers' host over ssh (SRV_SSH, SRV_HOST, and the SRV_* paths as
# that host sees them, in single quotes so that ~ expands there). The set is read here.
#
# HOSTS mode (thoth-ng-yyyx.66.1, the bar on droplets; README.md, "Droplets"): one Node per
# entry of HOSTS, each a Server on its own host, reached over ssh from this host, the client, at
# the SRV_* paths. One ingest, measured on one Node, then spread by Moves on the same Segments
# and Codebook: the RTTs first (ping, the client to each Node and between Nodes); every Node
# started as a cluster of one; the N-Shard Collection created on Node 1 and the documents
# ingested through it; then built (a vector probe that scans no Segment exactly, so every
# Segment has lists of the Collection's Codebook; no Segment index stale on any Node; then the
# CPU settles); recall@10 through Node 1 (thoth-bench api, `existing`); one Node measured, its
# searches sent to Node 1. Then Nodes 2..N join Node 1's cluster (POST /cluster/join on each,
# naming Node 1's cluster listener) and Shard k moves to Node k (POST /cluster/moves), one Move
# at a time, each until Node 1's placement lists it done: no `moving`, Node k alone in the
# Shard's Placement and In-sync set and its Primary Replica. Built again, recall again, then
# spread measured, the searches sent to every Node in turn. The placement before each
# measurement; per phase its seconds (times.txt).
#
# A measurement, per search kind (MODES): an uncounted warmup at the first rate, one search-load
# run per rate (users = rate, one search a second each), then the saturation sweep (unless
# SWEEP_P99_MS is 0): SWEEP_FROM searches a second, then SWEEP_STEP times more each run, until a
# run breaks (summarize.py's `--holds`: p99 over SWEEP_P99_MS ms, a search refused or failed,
# or under 90% of the rate answered) or the rate passes SWEEP_MAX; once a run broke, the gap
# between the last rate that held and the lowest that broke is halved, a run at its middle,
# until it is SWEEP_BISECT of the rate held or less (5%: three runs after a x1.4 step), so the
# setups' saturation compares finer than a step. Around each run, each Node's
# utime + stime (cpu.txt) and the client's CPU (client.txt: the host's busy time on Linux, the
# run's processes' on macOS); 10 s idle at the end (the lower idle rate is subtracted later).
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
# The HOSTS mode on a laptop, 4 local Nodes, `SSH=local` standing in for ssh:
#   HOSTS='127.0.0.1 127.0.0.1 127.0.0.1 127.0.0.1' SSH=local NODE_CORES='0-2 3-5 6-8 9-11' \
#     RATES='20 50' DURATION=15s run.sh target/release ~/thoth-datasets/spread-bar-local <results dir> 100000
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
# Every Node's engine.cpu.max_searching_cores, the searches its Engine runs at once; 0: the
# Engine's 30% of its cores, at least 1 (1 on 4 cores, so one search at a time: thoth-ng-yyyx.66).
SEARCH_TURNS=${SEARCH_TURNS:-0}
SETTLE_CORES=${SETTLE_CORES:-0.1}            # idle: the Servers together use less, over 10 s
SETTLE_MAX=${SETTLE_MAX:-1200}               # seconds to wait for it, then go on (noted)
INGEST_CLIENTS=${INGEST_CLIENTS:-8}
SWEEP_P99_MS=${SWEEP_P99_MS:-100}            # a sweep run breaks above this p99; 0: no sweep
SWEEP_FROM=${SWEEP_FROM:-$((2 * ${RATES##* }))}  # the sweep's first rate: twice the last of RATES
SWEEP_STEP=${SWEEP_STEP:-1.5}                # each sweep run's rate over the one before
SWEEP_MAX=${SWEEP_MAX:-10000}                # the sweep stops past it, broken or not
SWEEP_BISECT=${SWEEP_BISECT:-0.05}           # once broken, halve the gap held..broke down to this share; 0: none
SWEEP_DURATION=${SWEEP_DURATION:-30s}
SRV_SSH=${SRV_SSH:-}                         # ssh destination of the Servers' host; empty: this host
PROFILE_S=${PROFILE_S:-}                     # seconds of Time Profiler per kind (macOS); empty: none
HOSTS=${HOSTS:-}                             # HOSTS mode: one Node per ssh destination ([user@]host)
ADDRS=${ADDRS:-}                             # the Nodes' IPs, as the client and the Nodes reach them; default: HOSTS without user@
NODE_CORES=${NODE_CORES:-}                   # HOSTS mode: a core set per Node, `-` for none; empty: none
MOVE_BPS=${MOVE_BPS:-}                       # server.move_bytes_per_second, e.g. 0 (unpaced); empty: the Server's (64Mi)
BUILT_MAX=${BUILT_MAX:-7200}                 # seconds to wait for the indexes and the Codebook, then go on (noted)
MOVE_MAX=${MOVE_MAX:-3600}                   # seconds a Move may take before the run stops
# How this host reaches each Node's: `local` runs the command here, through bash, as ssh would.
SSH=${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=30 -o StrictHostKeyChecking=accept-new}
if [ -n "$PROFILE_S" ] && { [ -n "$SRV_SSH$HOSTS" ] || ! command -v xcrun > /dev/null; }; then
  echo "PROFILE_S needs macOS's xcrun and the Servers on this host, not HOSTS" >&2
  exit 2
fi
if [ -n "$SRV_SSH" ] || { [ -n "$HOSTS" ] && [ "$SSH" != local ]; }; then
  for v in SRV_DIR SRV_BIN SRV_SCRIPT; do
    [ -n "${!v:-}" ] || { echo "SRV_SSH or HOSTS needs $v, as the Servers' hosts see it" >&2; exit 2; }
  done
fi
SRV_HOST=${SRV_HOST:-127.0.0.1}              # the Servers' host as this one reaches its APIs
SRV_DIR=${SRV_DIR:-$OUT/work}                # on the Servers' hosts: configs, logs, data (removed at stop)
SRV_BIN=${SRV_BIN:-$REL/thoth-server}
SRV_SCRIPT=${SRV_SCRIPT:-$HERE/srv.sh}
truth=gt-ip-k10-$DOCS.ibin
[ $((DOCS % 1000000)) -ne 0 ] || truth=gt-ip-k10-$((DOCS / 1000000))M.ibin
# thoth-bench takes an exact pass up to 100,000 documents, and a truth file above.
[ "$DOCS" -le 100000 ] || [ -f "$SET/$truth" ] || { echo "$SET has no $truth: no recall at $DOCS documents" >&2; exit 2; }

if [ -n "$HOSTS" ]; then
  [ -z "$SRV_SSH" ] || { echo "HOSTS reaches each host itself: no SRV_SSH" >&2; exit 2; }
  read -r -a HOST <<< "$HOSTS"
  N=${#HOST[@]} ADDR=() CORESET=() URL=()
  if [ -n "$ADDRS" ]; then read -r -a ADDR <<< "$ADDRS"; else for h in "${HOST[@]}"; do ADDR+=("${h#*@}"); done; fi
  if [ -n "$NODE_CORES" ]; then read -r -a CORESET <<< "$NODE_CORES"; else for h in "${HOST[@]}"; do CORESET+=(-); done; fi
  [ "$N" -ge 2 ] && [ ${#ADDR[@]} -eq "$N" ] && [ ${#CORESET[@]} -eq "$N" ] \
    || { echo "HOSTS needs 2 entries or more, and ADDRS and NODE_CORES one per entry" >&2; exit 2; }
  for i in "${!HOST[@]}"; do URL+=("http://${ADDR[i]}:$((PORT + 10 * i))"); done
else
  N=$(echo $SPREAD_CORES | wc -w | tr -d ' ')
fi
DIMS=$(od -An -tu4 -j4 -N4 "$SET/base.fbin" | tr -d ' ')
BIND=0.0.0.0
case $SRV_HOST in 127.0.0.1 | localhost) BIND=127.0.0.1 ;; esac
FIRST_RATE=${RATES%% *}
W= STARTED= T0=$SECONDS

srv() {
  if [ -n "$SRV_SSH" ]; then
    ssh -o BatchMode=yes "$SRV_SSH" "SEARCH_TURNS=$SEARCH_TURNS $SRV_SCRIPT $W $*"
  else
    SEARCH_TURNS=$SEARCH_TURNS "$SRV_SCRIPT" "$W" "$@"
  fi
}
# HOSTS mode: command string $2 on Node $1's host (0 is Node 1), stdin passed on.
on() {
  if [ "$SSH" = local ]; then
    bash -c "$2"
  else
    $SSH "${HOST[$1]}" "$2"
  fi
}
# HOSTS mode: srv.sh on Node $1's host, over the Node's own work dir.
srvn() {
  local i=$1
  shift
  on "$i" "$SRV_SCRIPT $SRV_DIR/n$((i + 1)) $*" < /dev/null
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
# The seconds of phase $1 since the one before, in times.txt.
mark() {
  echo "$1 $((SECONDS - T0))" >> "$OUT/times.txt"
  T0=$SECONDS
}
now() {
  local t
  t=$(date +%s.%N)
  case $t in *N) perl -MTime::HiRes=time -e 'printf "%.3f\n", time' ;; *) echo "$t" ;; esac  # macOS date
}
child=
cleanup() {
  [ -z "$child" ] || kill "$child" 2> /dev/null || true
  [ -z "$W" ] || srv stop > /dev/null 2>&1 || true
  local i
  for i in $STARTED; do srvn "$i" stop > /dev/null 2>&1 || true; done
}
# One line: epoch seconds, then each Node's CPU seconds (utime + stime).
cpu_now() {
  [ -n "$HOSTS" ] || { srv cpu; return; }
  local i c line
  line=$(now)
  for i in "${!HOST[@]}"; do srvn "$i" cpu > "$OUT/.cpu$i" & done
  wait
  for i in "${!HOST[@]}"; do
    c=$(awk '{ print $2 }' "$OUT/.cpu$i")
    line="$line ${c:-nan}"
  done
  echo "$line"
}
# Label $1, epoch seconds and the client's CPU seconds: the host's busy time on Linux, else this
# shell's children's (`times`, so never in a subshell).
client_cpu() {
  local t
  t=$(now)
  if [ -r /proc/stat ]; then
    awk -v l="$1" -v t="$t" -v hz="$(getconf CLK_TCK)" \
      '$1 == "cpu" { printf "%s %s %.2f\n", l, t, ($2 + $3 + $4 + $7 + $8) / hz }' /proc/stat
  else
    times > "$OUT/.times"
    awk -v l="$1" -v t="$t" 'NR == 2 { for (i = 1; i <= 2; i++) { split($i, a, /[ms]/); s += a[1] * 60 + a[2] }
      printf "%s %s %.2f\n", l, t, s }' "$OUT/.times"
  fi
}
# 10 s of the Servers' CPU, kept in $1/cpu.txt as $2-start and $2-end; $busy: the cores they used.
idle() {
  local a b
  a=$(cpu_now)
  sleep 10
  b=$(cpu_now)
  printf '%s-start %s\n%s-end %s\n' "$2" "$a" "$2" "$b" >> "$1/cpu.txt"
  busy=$(awk -v a="$a" -v b="$b" 'BEGIN { n = split(a, x); split(b, y)
    for (i = 2; i <= n; i++) s += y[i] - x[i]; printf "%.3f", s / (y[1] - x[1]) }')
}
# Waits until the Servers' CPU settles under SETTLE_CORES, for the measurement in $1.
settle() {
  log "${1##*/}: waiting for the Servers' CPU to settle under $SETTLE_CORES cores"
  local start=$SECONDS
  while :; do
    idle "$1" idle
    awk -v b="$busy" -v m="$SETTLE_CORES" 'BEGIN { exit !(b < m) }' && break
    [ $((SECONDS - start)) -lt "$SETTLE_MAX" ] || { log "${1##*/}: not settled after $SETTLE_MAX s: $busy cores"; break; }
  done
  log "${1##*/}: idle at $busy cores"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# thoth-bench api through $3 into $1/$2.json: ingest `docs` rows and wait until searchable, or
# with $4 true the Collection exists; then recall@10.
api_run() {
  cat > "$1/$2.yaml" <<EOF
dataset_dir: $SET
docs: $DOCS
dims: $DIMS
shards: $N
existing: $4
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
  url: $3
  key_file: $OUT/management.keys
  tenant: default
EOF
  pin "$REL/thoth-bench" --config "$REPO/thoth-bench/config/default.yaml" --workload api \
    --workload-config "$1/$2.yaml" --report "$1/$2.json" 2> "$1/$2.log" \
    || { log "${1##*/}: thoth-bench failed:"; tail -5 "$1/$2.log" >&2; exit 1; }
}

# One timed run into $1/$6.json: kind $3 at $4 searches a second for $5, through the URLs $2;
# the Nodes' and the client's CPU before and after. search-load's status.
load() {
  local status=0
  echo "$6-start $(cpu_now)" >> "$1/cpu.txt"
  client_cpu "$6-start" >> "$1/client.txt"
  pin "$REL/search-load" --url "$2" --key-file "$OUT/management.keys" --set "$SET" --mode "$3" \
    --users "$4" --duration "$5" --json "$1/$6.json" > "$1/$6.txt" 2>&1 || status=$?
  echo "$6-end $(cpu_now)" >> "$1/cpu.txt"
  client_cpu "$6-end" >> "$1/client.txt"
  return "$status"
}

# The measurement in $1, its searches sent to the URLs $2 in turn: per kind a warmup, the rates,
# the sweep (and the profile); then 10 s idle.
measure() {
  local D=$1 urls=$2 name=${1##*/} mode rate why
  for mode in $MODES; do
    log "$name: $mode, warmup $WARMUP at $FIRST_RATE/s"
    pin "$REL/search-load" --url "$urls" --key-file "$OUT/management.keys" --set "$SET" \
      --mode "$mode" --users "$FIRST_RATE" --duration "$WARMUP" --json "$D/warmup-$mode.json" \
      > "$D/warmup-$mode.txt" 2>&1 \
      || log "$name: $mode warmup failed, going on (yyyx.67): $(tail -1 "$D/warmup-$mode.txt")"
    for rate in $RATES; do
      log "$name: $mode at $rate/s for $DURATION"
      load "$D" "$urls" "$mode" "$rate" "$DURATION" "$mode-$rate" \
        || { log "$name: $mode at $rate/s failed: $(tail -1 "$D/$mode-$rate.txt")"; exit 1; }
    done
    # Up by SWEEP_STEP until a run breaks, then halving the gap between the last rate that held
    # (at first the last of RATES) and the lowest that broke, while it is over SWEEP_BISECT of
    # the rate held: the bar compares the two setups' saturation finer than a step.
    rate=$SWEEP_FROM held=${RATES##* } broke=
    while [ "$SWEEP_P99_MS" != 0 ] && [ "$rate" -le "$SWEEP_MAX" ]; do
      log "$name: $mode sweep at $rate/s for $SWEEP_DURATION"
      if ! load "$D" "$urls" "$mode" "$rate" "$SWEEP_DURATION" "sweep-$mode-$rate"; then
        why="search-load failed: $(tail -1 "$D/sweep-$mode-$rate.txt")"
      elif why=$(python3 -I "$HERE/summarize.py" --holds "$D/sweep-$mode-$rate.json" "$rate" "$SWEEP_P99_MS"); then
        why=
      else
        why=${why:-summarize.py --holds failed}
      fi
      if [ -n "$why" ]; then
        log "$name: $mode sweep broke at $rate/s: $why"
        broke=$rate
      else
        held=$rate
      fi
      if [ -z "$broke" ]; then
        rate=$(awk -v r="$rate" -v s="$SWEEP_STEP" 'BEGIN { n = int(r * s + 0.5); print (n > r ? n : r + 1) }')
      else
        rate=$(awk -v h="$held" -v b="$broke" -v f="$SWEEP_BISECT" \
          'BEGIN { print (f == 0 || b - h <= 1 || b - h <= f * h) ? 0 : int((h + b) / 2) }')
        [ "$rate" != 0 ] || break
      fi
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
      rm -rf "${D:?}/$mode.trace"
    fi
  done
  idle "$D" idle-after
  log "$name: idle at $busy cores after the searches"
}

cat > "$OUT/params.env" <<EOF
DOCS=$DOCS
DIMS=$DIMS
SET=$SET
COMMIT=$(git -C "$REPO" rev-parse --short HEAD 2> /dev/null || echo unknown)
LOAD_CORES=$LOAD_CORES
RATES=$RATES
MODES=$MODES
DURATION=$DURATION
MEM_SCALE=$MEM_SCALE
IN_FLIGHT=$IN_FLIGHT
SEARCH_TURNS=$SEARCH_TURNS
SRV_SSH=$SRV_SSH
SRV_HOST=$SRV_HOST
PROFILE_S=$PROFILE_S
SWEEP_P99_MS=$SWEEP_P99_MS
SWEEP_FROM=$SWEEP_FROM
SWEEP_STEP=$SWEEP_STEP
SWEEP_BISECT=$SWEEP_BISECT
SWEEP_DURATION=$SWEEP_DURATION
CLIENT_CORES=$(getconf _NPROCESSORS_ONLN)
CLIENT_CPU=$([ -r /proc/stat ] && echo host || echo processes)
EOF

# One-host mode: setup name, read-cache multiple, core sets...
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
  log "$name: ingest of $DOCS documents and recall, through Node 1"
  api_run "$D" api "http://$SRV_HOST:${ports[0]}" false
  srv placement > "$D/placement.json"
  settle "$D"
  local urls=
  for p in "${ports[@]}"; do urls=$urls,http://$SRV_HOST:$p; done
  measure "$D" "${urls#,}"
  srv stop
  W=
  log "$name: stopped"
}

# HOSTS mode: the RTTs, in ms (min avg max), from the client to each Node and between Nodes.
rtts() {
  local i j
  rtt() { awk -F' = ' '/min\/avg\/max/ { split($2, a, "/"); printf "%s %s %s", a[1], a[2], a[3]; f = 1 }
    END { if (!f) printf "- - -" }'; }
  for i in "${!HOST[@]}"; do
    echo "client node$((i + 1)) $(ping -c 20 -i 0.2 -q "${ADDR[i]}" 2> /dev/null | rtt)"
  done
  for i in "${!HOST[@]}"; do
    for j in "${!HOST[@]}"; do
      [ "$j" -gt "$i" ] || continue
      echo "node$((i + 1)) node$((j + 1)) $(on "$i" "ping -c 20 -i 0.2 -q ${ADDR[j]}" < /dev/null 2> /dev/null | rtt)"
    done
  done
}

# HOSTS mode: metric $1 summed over the Nodes $2... (a series not yet made counts 0), `unread`
# if a Node does not answer.
metric() {
  local name=$1 i v s=0
  shift
  for i in "$@"; do
    v=$(srvn "$i" metrics) || { echo unread; return; }
    s=$((s + $(echo "$v" | awk -v n="$name" '$1 == n || index($1, n "{") == 1 { s += $2 } END { printf "%.0f", s }')))
  done
  echo "$s"
}

# HOSTS mode: waits until the Nodes $2... have built the measurement $1's Segments, indexes and
# Codebook: a vector probe scanning no Segment exactly (each has lists of a Codebook the Catalog
# lists), then no stale Segment index (a retrain's rebuilds done), then the CPU settled; the
# seconds of each in $1/built.txt. Past BUILT_MAX, noted and gone on.
built() {
  local D=$1 start=$SECONDS t before after urls= i
  shift
  for i in "$@"; do urls=$urls,${URL[i]}; done
  log "${D##*/}: waiting until a vector search scans no Segment exactly (the Codebook's lists)"
  t=$SECONDS
  while :; do
    before=$(metric thoth_vector_exact_scans_total "$@")
    pin "$REL/search-load" --url "${urls#,}" --key-file "$OUT/management.keys" --set "$SET" \
      --mode vector --users 4 --duration 3s > "$D/probe.txt" 2>&1 || true
    after=$(metric thoth_vector_exact_scans_total "$@")
    [ "$before" != "$after" ] || [ "$before" = unread ] || break
    [ $((SECONDS - start)) -lt "$BUILT_MAX" ] || { log "${D##*/}: exact scans after $BUILT_MAX s, going on"; break; }
    sleep 10
  done
  echo "codebook_s $((SECONDS - t))" >> "$D/built.txt"
  log "${D##*/}: waiting until no Segment index is stale"
  t=$SECONDS
  until [ "$(metric thoth_stale_segment_indexes "$@")" = 0 ]; do
    [ $((SECONDS - start)) -lt "$BUILT_MAX" ] || { log "${D##*/}: indexes stale after $BUILT_MAX s, going on"; break; }
    sleep 5
  done
  echo "stale_indexes_s $((SECONDS - t))" >> "$D/built.txt"
  t=$SECONDS
  settle "$D"
  echo "settle_s $((SECONDS - t)) $busy" >> "$D/built.txt"
}

# HOSTS mode: whether Node 1's placement lists Shard $1 moved to Node id $2 and done.
moved() {
  srvn 0 placement | python3 -I -c 'import json, sys
s = next(s for c in json.load(sys.stdin)["collections"] if c["name"] == "bench" for s in c["shards"]
         if s["shard_id"] == int(sys.argv[1]))
d = sys.argv[2]
sys.exit(not (s["moving"] is None and s["placement"] == [d] and s["in_sync"] == [d] and s["primary_replica"] == d))' "$1" "$2"
}

run_hosts() {
  local i one=$OUT/one spread=$OUT/spread mkey ckey coll t secs status urls= sets=() pinned=
  local shards ids
  mkdir -p "$one" "$spread"
  log "$N hosts: checks, identity and RTTs"
  {
    echo "== client"; uname -a; getconf _NPROCESSORS_ONLN
    for i in "${!HOST[@]}"; do
      echo "== node$((i + 1))"
      on "$i" "uname -a; getconf _NPROCESSORS_ONLN; grep -m1 'model name' /proc/cpuinfo; grep MemTotal /proc/meminfo; df -k $SRV_DIR 2> /dev/null || df -k ~" < /dev/null 2>&1 || true
    done
  } > "$OUT/identity.txt"
  for i in "${!HOST[@]}"; do
    on "$i" "test -x $SRV_BIN && test -x $SRV_SCRIPT" < /dev/null \
      || { log "node$((i + 1)) (${HOST[i]}): no $SRV_BIN or $SRV_SCRIPT"; exit 2; }
    [ -z "$(srvn "$i" pids)" ] \
      || { log "node$((i + 1)): a Server of an earlier run still runs in $SRV_DIR/n$((i + 1)): stop it with srv.sh"; exit 2; }
    # Each Node's cores: its set, or its host's; pinned where it has a set and taskset.
    if [ "${CORESET[i]}" = - ]; then
      sets+=("0-$(($(on "$i" "getconf _NPROCESSORS_ONLN" < /dev/null) - 1))") pinned="$pinned no"
    else
      sets+=("${CORESET[i]}") pinned="$pinned $(on "$i" "command -v taskset > /dev/null && echo yes || echo no" < /dev/null)"
    fi
  done
  rtts > "$OUT/rtt.txt"
  printf 'ONE_CORES=%s\nSPREAD_CORES=%s\nPINNED=%s\n' "${sets[0]}" "${sets[*]}" "${pinned# }" >> "$OUT/params.env"
  mark checks

  mkey=$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')
  ckey=$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')
  (umask 077; printf '%s\n' "$mkey" > "$OUT/management.keys")
  for i in "${!HOST[@]}"; do
    log "node$((i + 1)): starting on ${HOST[i]}, ${URL[i]}, cores ${CORESET[i]}"
    STARTED="$STARTED $i"
    on "$i" "SEARCH_TURNS=$SEARCH_TURNS $SRV_SCRIPT $SRV_DIR/n$((i + 1)) node $((i + 1)) $SRV_BIN ${ADDR[i]} $((PORT + 10 * i)) $MEM_SCALE $IN_FLIGHT ${MOVE_BPS:--} ${CORESET[i]}" \
      <<< "$mkey $ckey" > /dev/null || { log "node$((i + 1)): did not start"; exit 1; }
  done
  mark start

  log "one: ingest of $DOCS documents into $N Shards through node1, alone"
  api_run "$one" ingest "${URL[0]}" false
  mark ingest
  built "$one" 0
  mark built-one
  log "one: recall through node1"
  api_run "$one" api "${URL[0]}" true
  srvn 0 placement > "$one/placement.json"
  mark recall-one
  measure "$one" "${URL[0]}"
  mark measure-one

  for i in "${!HOST[@]}"; do
    [ "$i" -gt 0 ] || continue
    log "node$((i + 1)): joining node1's cluster"
    srvn "$i" join "${ADDR[0]}:$((PORT + 2))" > "$OUT/join-$((i + 1)).json" \
      || { log "node$((i + 1)): join failed"; exit 1; }
  done
  for _ in $(seq 60); do
    srvn 0 nodes > "$OUT/nodes.json"
    [ "$(grep -o '"cluster"' "$OUT/nodes.json" | wc -l)" -lt "$N" ] || break
    sleep 1
  done
  ids=$(python3 -I -c 'import json, sys
nodes = {n["cluster"]: n["id"] for n in json.load(open(sys.argv[1]))["nodes"]}
print(" ".join(nodes[a] for a in sys.argv[2:]))' "$OUT/nodes.json" \
    $(for i in "${!HOST[@]}"; do echo "${ADDR[i]}:$((PORT + 10 * i + 2))"; done)) \
    || { log "node1 does not list the $N Nodes: $(cat "$OUT/nodes.json")"; exit 1; }
  read -r -a ids <<< "$ids"
  read -r coll shards <<< "$(python3 -I -c 'import json, sys
c = next(c for c in json.load(open(sys.argv[1]))["collections"] if c["name"] == "bench")
print(c["id"], *[s["shard_id"] for s in c["shards"]])' "$one/placement.json")"
  read -r -a shards <<< "$shards"
  mark join

  printf 'shard\tnode\tseconds\tkib\n' > "$OUT/moves.tsv"
  for i in "${!HOST[@]}"; do
    [ "$i" -gt 0 ] || continue
    log "spread: Move of Shard ${shards[i]} to node$((i + 1))"
    t=$(now) status=1
    for _ in 1 2 3 4 5; do  # a 503 may leave it started: the same call answers a Move under way
      srvn 0 move "$coll" "${shards[i]}" "${ids[i]}" > "$OUT/move-$((i + 1)).json" 2>&1 && { status=0; break; }
      sleep 2
    done
    [ "$status" = 0 ] || { log "spread: the Move was refused: $(cat "$OUT/move-$((i + 1)).json")"; exit 1; }
    until moved "${shards[i]}" "${ids[i]}"; do
      [ "$(awk -v a="$t" -v b="$(now)" 'BEGIN { print int(b - a) }')" -lt "$MOVE_MAX" ] \
        || { log "spread: the Move of Shard ${shards[i]} not done after $MOVE_MAX s"; exit 1; }
      sleep 1
    done
    secs=$(awk -v a="$t" -v b="$(now)" 'BEGIN { printf "%.1f", b - a }')
    printf '%s\t%s\t%s\t%s\n' "${shards[i]}" "$((i + 1))" "$secs" "$(srvn "$i" size)" >> "$OUT/moves.tsv"
    log "spread: Shard ${shards[i]} on node$((i + 1)) after $secs s"
  done
  mark moves
  built "$spread" "${!HOST[@]}"
  mark built-spread
  log "spread: recall through node1"
  api_run "$spread" api "${URL[0]}" true
  srvn 0 placement > "$spread/placement.json"
  mark recall-spread
  for i in "${!HOST[@]}"; do urls=$urls,${URL[i]}; done
  measure "$spread" "${urls#,}"
  mark measure-spread
  for i in $STARTED; do srvn "$i" stop; done
  STARTED=
  log "stopped"
}

if [ -n "$HOSTS" ]; then
  printf 'HOSTS=%s\nADDRS=%s\nMOVE_BPS=%s\n' "${HOST[*]}" "${ADDR[*]}" "$MOVE_BPS" >> "$OUT/params.env"
  run_hosts
else
  printf 'ONE_CORES=%s\nSPREAD_CORES=%s\nTASKSET=%s\n' "$ONE_CORES" "$SPREAD_CORES" \
    "$(command -v taskset > /dev/null && echo yes || echo no)" >> "$OUT/params.env"
  run_setup one $((MEM_SCALE * N)) $ONE_CORES
  run_setup spread "$MEM_SCALE" $SPREAD_CORES
fi
rm -f "${OUT:?}"/.cpu* "${OUT:?}/.times"
python3 -I "$HERE/summarize.py" "$OUT" | tee "$OUT/summary.md"

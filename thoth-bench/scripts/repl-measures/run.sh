#!/usr/bin/env bash
# thoth-ng-5eyq.15: the measurements of the replication prototype against a Collection of one
# copy, one step at a time; the runbook is in docs/performance/replication-measures.md. bash 3.2
# and 5. Each step writes R/<step>[-<config>]/: cmd.txt (every command it ran, in order),
# meta.txt (commit, uname, the parameters), events.jsonl, samples.jsonl (sampler.py), op-load
# summaries (*.json) and timelines (tl-*.jsonl), and analyze.py's results (an-*.json).
#
#   run.sh meta                 the host: commit, uname -a, lscpu (Linux), free, df, rustc
#   run.sh fill one|repl        starts configuration (a) one Node, or (b) 4 Nodes, and creates and
#                               fills the Collection `bench` with the api workload (ingest
#                               throughput and recall); the Nodes keep running for the steps after
#   run.sh writes               acknowledgement latency and throughput, serial and concurrent, and
#                               storage bytes written per ingested byte
#   run.sh gets                 exact-get latency and throughput; CPU per get at a fixed rate
#   run.sh fresh                writes and searches together: Confirmation age, Visibility lag,
#                               probe latency, refused and flagged searches under normal load
#   run.sh f1 | f2 | f3         (repl) the Primary Replica's Node killed; 2 of 3 Data Replica Nodes
#                               killed past the Freshness bound, then back; the Primary Replica's
#                               Node stopped by SIGSTOP (a hung Node), then SIGCONT
#   run.sh f4                   (repl) a Data Replica's Node down for OUTAGE seconds under writes
#   run.sh f5 | f5i             (repl) a Data Replica back past the Replication WAL's retention,
#                               by a Shard snapshot; f5i kills it while the install stages
#   run.sh stop | clean         stops the Nodes of `fill` (data kept) | and deletes their data
#   run.sh idle one|repl N [HB] [PROBE]
#                               idle cost of N Shards a Node (0: no Collection), its own Nodes,
#                               the heartbeat HB (1s) and probe interval PROBE (HB), then deleted
#   run.sh hb HB                (repl) failover times at heartbeat HB: 3 kills of the Primary
#                               Replica's Node, on a small Collection, its own Nodes
#   run.sh all-one | all-repl | all-idle | all-hb   the steps of the runbook, in order
#
# Env: SET (dataset dir: base.fbin, queries.fbin, corpus.jsonl, queries.jsonl, its ground truth),
# R (results, ./results), W (the Nodes' data, $HOME/repl-work), DOCS (1000000), SHARDS (1),
# FILL_BATCH (100), SEARCH_REPLICAS (4: a Search-only Replica beside the 3 Data Replicas; 3:
# none), DUR (seconds a load run, 60), IDLE (seconds an idle window, 120), SETTLE (seconds
# before it, 60), OUTAGE (f4, 30), ENTRIES (f5 writes while a Replica is down, 15000: past the
# retention of 1,000 + 10,000 entries), SHARD_COUNTS ("0 1 100 500", all-idle), HB_COUNTS ("100
# 500": its counts at a 2 s and 5 s heartbeat, the last also at a 5 s probe interval),
# MIN_FREE_GB (8),
# PORT (18080), BIN (thoth-server), BENCH (the thoth-bench binaries' dir), THOTH_LOG (passed on).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
C=$here/cluster.sh
A="python3 -I $here/analyze.py"
: "${SET:?SET: the dataset directory}"
R=${R:-$PWD/results}
W=${W:-$HOME/repl-work}
DOCS=${DOCS:-1000000} SHARDS=${SHARDS:-1} FILL_BATCH=${FILL_BATCH:-100}
SEARCH_REPLICAS=${SEARCH_REPLICAS:-4}
DUR=${DUR:-60} IDLE=${IDLE:-120} SETTLE=${SETTLE:-60} OUTAGE=${OUTAGE:-30} ENTRIES=${ENTRIES:-15000}
SHARD_COUNTS=${SHARD_COUNTS:-0 1 100 500} HB_COUNTS=${HB_COUNTS:-100 500} MIN_FREE_GB=${MIN_FREE_GB:-8}
export PORT=${PORT:-18080}
export BIN=${BIN:-$repo/target/release/thoth-server}
BENCH=${BENCH:-$repo/target/release}
DIMS=$(python3 -I -c "import struct, sys; print(struct.unpack('<II', open(sys.argv[1], 'rb').read(8))[1])" "$SET/base.fbin")
export DIMS
mkdir -p "$R"
R=$(cd "$R" && pwd)
LOADS="" SAMPLER=""

now() { python3 -I -c 'import time; print("%.3f" % time.time())'; }
# Starts step $1: its directory D, its meta.txt and the command line in cmd.txt. An earlier run's
# directory is kept, renamed with its time: timelines and events append, so a rerun would mix in.
step() {
  D=$R/$1
  [ ! -e "$D" ] || mv "$D" "$D.$(date -r "$D/meta.txt" +%Y%m%dT%H%M%S 2> /dev/null || date +%Y%m%dT%H%M%S)"
  mkdir -p "$D"
  {
    echo "date: $(date -u +%FT%TZ)"
    echo "commit: $(git -C "$repo" rev-parse HEAD 2> /dev/null || echo unknown)"
    echo "uname: $(uname -a)"
    echo "SET=$SET DOCS=$DOCS SHARDS=$SHARDS FILL_BATCH=$FILL_BATCH SEARCH_REPLICAS=$SEARCH_REPLICAS DUR=$DUR"
    echo "IDLE=$IDLE SETTLE=$SETTLE OUTAGE=$OUTAGE ENTRIES=$ENTRIES DIMS=$DIMS W=$W PORT=$PORT THOTH_LOG=${THOTH_LOG:-}"
    echo "lscpu, free, df: $R/meta/host.txt"
  } > "$D/meta.txt"
  echo "# $(date -u +%FT%TZ) run.sh $*" >> "$D/cmd.txt"
  echo "== $1"
}
# Runs a command, logged in cmd.txt first.
x() {
  printf '%q ' "$@" >> "$D/cmd.txt"
  echo >> "$D/cmd.txt"
  "$@"
}
# Records an event at its time: after the action it names returns (a kill: once the Node is gone).
event() {
  printf '{"t":%s,"e":"%s"}\n' "$(now)" "$*" >> "$D/events.jsonl"
  echo "$(date +%T) $*"
}
free_gb() { df -Pk "$1" | awk 'NR == 2 { print int($4 / 1048576) }'; }
guard() {
  mkdir -p "$W"
  local f
  f=$(free_gb "$W")
  [ "$f" -ge "$MIN_FREE_GB" ] || { echo "only $f GB free under $W, below MIN_FREE_GB=$MIN_FREE_GB: stopping" >&2; exit 1; }
}
sampler_start() {
  python3 -I "$here/sampler.py" "$1" "$D/samples.jsonl" "${@:2}" &
  SAMPLER=$!
}
sampler_stop() {
  [ -z "$SAMPLER" ] || { kill -TERM "$SAMPLER"; wait "$SAMPLER" || true; }
  SAMPLER=""
}
cleanup() {
  [ -z "$LOADS" ] || { touch "${D:?}/stop"; wait $LOADS 2> /dev/null || true; }
  sampler_stop
}
trap cleanup EXIT

config() { cat "$W/config" 2> /dev/null || { echo "no Nodes: run.sh fill one|repl first" >&2; exit 1; }; }
key() { "$C" "$W" key; }
urls() { "$C" "$W" url "$@"; }
role() { "$C" "$W" roles bench | awk -v r="$1" '$3 == r { print $1 }'; }
# The last 8 hex digits of Node $1's id, as op-load's timelines name the Replica that answered.
rid() { "$C" "$W" roles bench | awk -v i="$1" '$1 == i { print substr($2, length($2) - 7) }'; }
# Each running Node but those named, for clients that must not send to a Node about to fail.
others() {
  local out="" i
  for i in $("$C" "$W" pids | awk '{ print $1 }'); do
    case " $* " in *" $i "*) ;; *) out="$out $i" ;; esac
  done
  echo $out
}
gauge() { curl -s --max-time 2 "$("$C" "$W" admin "$1")/metrics" | awk -v g="$2" '$1 == g { print $2 + 0 }'; }
applied() { gauge "$1" thoth_replication_applied_entries; }
# Waits up to $1 seconds until the command $2... succeeds; fails after.
until_ok() {
  local within=$1
  shift
  local start
  start=$(date +%s)
  until "$@"; do
    [ $(($(date +%s) - start)) -lt "$within" ] || { echo "not within $within s: $*" >&2; return 1; }
    sleep 0.5
  done
}

op() { # op NAME ARGS...: op-load, its summary in NAME.json, its timeline in tl-NAME.jsonl
  local name=$1
  shift
  x "$BENCH/op-load" --key-file "$(key)" --set "$SET" --collection bench --json "$D/$name.json" \
    --timeline "$D/tl-$name.jsonl" "$@" > "$D/$name.out" 2>&1 || { echo "op-load $name failed: $(tail -3 "$D/$name.out")" >&2; return 1; }
}
# Paced writes, gets and searches (fresh only, and allowed stale) to the Nodes $1 (URLs) in the
# background, until load_stop: what a failure scenario's clients do. $2: writes a second.
load_start() {
  rm -f "$D/stop"
  local rate=${2:-20} spec name kind
  for spec in "write:--rate $rate --batch-docs 1" "get:--rate 20 --docs $DOCS" \
    "search:--rate 10 --mode hybrid" "search-stale:--rate 10 --mode hybrid --allow-stale"; do
    name=${spec%%:*} kind=${name%-stale}
    # shellcheck disable=SC2086
    op "$name" --url "$1" --kind "$kind" ${spec#*:} --max-in-flight 4096 --duration 7200s \
      --stop-file "$D/stop" &
    LOADS="$LOADS $!"
  done
}
load_stop() {
  touch "$D/stop"
  # shellcheck disable=SC2086
  wait $LOADS || true
  LOADS=""
}
analyze_failure() { # the resume times, and the searches' freshness, by event
  local replica=${1:-}
  $A resume "$D/events.jsonl" "$D"/tl-*.jsonl ${replica:+--replica "$replica"} > "$D/an-resume.json"
  $A freshness "$D/tl-search.jsonl" "$D/tl-write.jsonl" --events "$D/events.jsonl" > "$D/an-freshness.json"
  $A freshness "$D/tl-search-stale.jsonl" "$D/tl-write.jsonl" --events "$D/events.jsonl" > "$D/an-freshness-stale.json"
}

fill() {
  local cfg=$1 n=1 dr=1
  [ "$cfg" = repl ] && n=4 dr=3
  step "fill-$cfg"
  guard
  x "$C" "$W" start "$n"
  echo "$cfg" > "$W/config"
  local sr=""
  [ "$cfg" = repl ] && sr="search_replicas: $SEARCH_REPLICAS"
  cat > "$D/api.yaml" << EOF
dataset_dir: $SET
docs: $DOCS
dims: $DIMS
shards: $SHARDS
batch_docs: $FILL_BATCH
data_replicas: $dr
$sr
ingest:
  closed: { clients: 8, docs: $DOCS }
  open: { rate: 0, duration: 0s, max_in_flight: 0 }
search:
  mix: { text: 1, vector: 1, hybrid: 1, filtered: 1 }
  closed: { clients: 8, duration: 0s }
  open: { rate: 0, duration: 0s, max_in_flight: 0 }
server:
  url: $(urls 1)
  key_file: $(key)
EOF
  sampler_start "$W" --interval 5 --du
  event "fill start"
  x "$BENCH/thoth-bench" --config "$repo/thoth-bench/config/default.yaml" --workload api \
    --workload-config "$D/api.yaml" --report "$D/api.json" 2>&1 | tee "$D/api.out"
  event "fill end"
  sleep 10
  sampler_stop
  $A cpu "$D/samples.jsonl" --from "$(head -1 "$D/events.jsonl" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["t"])')" \
    --to "$(now)" > "$D/an-cpu.json"
  $A peak "$D/samples.jsonl" > "$D/an-peak.json"
  du -sk "$W"/node*/data > "$D/du.txt"
  [ "$cfg" = one ] || x "$C" "$W" roles bench > "$D/roles.txt"
}

writes() {
  local cfg
  cfg=$(config)
  step "writes-$cfg"
  guard
  local all p
  all=$(urls all)
  sampler_start "$W" --interval 1 --metrics-every 5
  # name batch users requests [urls]
  set -- "b1-u1 1 1 20000" "b1-u8 1 8 50000" "b1-u64 1 64 50000" "b100-u1 100 1 500" "b100-u16 100 16 1000"
  if [ "$cfg" = repl ]; then
    p=$(role primary)
    set -- "$@" "b1-u1-primary 1 1 20000 $(urls "$p")"
  fi
  local spec name batch users requests url t0 bytes
  for spec in "$@"; do
    # shellcheck disable=SC2086
    set -- $spec
    name=write-$1 batch=$2 users=$3 requests=$4 url=${5:-$all}
    t0=$(now)
    event "start $name"
    op "$name" --url "$url" --kind write --batch-docs "$batch" --users "$users" \
      --requests "$requests" --duration "${DUR}s"
    event "end $name"
    sleep 5  # the storage writes the run caused, flushed meanwhile, counted with it
    bytes=$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["body_bytes"])' "$D/$name.json")
    $A amp "$D/samples.jsonl" --from "$t0" --to "$(now)" --bytes "$bytes" > "$D/an-amp-$name.json"
  done
  sampler_stop
}

gets() {
  local cfg
  cfg=$(config)
  step "gets-$cfg"
  local all t0
  all=$(urls all)
  sampler_start "$W" --interval 1 --metrics-every 0
  sleep 2
  t0=$(now)
  event "idle"
  sleep 20
  $A cpu "$D/samples.jsonl" --from "$t0" --to "$(now)" > "$D/an-cpu-idle.json"
  for users in 1 64; do
    event "start get-u$users"
    op "get-u$users" --url "$all" --kind get --docs "$DOCS" --users "$users" --duration "${DUR}s"
    event "end get-u$users"
  done
  # A fixed rate, for the CPU each get costs above idle: on (b) its Read barrier's, against a
  # Collection of one copy's get.
  t0=$(now)
  event "start get-r500"
  op get-r500 --url "$all" --kind get --docs "$DOCS" --rate 500 --duration "${DUR}s"
  event "end get-r500"
  $A cpu "$D/samples.jsonl" --from "$t0" --to "$(now)" > "$D/an-cpu-get-r500.json"
  if [ "$cfg" = repl ]; then
    local p
    p=$(role primary)
    event "start get-u1-primary"
    op get-u1-primary --url "$(urls "$p")" --kind get --docs "$DOCS" --users 1 --duration "${DUR}s"
    event "end get-u1-primary"
  fi
  sampler_stop
}

fresh() {
  local cfg
  cfg=$(config)
  step "fresh-$cfg"
  sampler_start "$W" --interval 1 --metrics-every 1
  event "normal load"
  load_start "$(urls all)" 50
  sleep "$((DUR * 2))"
  load_stop
  event "end"
  sampler_stop
  analyze_failure
  $A probe "$D/samples.jsonl" > "$D/an-probe.json"
}

need_repl() { [ "$(config)" = repl ] || { echo "$1 runs on configuration (b): run.sh fill repl" >&2; exit 1; }; }

f1() {
  need_repl f1
  step f1-primary-killed
  local p
  p=$(role primary)
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 1 --metrics-every 1
  load_start "$(urls $(others "$p"))"
  sleep 20
  x "$C" "$W" kill "$p"
  event "kill $p (the Primary Replica's Node)"
  sleep 40
  event "restart $p"
  x "$C" "$W" restart "$p"
  event "ready $p"
  sleep 30
  load_stop
  sampler_stop
  x "$C" "$W" roles bench >> "$D/roles.txt"
  analyze_failure
}

f2() {
  need_repl f2
  step f2-majority-lost
  local p d keep
  p=$(role primary)
  d=$(role data | head -1)
  keep=$(others "$p" "$d")
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 1 --metrics-every 1
  load_start "$(urls $keep)"
  sleep 20
  x "$C" "$W" kill "$p"
  x "$C" "$W" kill "$d"
  event "kill $p and $d (2 of 3 Data Replicas)"
  sleep 60  # past the Freshness bound (30 s), so the Replicas left hold no fresh Confirmation
  event "restart $p and $d"
  x "$C" "$W" restart "$p"
  x "$C" "$W" restart "$d"
  event "ready $p and $d"
  sleep 40
  load_stop
  sampler_stop
  x "$C" "$W" roles bench >> "$D/roles.txt"
  analyze_failure
}

f3() {
  need_repl f3
  step f3-primary-hung
  local p
  p=$(role primary)
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 1 --metrics-every 1
  load_start "$(urls $(others "$p"))"
  sleep 20
  x "$C" "$W" pause "$p"
  event "SIGSTOP $p (the Primary Replica's Node hangs)"
  sleep 40
  x "$C" "$W" resume "$p"
  event "SIGCONT $p"
  sleep 40
  load_stop
  sampler_stop
  x "$C" "$W" roles bench >> "$D/roles.txt"
  analyze_failure
}

# Whether Node $1 purged past entry $2 of its Replication WAL.
purged_past() { local v; v=$(gauge "$1" thoth_replication_purged_entries); [ -n "$v" ] && [ "${v%.*}" -gt "$2" ]; }
# Whether Node $1 applied at least $2 entries.
reached() { local a; a=$(applied "$1"); [ -n "$a" ] && [ "${a%.*}" -ge "$2" ]; }
most_applied() {
  local best=0 i a
  for i in "$@"; do
    a=$(applied "$i")
    a=${a%.*}
    [ -z "$a" ] || [ "$a" -le "$best" ] || best=$a
  done
  echo "$best"
}

f4() {
  need_repl f4
  step f4-short-outage
  local x_ target t
  x_=$(role data | head -1)
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 0.5 --metrics-every 0.5
  load_start "$(urls $(others "$x_"))" 100
  sleep 10
  x "$C" "$W" kill "$x_"
  event "kill $x_ (a Data Replica's Node)"
  sleep "$OUTAGE"
  event "restart $x_"
  t=$(now)
  x "$C" "$W" restart "$x_"
  event "ready $x_"
  target=$(most_applied $(others "$x_"))
  until_ok 1800 reached "$x_" "$target"
  event "caught up $x_ (applied $target)"
  sleep 10
  load_stop
  sampler_stop
  $A catchup "$D/samples.jsonl" --node "$x_" --at "$t" > "$D/an-catchup.json"
  analyze_failure "$(rid "$x_")"
}

# f5 and f5i: Data Replica X down while ENTRIES writes commit and the other Data Replica Y purges
# past it; the Primary Replica P stops (planned: it hands the role to Y, which no longer holds
# what X lacks), and starts again; X starts, and is sent a Shard snapshot by Y.
past_retention() {
  local interrupt=$1 p x_ y s at target t staged lines
  p=$(role primary)
  x_=$(role data | head -1)
  y=$(role data | tail -1)
  x "$C" "$W" roles bench > "$D/roles.txt"
  guard
  sampler_start "$W" --interval 0.5 --metrics-every 0.5 --du
  at=$(applied "$x_")
  at=${at%.*}
  x "$C" "$W" kill "$x_"
  event "kill $x_ (a Data Replica's Node, applied $at)"
  event "start $ENTRIES writes"
  op write-past --url "$(urls "$p")" --kind write --batch-docs 1 --users 32 --requests "$ENTRIES" --duration 3600s
  event "end writes"
  until_ok 900 purged_past "$y" "$at" ||
    { echo "Node $y did not purge past entry $at: raise ENTRIES" >&2; return 1; }
  event "purged past $at on $y"
  event "SIGTERM $p (planned stop: hands the Primary Replica role over)"
  x "$C" "$W" term "$p"
  x "$C" "$W" restart "$p"
  event "ready $p"
  load_start "$(urls $(others "$x_"))"
  sleep 10
  lines=$(wc -l < "$W/node$x_/server.log")
  event "restart $x_"
  t=$(now)
  x "$C" "$W" restart "$x_"
  event "ready $x_"
  if [ "$interrupt" = 1 ]; then
    staged=""
    until_ok 600 sh -c "find '$W/node$x_/data' -name '*snapshot.staged*' | grep -q ." && staged=1 || true
    if [ -n "$staged" ]; then
      find "$W/node$x_/data" -name '*snapshot.staged*' -prune -exec du -sk {} + > "$D/staged-at-kill.txt" || true
      x "$C" "$W" kill "$x_"
      event "kill $x_ while its Shard snapshot stages"
      sleep 5
      event "restart $x_ after the interrupted install"
      t=$(now)
      x "$C" "$W" restart "$x_"
      event "ready $x_"
    else
      event "no staged Shard snapshot seen on $x_ within 600 s: not interrupted"
    fi
  fi
  target=$(most_applied $(others "$x_"))
  until_ok 3600 reached "$x_" "$target"
  event "caught up $x_ (applied $target)"
  sleep 10
  load_stop
  sampler_stop
  tail -n +"$((lines + 1))" "$W/node$x_/server.log" | grep -c 'Shard snapshot installed' > "$D/installs.txt" || true
  # Left staged once caught up: disk an interrupted install never gave back (empty: none).
  find "$W/node$x_/data" -name '*snapshot.staged*' -prune -exec du -sk {} + > "$D/staged-after.txt" || true
  $A catchup "$D/samples.jsonl" --node "$x_" --at "$t" > "$D/an-catchup.json"
  $A peak "$D/samples.jsonl" > "$D/an-peak.json"
  $A cpu "$D/samples.jsonl" --from "$t" --to "$(now)" > "$D/an-cpu-install.json"
  analyze_failure "$(rid "$x_")"
}
f5() { need_repl f5; step f5-past-retention; past_retention 0; }
f5i() { need_repl f5i; step f5i-interrupted-install; past_retention 1; }

idle() {
  local cfg=$1 n=$2 hb=${3:-1s} probe=${4:-${3:-1s}} wi=$W-idle nodes=1
  [ "$cfg" = repl ] && nodes=4
  step "idle-$cfg-n$n-hb$hb-probe$probe"
  guard
  local saved=$W
  W=$wi
  export SERVER_YAML="replication_heartbeat: $hb
search_probe_interval: $probe"
  x "$C" "$W" start "$nodes"
  unset SERVER_YAML
  if [ "$n" -gt 0 ]; then
    if [ "$cfg" = repl ]; then x "$C" "$W" create idle "$n" 3 "$SEARCH_REPLICAS"; else x "$C" "$W" create idle "$n" 1; fi
  fi
  event "created; settling"
  sleep "$SETTLE"
  event "idle window"
  x python3 -I "$here/sampler.py" "$W" "$D/samples.jsonl" --interval 10 --metrics-every "$IDLE" --duration "$IDLE"
  event "end"
  $A idle "$D/samples.jsonl" > "$D/an-idle.json"
  x "$C" "$W" clean
  W=$saved
}

hb() {
  local h=$1 wh=$W-hb round
  step "hb-$h"
  local saved=$W
  W=$wh
  export SERVER_YAML="replication_heartbeat: $h
search_probe_interval: $h"
  x "$C" "$W" start 4
  unset SERVER_YAML
  x "$C" "$W" create bench 1 3 "$SEARCH_REPLICAS"
  # 2,000 documents named as the api workload names them, for the gets (load_start reads DOCS).
  local DOCS=2000
  op fill --url "$(urls 1)" --kind write --pk-prefix doc- --batch-docs 100 --users 4 \
    --requests "$((DOCS / 100))" --duration 600s
  local hbs=${h%s} p base=$D
  for round in 1 2 3; do
    D=$base/r$round
    mkdir -p "$D"
    p=$(role primary)
    x "$C" "$W" roles bench > "$D/roles.txt"
    load_start "$(urls $(others "$p"))"
    sleep 10
    x "$C" "$W" kill "$p"
    event "kill $p (the Primary Replica's Node, heartbeat $h)"
    sleep "$((30 + 8 * ${hbs%.*}))"
    event "restart $p"
    x "$C" "$W" restart "$p"
    event "ready $p"
    sleep 10
    load_stop
    $A resume "$D/events.jsonl" "$D"/tl-*.jsonl > "$D/an-resume.json"
  done
  D=$base
  $A kills "$D"/r1/an-resume.json "$D"/r2/an-resume.json "$D"/r3/an-resume.json > "$D/an-hb.json"
  x "$C" "$W" clean
  W=$saved
}

meta() {
  step meta
  mkdir -p "$R/meta"
  {
    echo "commit: $(git -C "$repo" rev-parse HEAD)"
    git -C "$repo" status --short
    echo "uname: $(uname -a)"
    if command -v lscpu > /dev/null; then lscpu; else sysctl -n machdep.cpu.brand_string hw.ncpu hw.memsize 2> /dev/null || true; fi
    command -v free > /dev/null && free -g || true
    df -h "$(dirname "$W")"
    rustc -V 2> /dev/null || "$HOME/.cargo/bin/rustc" -V 2> /dev/null || true
    echo "ulimit -n: $(ulimit -n) (hard $(ulimit -Hn)); ulimit -u: $(ulimit -u)"
    ls -la "$SET"
  } > "$R/meta/host.txt" 2>&1
  cat "$R/meta/host.txt"
}

cmd=${1:?usage: run.sh STEP [ARGS]: see the head of this script}
shift
case "$cmd" in
meta) meta ;;
fill) fill "${1:?run.sh fill one|repl}" ;;
writes) writes ;;
gets) gets ;;
fresh) fresh ;;
f1) f1 ;;
f2) f2 ;;
f3) f3 ;;
f4) f4 ;;
f5) f5 ;;
f5i) f5i ;;
idle) idle "${1:?run.sh idle one|repl N [HB] [PROBE]}" "${2:?run.sh idle one|repl N [HB] [PROBE]}" "${@:3}" ;;
hb) hb "${1:?run.sh hb HEARTBEAT, e.g. 2s}" ;;
stop) step stop; x "$C" "$W" stop ;;
clean) step clean; x "$C" "$W" clean ;;
all-one) fill one; writes; gets; fresh; step clean-one; x "$C" "$W" clean ;;
all-repl) fill repl; writes; gets; fresh; f1; f2; f3; f4; f5; f5i; step clean-repl; x "$C" "$W" clean ;;
all-idle)
  for n in $SHARD_COUNTS; do idle one "$n"; done
  for n in $SHARD_COUNTS; do idle repl "$n"; done
  for n in $HB_COUNTS; do
    idle repl "$n" 2s
    idle repl "$n" 5s
  done
  last=${HB_COUNTS##* }
  idle repl "$last" 1s 5s
  ;;
all-hb) for h in 1s 2s 5s; do hb "$h"; done ;;
*) echo "unknown step $cmd: see the head of this script" >&2; exit 2 ;;
esac

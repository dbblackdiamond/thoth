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
#                               bytes written per ingested byte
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
#   run.sh hb HB                (repl) failover times at heartbeat HB (whole seconds): 3 kills of
#                               the Primary Replica's Node, on a small Collection, its own Nodes
#   run.sh all-one | all-repl | all-idle | all-hb   the steps of the runbook, in order
#
# Events carry the time their action was sent: a kill, SIGTERM, SIGSTOP or SIGCONT the time just
# before the signal (cluster.sh prints it), a restart the time it was asked, "ready" the time the
# Node answered ready. A failure step's windows scale with the heartbeat (20 s + 20 heartbeats).
# Each step but meta, stop and clean refuses to start unless its estimated disk need plus
# MIN_FREE_GB is free, and runs beside a watchdog: under MIN_FREE_GB free on W's filesystem, it
# stops every Node (data kept) and fails the step.
#
# Env: SET (dataset dir: base.fbin, queries.fbin, corpus.jsonl, queries.jsonl, its ground truth),
# R (results, ./results), W (the Nodes' data, $HOME/repl-work), DOCS (1000000), SHARDS (1),
# FILL_BATCH (100), SEARCH_REPLICAS (4: a Search-only Replica beside the 3 Data Replicas; 3:
# none), DUR (seconds a load run, 60), IDLE (seconds an idle window, 120), SETTLE (seconds
# before it, 60), OUTAGE (f4, 30), ENTRIES (f5 writes while a Replica is down, 115000: past the
# retention of 1,000 + 100,000 entries), SHARD_COUNTS ("0 1 100 500", all-idle), HB_COUNTS ("100
# 500": its counts at a 2 s and 5 s heartbeat, the last also at a 5 s probe interval),
# MIN_FREE_GB (8), SETTLE_BPS (1048576: the write rate under which `writes` counts the Nodes'
# writing settled), PORT (18080), BIN (thoth-server), BENCH (the thoth-bench binaries' dir),
# THOTH_LOG (passed on).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
C=$here/cluster.sh
A() { python3 -I "$here/analyze.py" "$@"; }
: "${SET:?SET: the dataset directory}"
R=${R:-$PWD/results}
W=${W:-$HOME/repl-work}
DOCS=${DOCS:-1000000} SHARDS=${SHARDS:-1} FILL_BATCH=${FILL_BATCH:-100}
SEARCH_REPLICAS=${SEARCH_REPLICAS:-4}
DUR=${DUR:-60} IDLE=${IDLE:-120} SETTLE=${SETTLE:-60} OUTAGE=${OUTAGE:-30} ENTRIES=${ENTRIES:-115000}
SHARD_COUNTS=${SHARD_COUNTS:-0 1 100 500} HB_COUNTS=${HB_COUNTS:-100 500} MIN_FREE_GB=${MIN_FREE_GB:-8}
SETTLE_BPS=${SETTLE_BPS:-1048576}
export PORT=${PORT:-18080}
export BIN=${BIN:-$repo/target/release/thoth-server}
BENCH=${BENCH:-$repo/target/release}
DIMS=$(python3 -I -c "import struct, sys; print(struct.unpack('<II', open(sys.argv[1], 'rb').read(8))[1])" "$SET/base.fbin")
export DIMS
mkdir -p "$R"
R=$(cd "$R" && pwd)
# The background processes of a step, and the cluster an idle or hb step made for itself.
LOADS="" SAMPLER="" STAGED="" LOCAL_W="" WATCHDOG=""
# The heartbeat of the cluster under test, in seconds: failure windows scale with it.
HB_S=1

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
    echo "MIN_FREE_GB=$MIN_FREE_GB SETTLE_BPS=$SETTLE_BPS HB_S=$HB_S"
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
# Records an event at time $1 (Unix seconds): when its action was sent.
event_at() {
  local t=$1
  shift
  printf '{"t":%s,"e":"%s"}\n' "$t" "$*" >> "$D/events.jsonl"
  echo "$(date +%T) $*"
}
event() { event_at "$(now)" "$@"; }

# GB free on W's filesystem (its parent's while W does not exist yet).
free_gb() {
  local p=$W
  [ -e "$p" ] || p=$(dirname "$W")
  df -Pk "$p" | awk 'NR == 2 { print int($4 / 1048576) }'
}
# Refuses a step whose estimated need ($1 GB) and MIN_FREE_GB do not fit in what is free.
guard() {
  local need=$1 f
  f=$(free_gb)
  [ "$f" -ge $((need + MIN_FREE_GB)) ] ||
    { echo "$D: needs about $need GB plus MIN_FREE_GB=$MIN_FREE_GB, but $f GB are free on $W's filesystem: not started" >&2; exit 1; }
}
# GB (rounded up) that $1 documents take on $2 Replicas, each also holding $3 (0) of them in its
# Replication WAL: DIMS x 4 bytes a document each time (1M Cohere documents of 1,024 dims
# measured 3.56 GB a Shard, so this overestimates a Shard by about 15%).
need_gb() { echo $(((($1 + ${3:-0}) * DIMS * 4 * $2 + 999999999) / 1000000000)); }
# The Replicas a Shard of `bench` holds on this configuration.
replicas() { if [ "$(config)" = repl ]; then echo "$SEARCH_REPLICAS"; else echo 1; fi; }

# Under MIN_FREE_GB free on W's filesystem: every Node stops (data kept), then this run.sh and
# its children get SIGTERM, so the step fails. Polls every 2 s.
watchdog() {
  local me w pid
  me=$(exec sh -c 'echo $PPID')
  while kill -0 $$ 2> /dev/null; do
    if [ "$(free_gb)" -lt "$MIN_FREE_GB" ]; then
      echo "$(date +%T) watchdog: under MIN_FREE_GB=$MIN_FREE_GB GB free on $W's filesystem: every Node stops (data kept) and the step fails" >&2
      : > "$R/disk-full"
      for w in "$W" "$W-idle" "$W-hb"; do [ ! -d "$w" ] || "$C" "$w" stop || true; done
      # This shell first: it handles the signal once the child it waits for is gone.
      kill -TERM $$ 2> /dev/null || true
      for pid in $(pgrep -P $$); do [ "$pid" = "$me" ] || kill -TERM "$pid" 2> /dev/null || true; done
      return
    fi
    sleep 2
  done
}

sampler_start() {
  python3 -I "$here/sampler.py" "$1" "$D/samples.jsonl" "${@:2}" &
  SAMPLER=$!
}
sampler_stop() {
  [ -z "$SAMPLER" ] || { kill -TERM "$SAMPLER" 2> /dev/null || true; wait "$SAMPLER" || true; }
  SAMPLER=""
}
# The Shard snapshots Node data dir $1 stages, every 0.2 s, into staged.jsonl.
staged_start() {
  python3 -I "$here/sampler.py" --staged "$1" "$D/staged.jsonl" --interval 0.2 &
  STAGED=$!
}
staged_stop() {
  [ -z "$STAGED" ] || { kill -TERM "$STAGED" 2> /dev/null || true; wait "$STAGED" || true; }
  STAGED=""
}
cleanup() {
  [ -z "$LOADS" ] || { touch "${D:?}/stop"; wait $LOADS 2> /dev/null || true; }
  sampler_stop
  staged_stop
  # An idle or hb step's own Nodes and data, left by a failure.
  [ -z "$LOCAL_W" ] || "$C" "$LOCAL_W" clean || true
  [ -z "$WATCHDOG" ] || kill "$WATCHDOG" 2> /dev/null || true
}
trap cleanup EXIT
trap 'echo "run.sh: stopped by a signal" >&2; exit 143' TERM INT HUP

config() { cat "$W/config" 2> /dev/null || { echo "no Nodes: run.sh fill one|repl first" >&2; exit 1; }; }
key() { "$C" "$W" key; }
urls() { "$C" "$W" url "$@"; }
# The Nodes holding role $1 (primary, data, search-only) of bench's Shard 0; fails if none.
role() {
  local r
  r=$("$C" "$W" roles bench | awk -v r="$1" '$3 == r { print $1 }')
  [ -n "$r" ] || { echo "no Node holds a $1 Replica of bench's Shard 0" >&2; return 1; }
  echo "$r"
}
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
# Gauge $2 of Node $1, summed over its labels; empty if the Node does not answer within 2 s.
gauge() { curl -s --max-time 2 "$("$C" "$W" admin "$1")/metrics" | awk -v g="$2" '$1 == g { s += $2; n++ } END { if (n) print s }' || true; }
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
# A failure step's window, in seconds: 20 s and 20 heartbeats (a failover takes about 8).
win() { echo $((20 + 20 * HB_S)); }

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
# The resume times, the searches' freshness and the probe gauges, by event, from load_start's
# four timelines only (not f5's tl-write-past.jsonl).
analyze_failure() {
  local replica=${1:-}
  A resume "$D/events.jsonl" "$D/tl-write.jsonl" "$D/tl-get.jsonl" "$D/tl-search.jsonl" \
    "$D/tl-search-stale.jsonl" ${replica:+--replica "$replica"} > "$D/an-resume.json"
  A freshness "$D/tl-search.jsonl" "$D/tl-write.jsonl" --events "$D/events.jsonl" > "$D/an-freshness.json"
  A freshness "$D/tl-search-stale.jsonl" "$D/tl-write.jsonl" --events "$D/events.jsonl" > "$D/an-freshness-stale.json"
  A probe "$D/samples.jsonl" --events "$D/events.jsonl" > "$D/an-probe.json"
}
# Terms entered per Replication group over the step's samples, on (b).
analyze_elections() {
  [ "$(config)" = one ] || A elections "$D/samples.jsonl" --per-group "$SEARCH_REPLICAS" > "$D/an-elections.json"
}

fill() {
  local cfg=$1 n=1 dr=1 need
  [ "$cfg" = repl ] && n=4 dr=3
  step "fill-$cfg"
  if [ "$cfg" = repl ]; then
    # Each Replica's Replication WAL keeps about the last 101,000 entries, FILL_BATCH documents
    # each, within its Node's budget.
    local wal=$((101000 * FILL_BATCH))
    [ "$wal" -le "$DOCS" ] || wal=$DOCS
    need=$(need_gb "$DOCS" "$SEARCH_REPLICAS" "$wal")
  else
    need=$(need_gb "$DOCS" 1)
  fi
  guard "$need"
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
  local t0
  t0=$(now)
  event_at "$t0" "fill start"
  x "$BENCH/thoth-bench" --config "$repo/thoth-bench/config/default.yaml" --workload api \
    --workload-config "$D/api.yaml" --report "$D/api.json" 2>&1 | tee "$D/api.out"
  event "fill end"
  sleep 10
  sampler_stop
  A cpu "$D/samples.jsonl" --from "$t0" --to "$(now)" > "$D/an-cpu.json"
  A peak "$D/samples.jsonl" > "$D/an-peak.json"
  analyze_elections
  du -sk "$W"/node*/data > "$D/du.txt"
  [ "$cfg" = one ] || x "$C" "$W" roles bench > "$D/roles.txt"
}

# Waits until the Nodes dirty under SETTLE_BPS bytes a second over 10 s (flushes and compaction
# done), up to 300 s; 20 s where that is not measured (macOS). The sampler must run.
settle() {
  local start r
  start=$(date +%s)
  while :; do
    sleep 5
    r=$(A rate "$D/samples.jsonl" --last 10)
    if [ "$r" = null ]; then
      sleep 15
      r="write rate not measured here, a fixed wait"
      break
    fi
    [ "$r" -ge "$SETTLE_BPS" ] || { r="$r B/s"; break; }
    [ $(($(date +%s) - start)) -lt 300 ] || { r="$r B/s, not settled within 300 s"; break; }
  done
  event "settled after $(($(date +%s) - start)) s: $r"
}
logs_bytes() { cat "$W"/node*/server.log | wc -c | tr -d ' '; }

writes() {
  local cfg
  cfg=$(config)
  step "writes-$cfg"
  # The runs below add up to 300,000 documents.
  guard "$(need_gb 300000 "$(replicas)")"
  local all p
  all=$(urls all)
  sampler_start "$W" --interval 1 --metrics-every 5
  # Fill's flushes and compaction end before the first run, so they count in none.
  settle
  # name batch users requests [urls]
  set -- "b1-u1 1 1 20000" "b1-u8 1 8 50000" "b1-u64 1 64 50000" "b100-u1 100 1 500" "b100-u16 100 16 1000"
  if [ "$cfg" = repl ]; then
    p=$(role primary)
    set -- "$@" "b1-u1-primary 1 1 20000 $(urls "$p")"
  fi
  local spec name batch users requests url t0 bytes l0
  for spec in "$@"; do
    # shellcheck disable=SC2086
    set -- $spec
    name=write-$1 batch=$2 users=$3 requests=$4 url=${5:-$all}
    l0=$(logs_bytes)
    t0=$(now)
    event_at "$t0" "start $name"
    op "$name" --url "$url" --kind write --batch-docs "$batch" --users "$users" \
      --requests "$requests" --duration "${DUR}s"
    event "end $name"
    # Its flushes and compaction counted with it, up to when the writing settled.
    settle
    bytes=$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["body_bytes"])' "$D/$name.json")
    A amp "$D/samples.jsonl" --from "$t0" --to "$(now)" --bytes "$bytes" > "$D/an-amp-$name.json"
    # The Servers' logs, counted in write_bytes (THOTH_LOG unset: a line a request).
    echo "$name $(($(logs_bytes) - l0))" >> "$D/log-bytes.txt"
  done
  sampler_stop
  analyze_elections
}

gets() {
  local cfg
  cfg=$(config)
  step "gets-$cfg"
  guard 1
  local all t0 name
  all=$(urls all)
  sampler_start "$W" --interval 1 --metrics-every 5
  sleep 2
  t0=$(now)
  event_at "$t0" "idle"
  sleep 20
  A cpu "$D/samples.jsonl" --from "$t0" --to "$(now)" > "$D/an-cpu-idle.json"
  for users in 1 64; do
    event "start get-u$users"
    op "get-u$users" --url "$all" --kind get --docs "$DOCS" --users "$users" --duration "${DUR}s"
    event "end get-u$users"
  done
  # A fixed rate, for the CPU each get costs above idle: on (b) its Read barrier's, against a
  # Collection of one copy's get.
  t0=$(now)
  event_at "$t0" "start get-r500"
  op get-r500 --url "$all" --kind get --docs "$DOCS" --rate 500 --duration "${DUR}s"
  event "end get-r500"
  A cpu "$D/samples.jsonl" --from "$t0" --to "$(now)" > "$D/an-cpu-get-r500.json"
  if [ "$cfg" = repl ]; then
    local p
    p=$(role primary)
    event "start get-u1-primary"
    op get-u1-primary --url "$(urls "$p")" --kind get --docs "$DOCS" --users 1 --duration "${DUR}s"
    event "end get-u1-primary"
  fi
  sampler_stop
  # Latency past each run's first 5 s (connections opened, caches warmed); a quarter of runs
  # under 20 s.
  local skip=$((DUR >= 20 ? 5 : DUR / 4))
  for name in get-u1 get-u64 get-r500 get-u1-primary; do
    [ ! -e "$D/tl-$name.jsonl" ] || A latency "$D/tl-$name.jsonl" --skip "$skip" > "$D/an-lat-$name.json"
  done
  analyze_elections
}

fresh() {
  local cfg
  cfg=$(config)
  step "fresh-$cfg"
  guard 1
  sampler_start "$W" --interval 1 --metrics-every 1
  event "normal load"
  load_start "$(urls all)" 50
  sleep "$((DUR * 2))"
  load_stop
  event "end"
  sampler_stop
  analyze_failure
  analyze_elections
}

need_repl() { [ "$(config)" = repl ] || { echo "$1 runs on configuration (b): run.sh fill repl" >&2; exit 1; }; }

f1() {
  need_repl f1
  step f1-primary-killed
  guard 1
  local p t
  p=$(role primary)
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 1 --metrics-every 1
  load_start "$(urls $(others "$p"))"
  sleep 20
  t=$(x "$C" "$W" kill "$p")
  event_at "$t" "kill $p (the Primary Replica's Node)"
  sleep "$(win)"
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
  guard 1
  local p d keep t w
  p=$(role primary)
  d=$(role data | head -1)
  keep=$(others "$p" "$d")
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 1 --metrics-every 1
  load_start "$(urls $keep)"
  sleep 20
  # Both signalled together: the majority is lost at one moment.
  t=$(x "$C" "$W" kill "$p" "$d")
  event_at "$t" "kill $p and $d (2 of 3 Data Replicas, the Primary Replica's among them)"
  # Past the Freshness bound (30 s, fixed), so the Replicas left hold no fresh Confirmation.
  w=$(win)
  [ "$w" -ge 60 ] || w=60
  sleep "$w"
  event "restart $p and $d"
  x "$C" "$W" restart "$p"
  x "$C" "$W" restart "$d"
  event "ready $p and $d"
  sleep "$(win)"
  load_stop
  sampler_stop
  x "$C" "$W" roles bench >> "$D/roles.txt"
  analyze_failure
}

f3() {
  need_repl f3
  step f3-primary-hung
  guard 1
  local p t
  p=$(role primary)
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 1 --metrics-every 1
  load_start "$(urls $(others "$p"))"
  sleep 20
  t=$(x "$C" "$W" pause "$p")
  event_at "$t" "SIGSTOP $p (the Primary Replica's Node hangs)"
  sleep "$(win)"
  t=$(x "$C" "$W" resume "$p")
  event_at "$t" "SIGCONT $p"
  sleep "$(win)"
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
# Whether Node $1 holds a Shard snapshot being imported, or left so: a Replica generation marked
# (`<shard root>/gen-<g>/IMPORTING`), which grows as the transfer comes.
has_staged() {
  local f
  for f in "$W/node$1"/data/collections/*/*/gen-*/IMPORTING; do [ ! -e "$f" ] || return 0; done
  return 1
}
installs_since() { tail -n +"$(($2 + 1))" "$W/node$1/server.log" | grep -c 'Shard snapshot installed' || true; }
staged_du() {
  local f
  for f in "$W/node$1"/data/collections/*/*/gen-*/IMPORTING; do du -sk "${f%/IMPORTING}" 2> /dev/null || true; done
}

f4() {
  need_repl f4
  step f4-short-outage
  guard 1
  local x_ target t
  x_=$(role data | head -1)
  x "$C" "$W" roles bench > "$D/roles.txt"
  sampler_start "$W" --interval 0.5 --metrics-every 0.5
  load_start "$(urls $(others "$x_"))" 100
  sleep 10
  t=$(x "$C" "$W" kill "$x_")
  event_at "$t" "kill $x_ (a Data Replica's Node)"
  sleep "$OUTAGE"
  t=$(now)
  event_at "$t" "restart $x_"
  x "$C" "$W" restart "$x_"
  event "ready $x_"
  target=$(most_applied $(others "$x_"))
  until_ok 1800 reached "$x_" "$target"
  event "caught up $x_ (applied $target)"
  sleep 10
  load_stop
  sampler_stop
  A catchup "$D/samples.jsonl" --node "$x_" --at "$t" > "$D/an-catchup.json"
  analyze_failure "$(rid "$x_")"
}

# f5 and f5i: Data Replica X down while ENTRIES writes commit and the other Data Replica Y purges
# past it; the Primary Replica P stops (planned: it hands the role to Y, which no longer holds
# what X lacks), and starts again; X starts, and is sent a Shard snapshot by Y. Catch-up counts
# from X's start; the SIGTERM events bound P's hand-over, before any client load.
past_retention() {
  local interrupt=$1 p x_ y at target t lines before verdict="" n
  p=$(role primary)
  x_=$(role data | head -1)
  y=$(role data | tail -1)
  x "$C" "$W" roles bench > "$D/roles.txt"
  # A Shard snapshot staged beside the Replica's old data: one more Shard on one Node.
  guard "$(need_gb $((DOCS + 300000)) 1)"
  sampler_start "$W" --interval 0.5 --metrics-every 0.5 --du
  at=$(applied "$x_")
  at=${at%.*}
  [ -n "$at" ] || { echo "Node $x_ answers no thoth_replication_applied_entries within 2 s: how far it applied is unknown" >&2; return 1; }
  t=$(x "$C" "$W" kill "$x_")
  event_at "$t" "kill $x_ (a Data Replica's Node, applied $at)"
  event "start $ENTRIES writes"
  op write-past --url "$(urls "$p")" --kind write --batch-docs 1 --users 32 --requests "$ENTRIES" --duration 3600s
  event "end writes"
  until_ok 900 purged_past "$y" "$at" ||
    { echo "Node $y did not purge past entry $at within 900 s of $ENTRIES writes (purged: $(gauge "$y" thoth_replication_purged_entries)): raise ENTRIES" >&2; return 1; }
  event "purged past $at on $y"
  t=$(x "$C" "$W" term "$p")
  event_at "$t" "SIGTERM $p sent (planned stop: hands the Primary Replica role over)"
  event "$p gone (term returned)"
  event "restart $p"
  x "$C" "$W" restart "$p"
  event "ready $p"
  load_start "$(urls $(others "$x_"))"
  sleep 10
  lines=$(wc -l < "$W/node$x_/server.log")
  staged_start "$W/node$x_/data"
  t=$(now)
  event_at "$t" "restart $x_"
  x "$C" "$W" restart "$x_"
  event "ready $x_"
  if [ "$interrupt" = 1 ]; then
    if until_ok 600 has_staged "$x_"; then
      t=$(x "$C" "$W" kill "$x_")
      event_at "$t" "kill $x_ while its Shard snapshot stages"
      # Mid-install only if no install finished before the kill and the staging is still there.
      n=$(installs_since "$x_" "$lines")
      if [ "$n" = 0 ] && has_staged "$x_"; then verdict=yes; else verdict="no: $n install(s) finished before the kill, or no staging left after it"; fi
      staged_du "$x_" > "$D/staged-at-kill.txt"
      before=$(wc -l < "$W/node$x_/server.log")
      sleep 5
      t=$(now)
      event_at "$t" "restart $x_ after the interrupted install"
      x "$C" "$W" restart "$x_"
      event "ready $x_"
      lines=$before
    else
      verdict="no: no staged Shard snapshot seen on $x_ within 600 s"
    fi
  fi
  target=$(most_applied $(others "$x_"))
  until_ok 3600 reached "$x_" "$target"
  event "caught up $x_ (applied $target)"
  sleep 10
  load_stop
  sampler_stop
  staged_stop
  # Installs since X's (last) start; f5i wants exactly the one after the interrupted one.
  n=$(installs_since "$x_" "$lines")
  echo "$n" > "$D/installs.txt"
  # Left staged once caught up: disk an interrupted install never gave back (empty: none).
  staged_du "$x_" > "$D/staged-after.txt"
  A catchup "$D/samples.jsonl" --node "$x_" --at "$t" > "$D/an-catchup.json"
  A peak "$D/samples.jsonl" > "$D/an-peak.json"
  A staged "$D/staged.jsonl" > "$D/an-staged.json"
  A cpu "$D/samples.jsonl" --from "$t" --to "$(now)" > "$D/an-cpu-install.json"
  analyze_failure "$(rid "$x_")"
  if [ "$interrupt" = 1 ]; then
    [ "$verdict" != yes ] || [ "$n" -ge 1 ] || verdict="no: killed mid-install, but no install after the restart"
    echo "$verdict" > "$D/interrupted.txt"
    event "interrupted mid-install: $verdict"
    [ "$verdict" = yes ] || { echo "f5i: the run did not interrupt an install ($verdict): its figures are not an interrupted install's" >&2; return 1; }
  fi
}
f5() { need_repl f5; step f5-past-retention; past_retention 0; }
f5i() { need_repl f5i; step f5i-interrupted-install; past_retention 1; }

idle() {
  local cfg=$1 n=$2 hb=${3:-1s} probe=${4:-${3:-1s}} wi=$W-idle nodes=1 per=""
  [ "$cfg" = repl ] && nodes=4 per="--per-group $SEARCH_REPLICAS"
  step "idle-$cfg-n$n-hb$hb-probe$probe"
  guard 1
  local saved=$W
  W=$wi LOCAL_W=$wi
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
  # shellcheck disable=SC2086
  A idle "$D/samples.jsonl" $per > "$D/an-idle.json"
  x "$C" "$W" clean
  W=$saved LOCAL_W=""
}

hb() {
  local h=$1 wh=$W-hb round t
  HB_S=${h%s}
  case $h in *s) ;; *) HB_S=x ;; esac
  case $HB_S in '' | *[!0-9]*) echo "hb wants whole seconds, e.g. 2s, not $h" >&2; exit 2 ;; esac
  step "hb-$h"
  guard 1
  local saved=$W
  W=$wh LOCAL_W=$wh
  export SERVER_YAML="replication_heartbeat: $h
search_probe_interval: $h"
  x "$C" "$W" start 4
  unset SERVER_YAML
  x "$C" "$W" create bench 1 3 "$SEARCH_REPLICAS"
  # 2,000 documents named as the api workload names them, for the gets (load_start reads DOCS).
  local DOCS=2000
  op fill --url "$(urls 1)" --kind write --pk-prefix doc- --batch-docs 100 --users 4 \
    --requests "$((DOCS / 100))" --duration 600s
  local p base=$D
  for round in 1 2 3; do
    D=$base/r$round
    mkdir -p "$D"
    p=$(role primary)
    x "$C" "$W" roles bench > "$D/roles.txt"
    load_start "$(urls $(others "$p"))"
    sleep 10
    t=$(x "$C" "$W" kill "$p")
    event_at "$t" "kill $p (the Primary Replica's Node, heartbeat $h)"
    sleep "$(win)"
    event "restart $p"
    x "$C" "$W" restart "$p"
    event "ready $p"
    sleep 10
    load_stop
    A resume "$D/events.jsonl" "$D"/tl-*.jsonl > "$D/an-resume.json"
  done
  D=$base
  A kills "$D"/r1/an-resume.json "$D"/r2/an-resume.json "$D"/r3/an-resume.json > "$D/an-hb.json"
  x "$C" "$W" clean
  W=$saved LOCAL_W="" HB_S=1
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
meta | stop | clean) ;;
*)
  watchdog &
  WATCHDOG=$!
  ;;
esac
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

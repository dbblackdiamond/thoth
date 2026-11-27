#!/bin/bash
# session.sh: droplet session 3 (thoth-ng-aywd), blocks A-K in order, on the client host under
# setsid nohup. Each step writes $SESSION/results/<block>-<step>/ (proc.log, metrics.log,
# server-warn.log, restart.log on the Server's side; client/ on this one) and a `done` marker
# there; a rerun skips every step with its marker. One line per step in $SESSION/session.log.
# README.md has the setup, the env and the dry run (SIZE=1M SHORT=1).
set -u
SD=$(cd "$(dirname "$0")" && pwd)
export REPO=${REPO:-$(cd "$SD/../../.." && pwd)}
SESSION=${SESSION:-$HOME/session3}; R=$SESSION/results
SRV_SSH=${SRV_SSH:-}             # ssh target of the Server host; empty: the Server runs on this host
SRV_SD=${SRV_SD:-$SD}            # this directory on the Server host
SERVER=${SERVER:-127.0.0.1}      # the Server's address for the API: its private (VPC) IP
export SET=${SET:-$HOME/msmarco-api-set} BIN=${BIN:-$REPO/target/release}
export KEY_FILE=${KEY_FILE:-$SESSION/management.keys} SERVER_URL=http://$SERVER:8080
SKIP_LIMITS=${SKIP_LIMITS:-}     # unit properties to drop, e.g. "CPUQuota" (no cpu controller) or "CPUQuota MemoryMax"
E4G_PROPS=${E4G_PROPS:-MemoryMax=6G CPUQuota=400%}  # the 4 GiB-budget arm: budget + request bytes + allocator headroom
NPROBES=${NPROBES:-32,64,128,256,512}
LOCK=/tmp/thoth-bench.lock

size() { case $1 in 10M) echo 9966682 ;; *M) echo $(( ${1%M} * 1000000 )) ;; *) echo "$1" ;; esac; }
N10=$(size "${SIZE:-10M}"); N4=$(size "${SIZE:-4M}"); N1=$(size "${SIZE:-1M}")  # SIZE shrinks every ingest
if [ "${SHORT:-0}" = 1 ]; then
  WARM=5 DUR=15 SETTLE=20 PERF=10 H_DELAY=10 H_DUR=30 SEARCH_S=5; export PAUSE=2
else
  WARM=20 DUR=90 SETTLE=120 PERF=60 H_DELAY=60 H_DUR=480 SEARCH_S=60
fi
# shortcut: the dry run keeps each sweep's first two levels; a real run takes them all.
users() { if [ "${SHORT:-0}" = 1 ]; then echo "$1 ${2:-}"; else echo "$*"; fi; }

log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$SESSION/session.log"; }
# A command on the Server host, its arguments passed one word each (printf %q), never re-split.
SSH="ssh -o BatchMode=yes -o ServerAliveInterval=30 -o StrictHostKeyChecking=accept-new"
# shellcheck disable=SC2086
srv() { if [ -n "$SRV_SSH" ]; then $SSH "$SRV_SSH" "$(printf '%q ' "$@")"; else "$@"; fi; }

# restart <new|base> <config> <data> <wipe> <drop> [Property=value ...], minus $SKIP_LIMITS.
restart() {
  local keep=() p
  for p in "${@:6}"; do
    case " $SKIP_LIMITS " in *" ${p%%=*} "*) echo "skipped $p (SKIP_LIMITS)" >> "$OUT/restart.log" ;; *) keep+=("$p") ;; esac
  done
  srv bash "$SRV_SD/restart.sh" "${@:1:5}" ${keep[@]+"${keep[@]}"} >> "$OUT/restart.log" 2>&1
}
sample() { srv bash "$SRV_SD/samplers.sh" "$OUT" start 9>&-; }
collect() {
  srv bash "$SRV_SD/samplers.sh" "$OUT" stop
  if [ -n "$SRV_SSH" ]; then rsync -a -e "$SSH" "$SRV_SSH:$OUT/" "$OUT/"; fi
  return 0
}
client_monitors() {
  TZ=UTC vmstat -n -t 2 > "$OUT/client/vmstat.log" 2>&1 & MON=$!   # analyze.py reads its times as UTC
  ( while :; do echo "@ $(date +%s)"; grep -v -E "lo:|Inter|face" /proc/net/dev; sleep 2; done ) > "$OUT/client/net.log" 2>&1 &
  MON="$MON $!"
}

# step <name> <function> [args]: skip if done; else run it under the bench lock, with the client's
# monitors, stop the Server after it, mark it done on exit 0.
step() {
  local name=$1 t0 rc; shift
  OUT=$R/$name
  if [ -e "$OUT/done" ]; then log "$name skipped: done"; return 0; fi
  rm -rf "$OUT"; mkdir -p "$OUT/client"; echo "$name" > "$SESSION/now"
  t0=$(date +%s)
  (
    flock 9
    client_monitors
    "$@"; rc=$?
    # shellcheck disable=SC2086
    kill $MON 2>/dev/null
    srv bash "$SRV_SD/restart.sh" stop
    exit $rc
  ) 9> "$LOCK"
  rc=$?
  [ "$rc" = 0 ] && date -u +%FT%TZ > "$OUT/done"
  log "$name exit=$rc $(( $(date +%s) - t0 ))s$(tail -1 "$OUT/restart.log" 2>/dev/null | sed 's/^/ | /')"
}

# Step bodies. Each returns non-zero on a failure, and the step is then not marked done.
identity() {
  { echo "== client"; git -C "$REPO" log -1 --format='%H %cI %s'; git -C "$REPO" status --porcelain -uno
    uname -a; lscpu; nproc; free -g; df -h "$SESSION" "$SET"
    echo "== server"; srv bash "$SRV_SD/restart.sh" identity; } > "$OUT/identity.txt" 2>&1
}
ingest_step() { # <new|base> <config> <data> <shards> <docs> [nprobes] [search s]
  local rc
  restart "$1" "$2" "$3" yes yes || return
  sample
  bash "$SD/ingest.sh" "$OUT/client" "$4" "$5" "${6:-}" "${7:-0}"; rc=$?
  sleep "$SETTLE"   # the samplers keep going while merges settle
  collect; return $rc
}
sweep_step() { # <config> <data> <drop> <mode> "<users>" [Property=value ...]; $NP: nprobe
  local rc conf=$1 data=$2 drop=$3 mode=$4 us=$5; shift 5
  restart new "$conf" "$data" no "$drop" "$@" || return
  sample
  # shellcheck disable=SC2086
  bash "$SD/sweep.sh" ${NP:+--nprobe "$NP"} "$OUT/client" "$mode" "$WARM" "$DUR" $us; rc=$?
  collect; return $rc
}
perf_step() { # <data>: hybrid at 200 users, perf over the middle of it
  local rc sw
  restart new c16 "$1" no no || return
  sample
  bash "$SD/sweep.sh" "$OUT/client" hybrid 30 $((PERF * 2)) 200 & sw=$!
  sleep $((30 + PERF / 2))
  srv bash "$SRV_SD/samplers.sh" "$OUT" perf "$PERF"
  wait $sw; rc=$?
  collect; return $rc
}
mixed_step() { # a 4-Shard ingest of N10 with 100 hybrid users searching from H_DELAY s in
  local rc sw ing
  restart new c16 scratch yes yes || return
  sample
  bash "$SD/ingest.sh" "$OUT/client" 4 "$N10" & ing=$!
  sleep "$H_DELAY"
  bash "$SD/sweep.sh" "$OUT/client" hybrid 0 "$H_DUR" 100; sw=$?
  wait $ing; rc=$?
  collect; [ "$rc" = 0 ] && [ "$sw" = 0 ]
}
manifest() {
  (cd "$R" && find . -type f ! -path './K-*' -exec md5sum {} + | sort -k2) > "$SESSION/MD5SUMS"
}

# Blocks, in the epic's order of value.
block_A() { # identity; a 1M smoke with recall, to compare with the Mac
  step A-identity identity
  step A-ingest-1m-1s ingest_step new c16 scratch 1 "$N1" "$NPROBES" "$SEARCH_S"
}
block_B() { # the two 10M data dirs the search blocks use; recall@10 per nprobe; filtered latency
  step B-ingest-1s ingest_step new c16 d10-1s 1 "$N10" "$NPROBES" "$SEARCH_S"
  step B-ingest-4s ingest_step new c16 d10-4s 4 "$N10" "$NPROBES" "$SEARCH_S"
}
block_C() { # search under load; caches kept from step to step
  local s m
  for s in 1s 4s; do for m in bm25 vector hybrid; do
    step "C-$m-$s" sweep_step c16 "d10-$s" no "$m" "$(users 25 50 100 200 400 800)"
  done; done
}
block_I() { # host control: session 2's binary and config against its r4m-new-4s
  step I-base-4m-4s ingest_step base c16-idx0 scratch 4 "$N4"
}
block_J() {
  step J-perf-1s perf_step d10-1s
  step J-perf-4s perf_step d10-4s
}
block_D() { # vector latency at 100 users per nprobe (recall per nprobe is in B's run.json)
  local s n
  for s in 1s 4s; do for n in ${NPROBES//,/ }; do
    NP=$n step "D-np$n-$s" sweep_step c16 "d10-$s" no vector 100
  done; done
}
block_E() { # deployment profiles on the 4-Shard data, caches dropped at each start
  local u; u=$(users 50 100 150 200)
  step E-c16 sweep_step c16 d10-4s yes hybrid "$u"
  step E-k8s sweep_step k8s-s6 d10-4s yes hybrid "$u" MemoryMax=8G CPUQuota=800%
  step E-k8s-bc64 sweep_step k8s-s6-bc64 d10-4s yes hybrid "$u" MemoryMax=8G CPUQuota=800%
  # shellcheck disable=SC2086
  step E-4g sweep_step 4g d10-4s yes hybrid "$u" $E4G_PROPS
}
block_F() { # CPU scaling: cpu.cores and CPUQuota together
  local s c
  for s in 1s 4s; do for c in 4 8 16; do
    step "F-cores$c-$s" sweep_step "c16-cores$c" "d10-$s" no hybrid \
      "$(users $((c * 6)) $((c * 12)) $((c * 19)) $((c * 25)))" "CPUQuota=$((c * 100))%"
  done; done
}
block_G() { # ingest scaling: max_indexing_cores
  local s k conf
  for s in 1 4; do for k in 4 8 12; do
    conf=c16-idx$k; [ "$k" = 4 ] && conf=c16
    step "G-idx$k-${s}s" ingest_step new "$conf" scratch "$s" "$N4"
  done; done
}
block_H() { step H-ingest-search mixed_step; }
block_K() { step K-manifest manifest; }

if [ "${SESSION_SELF_TEST:-0}" = 1 ]; then return 0 2>/dev/null || exit 0; fi  # sourced by a test: functions only
mkdir -p "$R"
if [ ! -s "$KEY_FILE" ]; then
  (umask 077; srv bash "$SRV_SD/restart.sh" key > "$KEY_FILE") || { log "cannot read the Server's key"; exit 1; }
fi
log "session start: blocks ${BLOCKS:-A B C I J D E F G H K}, N10=$N10 N4=$N4 SHORT=${SHORT:-0} SKIP_LIMITS=[$SKIP_LIMITS]"
for b in ${BLOCKS:-A B C I J D E F G H K}; do
  "block_$b"
  log "block $b done: pull the results now (README.md, 'Copy-off')"
done
rm -f "$SESSION/now"
log "session end"

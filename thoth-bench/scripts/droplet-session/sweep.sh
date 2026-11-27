#!/bin/bash
# sweep.sh [--nprobe N] <out dir> <bm25|vector|hybrid> <warmup s> <duration s> <users>...
#   search-load at each user count in turn (cycle 1 s), PAUSE s (10) apart: search-<users>.log
#   and .json, and phases (users<N>_start/_end, warmup_s) in <out dir>. --nprobe sets each
#   request's vector.nprobe.
# Env: BIN (search-load's dir), SET, SERVER_URL, KEY_FILE. Takes no lock: session.sh holds it.
set -u
NP=()
if [ "${1:-}" = --nprobe ]; then NP=(--nprobe "$2"); shift 2; fi
[ $# -ge 5 ] || { sed -n 2,6p "$0" >&2; exit 2; }
OUT=$1 MODE=$2 WARM=$3 DUR=$4; shift 4
case $MODE in bm25|vector|hybrid) ;; *) echo "mode: bm25, vector or hybrid, not '$MODE'" >&2; exit 2 ;; esac
: "${BIN:?}" "${SET:?}" "${SERVER_URL:?}" "${KEY_FILE:?}"
mkdir -p "$OUT"
ulimit -n "$(ulimit -Hn)" 2>/dev/null   # a connection per search in flight
echo "warmup_s $WARM" >> "$OUT/phases"
rc=0
for u in "$@"; do
  echo "users${u}_start $(date +%s)" >> "$OUT/phases"
  "$BIN/search-load" --url "$SERVER_URL" --key-file "$KEY_FILE" --set "$SET" --mode "$MODE" \
    --warmup "${WARM}s" --users "$u" --duration "${DUR}s" ${NP[@]+"${NP[@]}"} \
    --json "$OUT/search-$u.json" > "$OUT/search-$u.log" 2>&1 || rc=$?
  echo "users${u}_end $(date +%s)" >> "$OUT/phases"
  sleep "${PAUSE:-10}"
done
exit $rc

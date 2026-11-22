#!/usr/bin/env bash
# thoth-ng-mzk2.11: what a Shard costs. Runs on everest, the load generator; the Server runs
# alone on plexsrv (srv.sh there starts it, samples it and stops it). For each Shard count, a
# fresh Server goes through the phases its samples are labelled with:
#   baseline   no Collection
#   idle-empty one Collection of N empty Shards (the bench's declaration), 30 s
#   bench      the api workload from everest: 1M Cohere documents ingested, then searched
#   idle-data  60 s after the bench, the N Shards holding 1M documents
# Setup, as run for the design doc's section 12.1: srv.sh copied to plexsrv as
# ~/source/mzk2-11-srv.sh, both hosts' release builds of the same commit, the first 1M rows of
# the Cohere set (base.fbin, corpus.jsonl, queries, gt-ip-k10-1M.ibin) in ~/bench-data/cohere-1m
# on the bench host. Then summarize.py over both hosts' result files, gathered in one directory.
# Usage: sweep.sh [shard counts...]
set -uo pipefail
PLEX=bertrand@192.168.1.124
SRC=~/Virtual_Machines/thoth-ng-6289138
OUT=~/Virtual_Machines/mzk2-11-results
W=~/Virtual_Machines/mzk2-11-work
API=http://192.168.1.124:8080/v1/tenants/default/collections
mkdir -p "$OUT" "$W"
echo "management-key-mzk2-11" > "$W/management.keys"
AUTH="Authorization: Bearer $(head -1 "$W/management.keys")"
DECL='"fields":{"text":{"text":{}},"cohort":{"filter":true},"embedding":{"vector":{"dims":1024,"metric":"inner_product"}}}'

srv() { ssh -o BatchMode=yes "$PLEX" "~/source/mzk2-11-srv.sh $*"; }
phase() { srv phase "$1"; echo "$(date -u +%T) $1"; }

counts=("$@")
[ ${#counts[@]} -eq 0 ] && counts=(1 2 4 8 16 32)
for N in "${counts[@]}"; do
  echo "=== $N Shards"
  sed -e "s|^dataset_dir:.*|dataset_dir: $HOME/bench-data/cohere-1m|" "$SRC/thoth-bench/config/api-cohere.yaml" > "$W/api-$N.yaml"
  cat >> "$W/api-$N.yaml" <<EOF
shards: $N
server:
  url: http://192.168.1.124:8080
  key_file: $W/management.keys
  tenant: default
EOF
  srv start "$N" || { echo "server $N did not start"; continue; }
  phase baseline; sleep 15

  curl -sf -X POST "$API" -H "$AUTH" -H 'content-type: application/json' \
    -d "{\"name\":\"probe\",\"shards\":$N,$DECL}" > /dev/null || echo "probe create failed"
  phase idle-empty; sleep 30
  srv threads "empty-$N"
  curl -sf -X DELETE "$API/probe" -H "$AUTH" > /dev/null || echo "probe drop failed"
  phase drop
  for _ in $(seq 120); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$API/probe" -H "$AUTH")" = 404 ] && break
    sleep 0.5
  done

  phase bench
  "$SRC/target/release/thoth-bench" --config "$SRC/thoth-bench/config/default.yaml" --workload api \
    --workload-config "$W/api-$N.yaml" --report "$OUT/report-$N.json" > "$OUT/bench-$N.log" 2>&1
  echo "bench exit $?"
  phase idle-data; sleep 60
  srv threads "data-$N"
  srv stop "$N"
done
echo SWEEP-DONE

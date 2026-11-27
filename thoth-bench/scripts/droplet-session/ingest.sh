#!/bin/bash
# ingest.sh <out dir> <shards> <docs> [recall nprobes, e.g. 32,64,128] [search seconds]
#   One thoth-bench api run: ingest <docs> into a new Collection `bench` (closed loop), wait until
#   searchable, recall@10 (the bench finds a truth file for <docs>; with nprobes, one recall@10
#   per value), then, with search seconds, its search mix (filtered included) for that long per
#   loop. Writes bench.yaml, run.json, ingest.log and phases into <out dir>.
# Env: REPO, BIN (thoth-bench's dir), SET (the MS MARCO API set), SERVER_URL, KEY_FILE;
#   INGEST_CLIENTS (6, as session 2). Takes no lock: session.sh holds the bench lock.
set -u
[ $# -ge 3 ] || { sed -n 2,8p "$0" >&2; exit 2; }
OUT=$1 SHARDS=$2 DOCS=$3 NPROBES=${4:-} SEARCH=${5:-0}
: "${REPO:?}" "${BIN:?}" "${SET:?}" "${SERVER_URL:?}" "${KEY_FILE:?}"
mkdir -p "$OUT"
cat > "$OUT/bench.yaml" <<YAML
shards: $SHARDS
dataset_dir: $SET
docs: $DOCS
dims: 1024
batch_docs: 2000
ingest:
  closed: { clients: ${INGEST_CLIENTS:-6}, docs: $DOCS }
  open: { rate: 10, duration: 0s, max_in_flight: 64 }
search:
  mix: { text: 1, vector: 1, hybrid: 1, filtered: 1 }
  closed: { clients: 8, duration: ${SEARCH}s }
  open: { rate: 20, duration: ${SEARCH}s, max_in_flight: 64 }
searchable_timeout: 10m
min_recall_at_10: 0.9
server:
  url: $SERVER_URL
  key_file: $KEY_FILE
  tenant: default
YAML
if [ -n "$NPROBES" ]; then echo "recall_nprobes: [$NPROBES]" >> "$OUT/bench.yaml"; fi
echo "ingest_start $(date +%s)" >> "$OUT/phases"
"$BIN/thoth-bench" --config "$REPO/thoth-bench/config/default.yaml" --workload api \
  --workload-config "$OUT/bench.yaml" --report "$OUT/run.json" > "$OUT/ingest.log" 2>&1
rc=$?
echo "ingest_end $(date +%s)" >> "$OUT/phases"
echo "exit $rc" >> "$OUT/ingest.log"
exit $rc

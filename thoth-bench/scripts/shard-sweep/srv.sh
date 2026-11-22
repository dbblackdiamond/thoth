#!/usr/bin/env bash
# thoth-ng-mzk2.11, the Server side, on plexsrv; the sweep on everest drives it over ssh.
#   srv.sh start N        a fresh thoth-server (engine defaults, API on the LAN) and its sampler
#   srv.sh phase NAME     labels the samples from now on
#   srv.sh threads LABEL  the Server's threads by name, into threads-LABEL.txt
#   srv.sh stop N         the data's size, then SIGTERM
#   srv.sh sample PID OUT (internal) one line a second: epoch, phase, threads, RSS KiB, open
#                         files, utime+stime ticks
set -uo pipefail
SRC=~/source/thoth-ng-6289138
OUT=~/source/mzk2-11-results
W=~/bench-work/mzk2-11
mkdir -p "$OUT" "$W"

case "$1" in
start)
  N=$2
  rm -rf "$W/data"
  echo "management-key-mzk2-11" > "$W/management.keys"
  : > "$W/document.keys"
  cat > "$W/server.yaml" <<EOF
engine: {}
server:
  data_dir: $W/data
  api_bind: 0.0.0.0:8080
  admin_bind: 127.0.0.1:8081
  max_collections_per_tenant: 4
  max_shards_per_collection: 64
  management_key_file: $W/management.keys
  document_key_file: $W/document.keys
EOF
  echo start > "$W/phase"
  setsid nohup "$SRC/target/release/thoth-server" "$W/server.yaml" > "$OUT/server-$N.log" 2>&1 < /dev/null &
  pid=$!
  echo "$pid" > "$W/server.pid"
  : > "$OUT/samples-$N.tsv"
  setsid nohup "$0" sample "$pid" "$OUT/samples-$N.tsv" > /dev/null 2>&1 < /dev/null &
  for _ in $(seq 120); do curl -sf http://127.0.0.1:8081/readyz > /dev/null && { echo ready; exit 0; }; sleep 0.5; done
  echo "not ready"; exit 1
  ;;
phase) echo "$2" > "$W/phase" ;;
threads)
  pid=$(cat "$W/server.pid")
  cat /proc/"$pid"/task/*/comm 2>/dev/null | sed 's/[0-9]*$//' | sort | uniq -c | sort -rn > "$OUT/threads-$2.txt"
  ;;
stop)
  N=$2
  pid=$(cat "$W/server.pid")
  du -sb "$W/data" | cut -f1 > "$OUT/data-bytes-$N.txt"
  echo stop > "$W/phase"
  kill -TERM "$pid"
  for _ in $(seq 120); do kill -0 "$pid" 2>/dev/null || { echo stopped; exit 0; }; sleep 0.5; done
  echo "still running"; exit 1
  ;;
sample)
  pid=$2 out=$3
  while kill -0 "$pid" 2>/dev/null; do
    status=$(cat /proc/"$pid"/status 2>/dev/null) || break
    threads=$(awk '/^Threads:/{print $2}' <<<"$status")
    rss=$(awk '/^VmRSS:/{print $2}' <<<"$status")
    fds=$(ls /proc/"$pid"/fd 2>/dev/null | wc -l)
    ticks=$(awk '{print $14 + $15}' /proc/"$pid"/stat 2>/dev/null)
    echo "$(date +%s) $(cat "$W/phase") $threads $rss $fds $ticks" >> "$out"
    sleep 1
  done
  ;;
esac

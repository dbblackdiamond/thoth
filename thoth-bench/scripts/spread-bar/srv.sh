#!/usr/bin/env bash
# thoth-ng-yyyx.25, the Servers' side: runs on the host the Nodes run on, called by run.sh there
# or over ssh. Everything it starts and stops is under the work directory W.
#   srv.sh W start BIN API_HOST PORT MEM_X IN_FLIGHT CORES...
#       one Node per core set (`taskset -c` syntax, e.g. 0-2), pinned when taskset exists, each
#       sized to its set (engine cpu.cores), given MEM_X times the engine's default read caches
#       and server.max_searches_in_flight IN_FLIGHT (0: the Server's default);
#       Node i listens at PORT+10(i-1) (API, on API_HOST), +1 (admin) and +2 (cluster), both on
#       loopback. Node 1 starts the cluster, the others join it. Prints each Node's API port.
#   srv.sh W node I BIN ADDR PORT MEM_X IN_FLIGHT MOVE_BPS CORES   (run.sh's HOSTS mode)
#       Node I alone, a cluster of one, in W/nodeI, its management and cluster keys read from
#       stdin ("<management> <cluster>"): API on ADDR:PORT and cluster listener on ADDR:PORT+2,
#       where the client and the other Nodes reach it, admin on loopback at PORT+1;
#       server.move_bytes_per_second MOVE_BPS and core set CORES as above, `-` for the defaults
#       (unpaced: 0). Prints its API port.
#   srv.sh W join ADDR  the Node joins the cluster of the Node whose cluster listener is ADDR
#   srv.sh W move COLLECTION SHARD DESTINATION   POST /cluster/moves; prints the placement
#   srv.sh W cpu        one line: epoch seconds, then each Node's CPU seconds (utime + stime)
#   srv.sh W placement  the first Node's GET /cluster/placement (nodes, metrics: the same calls)
#   srv.sh W size       each Node's data, KiB
#   srv.sh W pids       each Node's PID, one per line
#   srv.sh W key        the management key
#   srv.sh W stop       SIGTERM to each Node started (60 s, then SIGKILL); its data removed, the
#                       size kept in data_kib, its config and log kept
set -euo pipefail
W=$1 cmd=$2
shift 2

nodes() { ls -d "$W"/node* 2>/dev/null | sort -V; }
# The first Node's admin listener.
admin() { echo "127.0.0.1:$(($(cat "$(nodes | head -1)/api_port") + 1))"; }

# The PID in $1/pid if it is still a thoth-server, so a reused PID is never signalled.
alive() {
  local pid
  pid=$(cat "$1/pid" 2>/dev/null) || return 1
  ps -o comm= -p "$pid" 2>/dev/null | grep -q thoth-server && echo "$pid"
}

# The keys under W: management key $1, cluster key $2.
keys() {
  (umask 077; printf %s "$1" > "$W/management.keys"; printf %s "$2" > "$W/cluster.key"
   printf 'Authorization: Bearer %s\n' "$1" > "$W/auth.header")
  : > "$W/document.keys"
}

# Starts the Node of dir $1: API on $2:$3, cluster listener on $4:$3+2, admin on loopback at
# $3+1, core set $5 (`-`: not pinned, the engine sized to the host). Reads BIN, MEM_X,
# IN_FLIGHT and MOVE_BPS.
launch() {
  local d=$1 host=$2 api=$3 cluster=$4 cores=$5 n=0 pin=()
  mkdir -p "$d"
  if [ "$cores" != - ]; then
    n=$(awk -v s="$cores" 'BEGIN { n = split(s, p, ","); c = 0
      for (k = 1; k <= n; k++) { if (split(p[k], r, "-") == 2) c += r[2] - r[1] + 1; else c++ }
      print c }')
    command -v taskset > /dev/null && pin=(taskset -c "$cores")
  fi
  # The read caches scale with MEM_X; the working pools stay at the defaults (configuration.md
  # section 15: 1,408 MiB of pools, 832 of them these caches, in a 1,536 MiB budget).
  cat > "$d/config.yaml" <<EOF
engine:
  cpu:
    cores: $n
    max_searching_cores: ${SEARCH_TURNS:-0}
  memory:
    engine_budget_bytes: $((1536 + 832 * (MEM_X - 1)))Mi
    block_cache_bytes: $((192 * MEM_X))Mi
    block_dir_cache_bytes: $((80 * MEM_X))Mi
    frame_table_cache_bytes: $((16 * MEM_X))Mi
    projection_cache_bytes: $((16 * MEM_X))Mi
    lexicon_cache_bytes: $((64 * MEM_X))Mi
    filter_cache_bytes: $((16 * MEM_X))Mi
    ann_cache_bytes: $((96 * MEM_X))Mi
    ann_resident_bytes: $((288 * MEM_X))Mi
    query_bytes: $((64 * MEM_X))Mi
server:
  data_dir: $d/data
  api_bind: $host:$api
  admin_bind: 127.0.0.1:$((api + 1))
  cluster_bind: $cluster:$((api + 2))
  max_shards_per_collection: 32
  max_searches_in_flight: $IN_FLIGHT
  management_key_file: $W/management.keys
  document_key_file: $W/document.keys
  cluster_key_file: $W/cluster.key
EOF
  [ "${MOVE_BPS:--}" = - ] || echo "  move_bytes_per_second: $MOVE_BPS" >> "$d/config.yaml"
  # taskset execs the Server, so $! is the Server's PID.
  nohup ${pin[@]+"${pin[@]}"} "$BIN" "$d/config.yaml" > "$d/server.log" 2>&1 < /dev/null &
  echo $! > "$d/pid"
  echo "$api" > "$d/api_port"
}

# Waits until the Node of dir $1 answers ready.
ready() {
  local admin=$(($(cat "$1/api_port") + 1))
  for _ in $(seq 240); do
    curl -sf "http://127.0.0.1:$admin/readyz" > /dev/null && return 0
    [ -n "$(alive "$1")" ] || { echo "$1 stopped:" >&2; tail -5 "$1/server.log" >&2; exit 1; }
    sleep 0.5
  done
  echo "$1 not ready within 120 s" >&2
  exit 1
}

# POST $1 on the first Node's admin listener with JSON body $2; prints the answer, fails unless 200.
post() {
  local out status
  out=$(mktemp)
  status=$(curl -s -o "$out" -w '%{http_code}' -X POST "http://$(admin)$1" -H @"$W/auth.header" \
    -H 'content-type: application/json' -d "$2")
  cat "$out"
  rm -f "${out:?}"
  [ "$status" = 200 ] || { echo "$1 answered $status" >&2; exit 1; }
}

case "$cmd" in
start)
  BIN=$1 HOST=$2 PORT=$3 MEM_X=$4 IN_FLIGHT=$5 MOVE_BPS=-
  shift 5
  [ -z "$(for d in $(nodes); do alive "$d"; done)" ] || { echo "Nodes of $W still run: stop them first" >&2; exit 1; }
  rm -rf "${W:?}"
  mkdir -p "$W"
  keys "$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')" "$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
  i=0
  for cores in "$@"; do
    i=$((i + 1))
    launch "$W/node$i" "$HOST" $((PORT + 10 * (i - 1))) 127.0.0.1 "$cores"
  done
  for d in $(nodes); do ready "$d"; done
  # Node 1 is a cluster of one; each other Node joins it, on its own admin listener.
  first=$(($(cat "$W/node1/api_port") + 2))
  for d in $(nodes | tail -n +2); do
    admin=$(($(cat "$d/api_port") + 1))
    status=$(curl -s -o "$d/join.json" -w '%{http_code}' -X POST "http://127.0.0.1:$admin/cluster/join" \
      -H @"$W/auth.header" -H 'content-type: application/json' -d "{\"address\":\"127.0.0.1:$first\"}")
    [ "$status" = 200 ] || { echo "$d: join answered $status: $(cat "$d/join.json")" >&2; exit 1; }
  done
  want=$(nodes | wc -l)
  for _ in $(seq 120); do
    listed=$(curl -s "http://127.0.0.1:$((first - 1))/cluster/nodes" | grep -o '"cluster"' | wc -l)
    [ "$listed" -eq "$want" ] && { for d in $(nodes); do cat "$d/api_port"; done; exit 0; }
    sleep 0.5
  done
  echo "Node 1 lists $listed Nodes, not $want" >&2
  exit 1
  ;;
node)
  I=$1 BIN=$2 ADDR=$3 PORT=$4 MEM_X=$5 IN_FLIGHT=$6 MOVE_BPS=$7 CORES=$8
  [ -z "$(for d in $(nodes); do alive "$d"; done)" ] || { echo "Nodes of $W still run: stop them first" >&2; exit 1; }
  read -r mkey ckey || true
  [ -n "$ckey" ] || { echo "no keys on stdin" >&2; exit 2; }
  rm -rf "${W:?}"
  mkdir -p "$W"
  keys "$mkey" "$ckey"
  launch "$W/node$I" "$ADDR" "$PORT" "$ADDR" "$CORES"
  ready "$W/node$I"
  echo "$PORT"
  ;;
join) post /cluster/join "{\"address\":\"$1\"}" ;;
move) post /cluster/moves "{\"collection\":\"$1\",\"shard\":$2,\"destination\":\"$3\"}" ;;
cpu)
  t=$(date +%s.%N)
  case $t in *N) t=$(perl -MTime::HiRes=time -e 'printf "%.3f", time') ;; esac  # macOS date
  hz=$(getconf CLK_TCK)
  line=$t
  for d in $(nodes); do
    pid=$(alive "$d") || { line="$line nan"; continue; }
    if [ -r "/proc/$pid/stat" ]; then
      # Fields 14 and 15 (the command, field 2, holds no space).
      s=$(awk -v hz="$hz" '{ printf "%.2f", ($14 + $15) / hz }' "/proc/$pid/stat")
    else
      # macOS: [[hh:]mm:]ss.cc of user + system time.
      s=$(ps -o time= -p "$pid" | awk -F: '{ s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; printf "%.2f", s }')
    fi
    line="$line ${s:-nan}"
  done
  echo "$line"
  ;;
pids) for d in $(nodes); do alive "$d" || true; done ;;
placement | nodes) curl -sf "http://$(admin)/cluster/$cmd" ;;
metrics) curl -sf "http://$(admin)/metrics" ;;
size) for d in $(nodes); do du -sk "$d/data" | cut -f1; done ;;
key) cat "$W/management.keys" ;;
stop)
  for d in $(nodes); do
    pid=$(alive "$d") && kill -TERM "$pid"
  done
  for _ in $(seq 120); do
    [ -z "$(for d in $(nodes); do alive "$d"; done)" ] && break
    sleep 0.5
  done
  for d in $(nodes); do
    pid=$(alive "$d") && { echo "$d: no exit 60 s after SIGTERM, SIGKILL" >&2; kill -KILL "$pid"; }
    # At 10M a setup's data is ~30 GB: its size is kept, the data is not.
    if [ -f "$d/pid" ]; then
      du -sk "$d/data" 2> /dev/null | cut -f1 > "$d/data_kib"
      rm -rf "${d:?}/data" "${d:?}/pid"
    fi
  done
  ;;
*) echo "unknown command $cmd" >&2; exit 2 ;;
esac

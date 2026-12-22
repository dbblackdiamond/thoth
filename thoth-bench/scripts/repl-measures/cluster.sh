#!/usr/bin/env bash
# thoth-ng-5eyq.15: the Nodes of one measurement on this host, every one under the work
# directory W. bash 3.2 (macOS) and 5 (Linux).
#   cluster.sh W start N        N Nodes, each in W/nodeI with its own data dir and ports: API
#                               on loopback at PORT+10(I-1), admin +1, cluster listener +2.
#                               N=1: one Node with no cluster key, alone (this checkout's binary
#                               serving a Collection of one copy); N>1: Node 1 starts the cluster
#                               and the others join it. W is made afresh, with a .repl-measures
#                               marker; an existing W without it is refused. Prints nothing.
#   cluster.sh W restart I      Node I again, on its config and data, once ready
#   cluster.sh W kill I...      SIGKILL to those Nodes together (a crash), returning once gone
#   cluster.sh W term I         SIGTERM to Node I (a planned stop: it hands its Primary
#                               Replicas over), once it is gone (60 s, then SIGKILL)
#   cluster.sh W pause I        SIGSTOP to Node I (a hung Node); resume I: SIGCONT
#                               kill, term, pause and resume print the Unix time (seconds, to
#                               the ms) just before the first signal is sent: when it happened
#   cluster.sh W create NAME SHARDS DATA_REPLICAS [SEARCH_REPLICAS]
#                               the Collection NAME (fields text, cohort and an `embedding` of
#                               DIMS dims, as the api workload declares them), sent until
#                               answered 200 or 201 (a replicated create answers 503 until each
#                               Shard's group has a Primary Replica)
#   cluster.sh W drop NAME      drops it, and waits until it is gone (404)
#   cluster.sh W roles NAME     one line per Node of Shard 0 of NAME: I, its id, `primary`,
#                               `data` or `search-only` (`one` for a Shard of one Replica). A
#                               Collection of one Shard: the Primary Replica is the Node whose
#                               /metrics counts one; asked of any Node that answers, until
#                               exactly one Node does (60 s), else it fails
#   cluster.sh W primary NAME   the I of Shard 0's Primary Replica, as roles finds it
#   cluster.sh W url I...       the API URLs of those Nodes, comma-separated (all: every Node)
#   cluster.sh W admin I        Node I's admin URL
#   cluster.sh W id I           Node I's id
#   cluster.sh W pid I          Node I's PID, if it runs; pids: each Node's, `I PID` per line
#   cluster.sh W key            the management key file's path
#   cluster.sh W stop           SIGTERM to every Node started (60 s, then SIGKILL); data kept
#   cluster.sh W clean          stop, then remove W, only if it holds the .repl-measures marker
# Env: BIN (thoth-server; default target/release/thoth-server of this checkout), PORT (18080),
# DIMS (the `embedding` field of `create`, 1024), SERVER_YAML and ENGINE_YAML (lines added
# under `server:` and `engine:` of every Node's config, e.g. SERVER_YAML='replication_heartbeat:
# 2s'), CORES (core sets, one per Node in turn, `taskset -c` syntax, e.g. "0-2 3-5 6-8 9-11":
# each Node pinned and its engine sized to its set; unset: unpinned, each engine sized to the
# host). Signals go only to the PIDs this script started, checked to be a thoth-server.
set -euo pipefail
W=$1 cmd=$2
shift 2
here=$(cd "$(dirname "$0")" && pwd)
BIN=${BIN:-$here/../../../target/release/thoth-server}
PORT=${PORT:-18080}
DIMS=${DIMS:-1024}

nodes() { ls -d "$W"/node* 2> /dev/null | sed 's/.*node//' | sort -n | sed "s|^|$W/node|"; }
api_port() { echo $((PORT + 10 * ($1 - 1))); }
admin_url() { echo "http://127.0.0.1:$(($(api_port "$1") + 1))"; }
api_url() { echo "http://127.0.0.1:$(api_port "$1")"; }

# The PID in $1/pid if it is still a thoth-server, so a reused PID is never signalled.
alive() {
  local pid
  pid=$(cat "$1/pid" 2> /dev/null) || return 1
  ps -o comm= -p "$pid" 2> /dev/null | grep -q thoth-server && echo "$pid"
}

# More open files than the default 1,024: a Node of 500 Replicas holds a few thousand.
raise_fds() {
  local hard
  hard=$(ulimit -Hn)
  if [ "$hard" = unlimited ]; then ulimit -n 65536 2> /dev/null || true; else ulimit -n "$hard"; fi
}

# Writes Node $1's config, then starts it.
launch() {
  local i=$1 d=$W/node$1 n=0 pin=() cores=-
  mkdir -p "$d"
  if [ -n "${CORES:-}" ]; then
    # shellcheck disable=SC2086
    set -- $CORES
    shift $(((i - 1) % $#))
    cores=$1
    n=$(awk -v s="$cores" 'BEGIN { n = split(s, p, ","); c = 0
      for (k = 1; k <= n; k++) { if (split(p[k], r, "-") == 2) c += r[2] - r[1] + 1; else c++ }
      print c }')
    command -v taskset > /dev/null && pin=(taskset -c "$cores")
  fi
  local port
  port=$(api_port "$i")
  {
    echo "engine:"
    echo "  cpu:"
    echo "    cores: $n"
    [ -z "${ENGINE_YAML:-}" ] || printf '%s\n' "$ENGINE_YAML" | sed 's/^/  /'
    echo "server:"
    echo "  data_dir: $d/data"
    echo "  api_bind: 127.0.0.1:$port"
    echo "  admin_bind: 127.0.0.1:$((port + 1))"
    echo "  max_shards_per_collection: 1024"
    echo "  max_collections_per_tenant: 64"
    echo "  management_key_file: $W/management.keys"
    echo "  document_key_file: $W/document.keys"
    if [ "$(nodes | wc -l)" -gt 1 ] || [ "$i" -gt 1 ]; then
      echo "  cluster_bind: 127.0.0.1:$((port + 2))"
      echo "  cluster_key_file: $W/cluster.key"
    fi
    [ -z "${SERVER_YAML:-}" ] || printf '%s\n' "$SERVER_YAML" | sed 's/^/  /'
  } > "$d/config.yaml"
  echo ${pin[@]+"${pin[@]}"} > "$d/pin"
  run "$i"
}

# Starts Node $1 on its config, pinned as it was first (its `pin` file: empty, or taskset -c S).
run() {
  local d=$W/node$1
  # shellcheck disable=SC2046
  set -- $(cat "$d/pin" 2> /dev/null)
  raise_fds
  # taskset execs the Server, so $! is the Server's PID.
  nohup "$@" "$BIN" "$d/config.yaml" >> "$d/server.log" 2>&1 < /dev/null &
  echo $! > "$d/pid"
}

# Waits until Node $1 answers ready (600 s: a Node of 500 Replicas opens them all first).
ready() {
  local d=$W/node$1
  for _ in $(seq 1200); do
    curl -sf --max-time 2 "$(admin_url "$1")/readyz" > /dev/null && return 0
    [ -n "$(alive "$d")" ] || { echo "node$1 stopped:" >&2; tail -5 "$d/server.log" >&2; exit 1; }
    sleep 0.5
  done
  echo "node$1 not ready within 600 s" >&2
  exit 1
}

now() { python3 -I -c 'import time; print("%.3f" % time.time())'; }

# Signals Nodes $3... with $1, printing the time just before, then waits up to $2 half-seconds
# for each to be gone; fails if one is still there. $2 = 0: no wait.
signal() {
  local sig=$1 wait=$2 i pids=""
  shift 2
  for i in "$@"; do pids="$pids $(alive "$W/node$i")" || { echo "node$i does not run" >&2; return 1; }; done
  now
  # shellcheck disable=SC2086
  kill "-$sig" $pids
  [ "$wait" != 0 ] || return 0
  for i in "$@"; do
    for _ in $(seq "$wait"); do
      alive "$W/node$i" > /dev/null || continue 2
      sleep 0.5
    done
    return 1
  done
}

# curl with the management key: method $1, URL $2, optional body $3. Prints the body, then the
# status on its own last line (000: no answer within 40 s, past a request's 30 s deadline).
call() {
  curl -s --max-time 40 -w '\n%{http_code}' -X "$1" "$2" -H "Authorization: Bearer $(cat "$W/management.keys")" \
    -H 'content-type: application/json' ${3:+-d "$3"} || true
}

# Reads JSON on stdin and prints what the Python expression $1 makes of it (`j` is the value).
json() { python3 -I -c "import json, sys; j = json.load(sys.stdin); $1"; }

# The I of the first Node that runs and answers ready within 2 s (a killed or SIGSTOPped Node
# does not), so no command depends on Node 1.
up() {
  local d
  for d in $(nodes); do
    alive "$d" > /dev/null && curl -sf --max-time 2 "$(admin_url "${d##*node}")/readyz" > /dev/null &&
      { echo "${d##*node}"; return 0; }
  done
  echo "no Node of $W answers" >&2
  return 1
}

collections() { local i; i=$(up) || return 1; echo "$(api_url "$i")/v1/tenants/default/collections"; }

# Refuses to delete W unless cluster.sh made it.
owned() {
  [ -e "$W/.repl-measures" ] || { echo "$W has no .repl-measures marker: not made by cluster.sh start, not deleted" >&2; exit 1; }
}

case "$cmd" in
start)
  N=$1
  [ -z "$(for d in $(nodes); do alive "$d"; done)" ] || { echo "Nodes of $W still run: stop them first" >&2; exit 1; }
  [ -x "$BIN" ] || { echo "no thoth-server at $BIN: build it (cargo build --release) or set BIN" >&2; exit 2; }
  # Another listener on these ports, HTTP or not, would take this one's place.
  ports=""
  for i in $(seq "$N"); do ports="$ports $(api_port "$i") $(($(api_port "$i") + 1)) $(($(api_port "$i") + 2))"; done
  # shellcheck disable=SC2086
  python3 -I -c '
import socket, sys
for p in sys.argv[1:]:
    try:
        socket.create_connection(("127.0.0.1", int(p)), timeout=0.5).close()
    except OSError:
        continue
    sys.exit("port %s is in use: stop what listens there, or set PORT" % p)' $ports
  if [ -e "$W" ] && [ -n "$(ls -A "$W")" ]; then owned; fi
  rm -rf "${W:?}"
  mkdir -p "$W"
  : > "$W/.repl-measures"
  (umask 077
    od -An -tx1 -N32 /dev/urandom | tr -d ' \n' > "$W/management.keys"
    od -An -tx1 -N32 /dev/urandom | tr -d ' \n' > "$W/cluster.key")
  : > "$W/document.keys"
  for i in $(seq "$N"); do mkdir -p "$W/node$i"; done
  for i in $(seq "$N"); do launch "$i"; done
  for i in $(seq "$N"); do ready "$i"; done
  [ "$N" -gt 1 ] || exit 0
  # Each other Node joins Node 1's cluster, through its own admin listener.
  for i in $(seq 2 "$N"); do
    out=$(call POST "$(admin_url "$i")/cluster/join" "{\"address\":\"127.0.0.1:$(($(api_port 1) + 2))\"}")
    [ "$(echo "$out" | tail -1)" = 200 ] || { echo "node$i: join answered: $out" >&2; exit 1; }
  done
  for _ in $(seq 240); do
    listed=$(curl -s --max-time 2 "$(admin_url 1)/cluster/nodes" | json 'print(len(j["nodes"]))' 2> /dev/null || echo 0)
    [ "$listed" -eq "$N" ] && exit 0
    sleep 0.5
  done
  echo "node1 lists $listed Nodes, not $N" >&2
  exit 1
  ;;
restart)
  [ -z "$(alive "$W/node$1" || true)" ] || { echo "node$1 still runs" >&2; exit 1; }
  run "$1"
  ready "$1"
  ;;
kill) signal KILL 20 "$@" ;;
term) signal TERM 120 "$1" || signal KILL 20 "$1" > /dev/null ;;
pause) signal STOP 0 "$1" ;;
resume) signal CONT 0 "$1" ;;
create)
  name=$1 shards=$2 dr=$3 sr=${4:-}
  body="{\"name\":\"$name\",\"shards\":$shards,\"fields\":{\"text\":{\"text\":{}},\"cohort\":{\"filter\":true},\"embedding\":{\"vector\":{\"dims\":$DIMS,\"metric\":\"inner_product\"}}}"
  [ "$dr" -le 1 ] || body="$body,\"data_replicas\":$dr"
  [ -z "$sr" ] || body="$body,\"search_replicas\":$sr"
  body="$body}"
  # Up to 20 min: 500 groups electing at once take a while, each try a request deadline.
  for _ in $(seq 120); do
    out=$(call POST "$(collections)" "$body")
    case $(echo "$out" | tail -1) in
    200 | 201) exit 0 ;;
    503 | 504) sleep 2 ;;
    *) echo "create $name answered: $out" >&2; exit 1 ;;
    esac
  done
  echo "create $name: no answer 200 or 201 within 20 min: $out" >&2
  exit 1
  ;;
drop)
  out=$(call DELETE "$(collections)/$1")
  case $(echo "$out" | tail -1) in 200 | 202 | 204 | 404) ;; *) echo "drop $1 answered: $out" >&2; exit 1 ;; esac
  for _ in $(seq 600); do
    [ "$(call GET "$(collections)/$1" | tail -1)" = 404 ] && exit 0
    sleep 0.5
  done
  echo "$1 still listed 300 s after its drop" >&2
  exit 1
  ;;
id) curl -sf --max-time 5 "$(admin_url "$(up)")/cluster/nodes" | json "
port = '$(api_port "$1")'
print([n['id'] for n in j['nodes'] if (n['api'] or '').endswith(':' + port)][0])" ;;
roles | primary)
  name=$1 out="" primaries=0
  for _ in $(seq 30); do
    i=$(up) || exit 1
    a=$(admin_url "$i")
    # Per Node: its API port, id and role in Shard 0 of NAME, from the placement and node list.
    if listing=$( (curl -sf --max-time 5 "$a/cluster/placement" && curl -sf --max-time 5 "$a/cluster/nodes") |
      python3 -I -c '
import json, sys
text, decode = sys.stdin.read(), json.JSONDecoder().raw_decode
placement, end = decode(text)
listed, _ = decode(text[end:].lstrip())
s = [c for c in placement["collections"] if c["name"] == sys.argv[1]][0]["shards"][0]
data, searchers = s.get("data_replicas", []), s.get("search_only_replicas", {})
for n in listed["nodes"]:
    i = n["id"]
    role = "data" if i in data else "search-only" if i in searchers else "one" if i in s["placement"] else "none"
    print((n["api"] or "-").rsplit(":", 1)[-1], i, role)' "$name"); then
      out="" primaries=0
      for d in $(nodes); do
        i=${d##*node}
        set -- $(echo "$listing" | awk -v p="$(api_port "$i")" '$1 == p { print $2, $3 }') - none
        id=$1 role=$2 primary=0
        if alive "$d" > /dev/null; then
          primary=$(curl -s --max-time 2 "$(admin_url "$i")/metrics" | awk '$1 == "thoth_replication_primary_replicas" { print $2 + 0 }')
        fi
        if [ "$role" = data ] && [ "${primary:-0}" != 0 ]; then role=primary primaries=$((primaries + 1)); fi
        out="$out$i $id $role
"
      done
      [ "$primaries" -ne 1 ] || break
    fi
    sleep 2
  done
  [ "$primaries" -eq 1 ] || { echo "Shard 0 of $name: $primaries Nodes report a Primary Replica, not 1, for 60 s (roles needs a Collection of one Shard)" >&2; exit 1; }
  case $cmd in
  roles) printf '%s' "$out" ;;
  primary) printf '%s' "$out" | awk '$3 == "primary" { print $1 }' ;;
  esac
  ;;
url)
  [ "$1" = all ] && set -- $(nodes | sed 's/.*node//')
  for i in "$@"; do printf '%s\n' "$(api_url "$i")"; done | paste -sd, -
  ;;
admin) admin_url "$1" ;;
pid) alive "$W/node$1" ;;
pids) for d in $(nodes); do pid=$(alive "$d") && echo "${d##*node} $pid"; done || true ;;
key) echo "$W/management.keys" ;;
stop | clean)
  for d in $(nodes); do pid=$(alive "$d") && { kill -CONT "$pid"; kill -TERM "$pid"; }; done
  for _ in $(seq 120); do
    [ -z "$(for d in $(nodes); do alive "$d"; done)" ] && break
    sleep 0.5
  done
  for d in $(nodes); do
    pid=$(alive "$d") && { echo "${d##*/}: no exit 60 s after SIGTERM, SIGKILL" >&2; kill -KILL "$pid"; }
  done
  if [ "$cmd" = clean ] && [ -e "$W" ]; then owned; rm -rf "${W:?}"; fi
  ;;
*) echo "unknown command $cmd" >&2; exit 2 ;;
esac

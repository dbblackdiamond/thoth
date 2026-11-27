#!/bin/bash
# restart.sh <new|base> <config> <data dir> <wipe yes|no> <drop caches yes|no> [Property=value ...] [-- VAR=value ...]
#   Restarts thoth-server with binary thoth-server-<new|base>, $ETC/<config>.yaml and the data in
#   $VAR/<data dir> (linked as the configs' data_dir), under a drop-in carrying each unit
#   property and env var given, one argument each. Checks the cgroup applied CPUQuota and MemoryMax.
#   e.g. restart.sh new k8s-s6 d10-4s no yes MemoryMax=8G CPUQuota=800%
#        restart.sh new c16 d10-1s no no -- THOTH_MALLOC_TRIM_EVERY=0
# restart.sh stop | key | identity: stop the Server; print the management key; print the host
#   and the binaries' commits.
set -euo pipefail
. "$(dirname "$0")/common.sh"
case ${1:-} in
  stop) "${SC[@]}" stop thoth-server 2>/dev/null || true; exit 0 ;;
  key) head -1 "$ETC/keys/management.keys"; exit 0 ;;
  identity) cat "$BIN_DIR/VERSIONS"; uname -a; lscpu; nproc; free -g; df -h "$VAR" 2>/dev/null || df -h /; exit 0 ;;
esac
[ $# -ge 5 ] || { sed -n 2,10p "$0" >&2; exit 2; }
WHICH=$1 NAME=$2 DATA=$3 WIPE=$4 DROP=$5; shift 5
BIN=$BIN_DIR/thoth-server-$WHICH; CONF=$ETC/$NAME.yaml
[ -x "$BIN" ] || { echo "no binary $BIN" >&2; exit 1; }
[ -f "$CONF" ] || { echo "no config $CONF" >&2; exit 1; }
case $DATA in ''|*/*|.*) echo "bad data dir name '$DATA'" >&2; exit 1 ;; esac
PROPS=(); ENVS=()
while [ $# -gt 0 ] && [ "$1" != -- ]; do
  [[ $1 =~ ^[A-Za-z]+=[^[:space:]]+$ ]] || { echo "bad unit property '$1'" >&2; exit 1; }
  PROPS+=("$1"); shift
done
[ "${1:-}" = -- ] && shift
for e in "$@"; do [[ $e =~ ^[A-Za-z_][A-Za-z0-9_]*= ]] || { echo "bad env '$e'" >&2; exit 1; }; ENVS+=("$e"); done

"${SC[@]}" stop thoth-server || true
"${SC[@]}" reset-failed thoth-server 2>/dev/null || true
# The configs' data_dir is $VAR/data: point it at the chosen dir.
if [ -e "$VAR/data" ] && [ ! -L "$VAR/data" ]; then echo "$VAR/data is not a link: move it away" >&2; exit 1; fi
if [ "$WIPE" = yes ]; then rm -rf "${VAR:?}/$DATA"; fi
mkdir -p "$VAR/$DATA"
[ -z "$P" ] && chown thoth:thoth "$VAR/$DATA"
ln -sfn "$DATA" "$VAR/data"

mkdir -p "$UNIT_DIR/thoth-server.service.d"
{
  echo "[Service]"; echo "ExecStart="; echo "ExecStart=$BIN $CONF"
  echo "MemoryMax=infinity"; echo "CPUQuota="
  for p in ${PROPS[@]+"${PROPS[@]}"}; do echo "$p"; done
  for e in ${ENVS[@]+"${ENVS[@]}"}; do echo "Environment=\"$e\""; done
} > "$UNIT_DIR/thoth-server.service.d/run.conf"
"${SC[@]}" daemon-reload
if [ "$DROP" = yes ]; then
  if [ -z "$P" ]; then sync; echo 3 > /proc/sys/vm/drop_caches; else echo "drop caches skipped: not root" >&2; fi
fi
"${SC[@]}" start thoth-server
for _ in $(seq 1 1200); do curl -sf "$ADMIN/readyz" >/dev/null && break; sleep 0.5; done
if ! curl -sf "$ADMIN/readyz" >/dev/null; then
  echo "not ready" >&2; "${JC[@]}" -u thoth-server -n 30 --no-pager >&2 || true; exit 1
fi

# What the cgroup applied: session 2 once lost CPUQuota to word splitting and ran unlimited.
CG=${CGROUP_ROOT:-/sys/fs/cgroup}$("${SC[@]}" show -p ControlGroup --value thoth-server)
cpu_max=$(cat "$CG/cpu.max" 2>/dev/null || echo absent); mem_max=$(cat "$CG/memory.max" 2>/dev/null || echo absent)
for p in ${PROPS[@]+"${PROPS[@]}"}; do
  case $p in
    CPUQuota=*) case $cpu_max in absent|max*) echo "$p not applied: cpu.max $cpu_max" >&2; exit 1 ;; esac ;;
    MemoryMax=*) case $mem_max in absent|max) echo "$p not applied: memory.max $mem_max" >&2; exit 1 ;; esac ;;
  esac
done
echo "ready $(date -u +%FT%TZ): $(grep "^$WHICH " "$BIN_DIR/VERSIONS" || echo "$WHICH") $NAME data=$DATA wipe=$WIPE drop=$DROP" \
  "props=[${PROPS[*]-}] env=[${ENVS[*]-}] cpu.max=[$cpu_max] memory.max=[$mem_max]"

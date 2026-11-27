#!/bin/bash
# samplers.sh <dir> start | stop | perf <seconds>, on the Server host.
#   start: detached samplers of the running Server into <dir>: proc.log (1 s: /proc/stat, PSI,
#          VmRSS, the process's io, the data disk, eth0/eth1, every thread's stat) and
#          metrics.log (5 s: /metrics, /stats).
#   stop:  ends them, then writes server-warn.log (the journal's WARN/ERROR lines since start).
#   perf:  perf record of the Server for <seconds>; perf-symbols.txt and perf-dso.txt in <dir>.
# DISK: the data disk's name in /proc/diskstats (default: the one holding the data, else vda).
set -u
. "$(dirname "$0")/common.sh"
D=$1; mkdir -p "$D"
PID=$("${SC[@]}" show -p MainPID --value thoth-server)
case $2 in
start)
  pkill -f 'samplers\.sh .* run$' 2>/dev/null   # a killed session's samplers would run on
  rm -f "$D/stop"; date +%s > "$D/samplers.start"
  setsid nohup bash "$0" "$D" run > /dev/null 2>&1 < /dev/null &
  ;;
run)
  echo $$ > "$D/samplers.pid"
  if [ -z "${DISK:-}" ]; then
    # A partition's disk (vda1 -> vda); an LVM or dm volume has no parent: its own name (dm-0).
    src=$(findmnt -no SOURCE -T "$VAR" 2>/dev/null)
    DISK=$(lsblk -no pkname "$src" 2>/dev/null | head -1)
    DISK=${DISK:-$(lsblk -no kname "$src" 2>/dev/null | head -1)}
    DISK=${DISK:-vda}
  fi
  ( while [ ! -e "$D/stop" ]; do
      echo "@ $(date +%s) $(cut -d' ' -f1 /proc/uptime)"; head -1 /proc/stat; cat /proc/pressure/io /proc/pressure/cpu 2>/dev/null
      grep VmRSS "/proc/$PID/status"; grep -E "^(rchar|wchar|syscr|syscw|write_bytes|read_bytes)" "/proc/$PID/io"
      grep -E " $DISK " /proc/diskstats; grep -E "eth[01]:" /proc/net/dev
      cat "/proc/$PID"/task/*/stat 2>/dev/null; sleep 1
    done ) > "$D/proc.log" 2>&1 &
  ( while [ ! -e "$D/stop" ]; do
      echo "@ $(date +%s)"; curl -s --max-time 3 "$ADMIN/metrics" | grep -v '^#'
      echo "STATS $(curl -s --max-time 3 "$ADMIN/stats")"; sleep 5
    done ) > "$D/metrics.log" 2>&1 &
  wait
  rm -f "$D/samplers.pid"
  ;;
stop)
  touch "$D/stop"
  for _ in $(seq 1 30); do [ -e "$D/samplers.pid" ] || break; sleep 0.5; done
  "${JC[@]}" -u thoth-server --since "@$(cat "$D/samplers.start")" --no-pager -o short-iso 2>/dev/null \
    | grep -E 'WARN|ERROR|malloc trimmer' | tail -200 > "$D/server-warn.log"
  rm -f "$D/stop" "$D/samplers.start"
  ;;
perf)
  T=$(mktemp -d)
  perf record -F 999 -p "$PID" -o "$T/perf.data" -- sleep "$3" 2> "$D/perf.err"
  perf report -i "$T/perf.data" --stdio --no-children --sort dso,symbol --percent-limit 0.2 > "$D/perf-symbols.txt" 2>/dev/null
  perf report -i "$T/perf.data" --stdio --no-children --sort dso > "$D/perf-dso.txt" 2>/dev/null
  rm -rf "$T"
  ;;
*) sed -n 2,9p "$0" >&2; exit 2 ;;
esac

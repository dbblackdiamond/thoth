#!/usr/bin/env bash
# One baseline soak (thoth-ng-cw3p), the same on any Linux host: soak-profile.sh on the default
# budget, one Shard, linger 15m, plus the samplers the plexsrv runs had: perf of the gate window
# (30 s at 7/8 of the docs), open fds and threads every 10 s, and from the first doc acked to
# the end iostat every 1 s (iostat1.log) and a 1 s /proc sampler (sys1.csv: vmstat, PSI totals,
# meminfo; whole run since thoth-ng-hgf0, so a stall anywhere has its second). Records machine.txt, env.txt, ulimit.txt, disk.txt (DATA's disk as
# iostat names it, for soak-tools/); leaves RESULTS.tgz;
# deletes DATA. Then prints gw.py and post.py (soak-tools/) on RESULTS, run read-only from /.
#
# Usage, from anywhere in a clone: thoth-bench/scripts/baseline.sh DOCS RESULTS DATA [PROFILE]
#   DOCS: 10M, 20M, 40M or a plain count. RESULTS: new dir for the results. DATA: the data dir,
#   missing or empty, on the disk to measure (not tmpfs). PROFILE: balanced, write or read, the 128 GiB
#   droplet's 32 GiB engine (config/droplet-32g-PROFILE.yaml) and workload (config/soak-*.yaml);
#   without it, $CONFIG (default.yaml if unset) and the soak's default workload, as on plexsrv.
# Raises the soft open-file limit to the hard one (the Engine does not raise it) and refuses to run
# when that is under 20,000 or DATA's disk has less than 8 KB free per doc. Run one at a time, e.g.:
#   flock -x /tmp/thoth-bench.lock thoth-bench/scripts/baseline.sh 40M ~/r/x /mnt/d/x
# Host setup (packages, Rust, perf permission): baseline-setup.sh.
set -u
docs=${1:?usage: baseline.sh DOCS RESULTS DATA}
case $docs in *M) docs=$((${docs%M} * 1000000)) ;; esac
[[ $docs =~ ^[1-9][0-9]*$ ]] || { echo "DOCS must be a count or NM, got $1" >&2; exit 2; }
out=${2:?usage: baseline.sh DOCS RESULTS DATA}
data=${3:?usage: baseline.sh DOCS RESULTS DATA}
profile=${4:-}
case $profile in '' | balanced | write | read) ;; *) echo "PROFILE must be balanced, write or read, got $profile" >&2; exit 2 ;; esac
ulimit -n "$(ulimit -Hn)"
nofile=$(ulimit -n)
if [ "$nofile" != unlimited ] && [ "$nofile" -lt 20000 ]; then
  echo "open-file hard limit $nofile < 20000: raise it (limits.conf / systemd LimitNOFILE) before running" >&2
  exit 2
fi
[ -e "$out" ] && { echo "RESULTS $out exists" >&2; exit 2; }
mkdir -p "$data" && data=$(cd "$data" && pwd) || exit 1
[ -z "$(ls -A "$data")" ] || { echo "DATA $data is not empty" >&2; exit 2; }
# shortcut: 8 KB/doc = the 20M/23M peaks (6.0-6.5 KB/doc, during the tier-3 merge) plus merge
# headroom at 40M; revisit once a 40M footprint.csv exists.
need_kb=$((docs * 8))
free_kb=$(df -Pk "$data" | awk 'NR == 2 {print $4}')
if [ "$free_kb" -lt "$need_kb" ]; then
  echo "DATA disk has $((free_kb / 1048576)) GiB free, $((need_kb / 1048576)) GiB needed for $docs docs" >&2
  exit 2
fi
mkdir -p "$out" && out=$(cd "$out" && pwd) || exit 1
cd "$(dirname "$0")/../.." || exit 1
repo=$(pwd)

config=${CONFIG:-thoth-bench/config/default.yaml}
# WORKLOAD=path adds a workload to $CONFIG without a PROFILE (a profile's workload on a smaller host).
workload=${WORKLOAD:-}
if [ -n "$profile" ]; then
  config=thoth-bench/config/droplet-32g-$profile.yaml
  workload=thoth-bench/config/soak-$([ "$profile" = balanced ] && echo balanced || echo "$profile-heavy").yaml
fi
echo "$nofile" >"$out/ulimit.txt"
# The whole disk (iostat shows no partitions) or the dm device under DATA; soak-tools/hm.py disk().
src=$(findmnt -no SOURCE --target "$data")
lsblk -ndo TYPE,KNAME,PKNAME "${src%%[*}" | awk '{print ($1 == "part" ? $3 : $2)}' >"$out/disk.txt"
env | grep '^THOTH_' >"$out/env.txt"
cp "$config" "$out/engine-config.yaml"
{ echo 'linger: 15m'; [ -z "$workload" ] || cat "$workload"; } >"$out/extra.yaml" || exit 1
{
  echo "baseline.sh $docs $out $data, $(date '+%F %T %Z')"
  echo "data disk: $((free_kb / 1048576)) GiB free, $((need_kb / 1048576)) GiB needed"
  findmnt -T "$data"
  sysctl vm.dirty_ratio vm.dirty_background_ratio vm.dirty_bytes vm.dirty_background_bytes \
    vm.dirty_expire_centisecs vm.dirty_writeback_centisecs vm.swappiness vm.vfs_cache_pressure
  echo "THP enabled: $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
  echo "THP defrag: $(cat /sys/kernel/mm/transparent_hugepage/defrag)"
  command -v perf || echo "perf: not installed, no CPU profiles"
  command -v iostat || echo "iostat: not installed (sysstat), no disk stats"
} >"$out/host.txt" 2>&1
rm -f "$out/.ended"

bench_pid() {
  local pid=
  until [ -n "$pid" ]; do
    [ -e "$out/.ended" ] && return 1
    sleep 5
    pid=$(pgrep -f "target/release/thoth-bench .*--data-dir $data" | head -1)
  done
  echo "$pid"
}
at_docs() { # waits until soak.csv's docs_acked >= $1; fails once the soak ended
  until tail -1 "$out/soak.csv" 2>/dev/null | awk -F, -v at="$1" '$3 + 0 >= at {f = 1} END {exit !f}'; do
    [ -e "$out/.ended" ] && return 1
    sleep 2
  done
}
# perf record -p sometimes attaches with 0 samples (thoth-ng-qqcm): retry every 2 s, up to 10 times.
gate_profile() {
  command -v perf >/dev/null || return
  local pid try
  pid=$(bench_pid) || return
  at_docs $((docs / 8 * 7)) || return
  tail -1 "$out/soak.csv" | cut -d, -f1-3 >>"$out/gate-profile.log"
  for try in 1 2 3 4 5 6 7 8 9 10; do
    [ "$try" -gt 1 ] && sleep 2
    kill -0 "$pid" 2>/dev/null || return
    perf record -F 499 -g -p "$pid" -o "$out/perf-gate.data" -- sleep 30 >"$out/perf-gate.log" 2>&1
    echo "$(date '+%F %T') try $try perf exit $?" >>"$out/gate-profile.log"
    [ -n "$(perf script -i "$out/perf-gate.data" -F comm 2>/dev/null | head -1)" ] && break
  done
  tail -1 "$out/soak.csv" | cut -d, -f1-3 >>"$out/gate-profile.log"
}
fd_sampler() {
  local pid
  pid=$(bench_pid) || return
  echo "elapsed_s,docs_acked,fds,threads"
  while kill -0 "$pid" 2>/dev/null; do
    echo "$(tail -1 "$out/soak.csv" 2>/dev/null | cut -d, -f2,3),$(ls /proc/"$pid"/fd 2>/dev/null | wc -l),$(awk '/^Threads:/{print $2}' /proc/"$pid"/status 2>/dev/null)"
    sleep 10
  done
}
# Each 1 s line: epoch, soak.csv's last elapsed_s and docs_acked, /proc/vmstat counters
# (allocstall = sum of allocstall_*), PSI totals (us) and meminfo (kB).
sys_sampler() {
  at_docs 1 || return
  S_TIME_FORMAT=ISO iostat -dxmt 1 >"$out/iostat1.log" 2>&1 &
  local io=$!
  echo "epoch,elapsed_s,docs_acked,allocstall,pgscan_direct,pgsteal_direct,pgscan_kswapd,nr_dirty,nr_writeback,pgmajfault,pswpin,pswpout,workingset_refault_file,compact_stall,psi_mem_some_us,psi_mem_full_us,psi_io_some_us,psi_io_full_us,dirty_kb,writeback_kb,memfree_kb,swapfree_kb" >"$out/sys1.csv"
  while [ ! -e "$out/.ended" ]; do
    printf '%s,%s,' "$(date +%s.%N)" "$(tail -1 "$out/soak.csv" 2>/dev/null | cut -d, -f2,3)" >>"$out/sys1.csv"
    awk 'FILENAME == "/proc/vmstat" { if ($1 ~ /^allocstall_/) v["allocstall"] += $2; else v[$1] = $2 }
         FILENAME == "/proc/pressure/memory" { split($5, a, "="); v["mem_" $1] = a[2] }
         FILENAME == "/proc/pressure/io" { split($5, a, "="); v["io_" $1] = a[2] }
         FILENAME == "/proc/meminfo" { sub(":", "", $1); v[$1] = $2 }
         END { n = split("allocstall pgscan_direct pgsteal_direct pgscan_kswapd nr_dirty nr_writeback pgmajfault pswpin pswpout workingset_refault_file compact_stall mem_some mem_full io_some io_full Dirty Writeback MemFree SwapFree", k, " ")
               for (i = 1; i <= n; i++) printf "%s%s", v[k[i]], i < n ? "," : "\n" }' \
      /proc/vmstat /proc/pressure/memory /proc/pressure/io /proc/meminfo >>"$out/sys1.csv"
    sleep 1
  done
  kill "$io" 2>/dev/null
}
gate_profile &
gp=$!
fd_sampler >"$out/fds.csv" &
fs=$!
sys_sampler &
ss=$!
# ISO times carry the zone: soak-tools/hm.py reads other iostat times as plexsrv's CST.
S_TIME_FORMAT=ISO DATA=$data CONFIG=$config thoth-bench/scripts/soak-profile.sh "$out" "$docs" "$out/extra.yaml"
status=$(sed -n 's/^exit=//p' "$out/soak.log" | tail -1)
touch "$out/.ended"
wait "$gp" "$fs" "$ss"
cat "$out/host.txt" >>"$out/machine.txt" && rm "$out/host.txt"
[ -e "$out/perf-gate.data" ] && perf script -i "$out/perf-gate.data" 2>/dev/null | gzip >"$out/perf-gate.txt.gz"
gzip -f "$out/iostat1.log" "$out/sys1.csv" 2>/dev/null
rm -rf "$data" "$out/.ended" "$out"/perf-*.data
# soak-profile.sh's tarball predates the files above; remake it.
tar czf "$out.tgz" -C "$(dirname "$out")" "$(basename "$out")"
[ -e "$data" ] && echo "WARNING: data dir $data still exists"
# Read-only analysis: python3 -I from / so nothing in RESULTS or the cwd is imported.
(cd / && python3 -I "$repo/thoth-bench/scripts/soak-tools/gw.py" "$out" && python3 -I "$repo/thoth-bench/scripts/soak-tools/post.py" "$out")
echo "$(date '+%F %T') done: soak exit=${status:-?}, $out.tgz"
[ "${status:-1}" = 0 ]

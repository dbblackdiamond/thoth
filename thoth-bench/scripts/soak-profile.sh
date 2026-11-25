#!/usr/bin/env bash
# Runs one soak on the default budget (one Shard) and records what is needed to compare it
# with another machine's run and find its bottlenecks: the bench's .csv/.svg/.log, the machine
# and disk it ran on, iostat every 5 s, the data dir's bytes by file kind every 30 s
# (footprint.csv), and two 30 s CPU profiles (Linux perf), one mid-ingest
# and one once ingest has ended, while indexes and Delete jobs catch up, each with every thread's
# state sampled over the same 30 s (states-*.txt.gz), since perf sees threads only while they
# run. Leaves OUT.tgz.
#
# Usage, from the repository root: thoth-bench/scripts/soak-profile.sh OUT [DOCS] [EXTRA.yaml]
# EXTRA.yaml's lines are added to the workload config (e.g. thoth-bench/config/soak-no-reads.yaml).
# KEEP_DATA=1 keeps OUT/data (out of the tarball), e.g. to reopen it; delete it afterwards.
# CONFIG=path overrides the engine config (default thoth-bench/config/default.yaml; at 1M DOCS
# use thoth-bench/config/soak-1m.yaml). DATA=path puts the data dir there instead of OUT/data; it
# is emptied first and deleted at the end (unless KEEP_DATA=1).
# OUT must be on the disk to measure (not tmpfs). perf needs kernel.perf_event_paranoid <= 1.
set -uo pipefail
out=${1:?usage: soak-profile.sh OUT [DOCS] [EXTRA.yaml]}
docs=${2:-10000000}
extra=${3:-}
config=${CONFIG:-thoth-bench/config/default.yaml}
mkdir -p "$out"
out=$(cd "$out" && pwd)
data=${DATA:-$out/data}
printf 'docs: %s\nsettle_timeout: 2h\n' "$docs" >"$out/soak.yaml"
if [ -n "$extra" ]; then cat "$extra" >>"$out/soak.yaml" || exit 1; fi

{
  git rev-parse HEAD
  echo "config: $config"
  cat "$config"
  uname -a
  lsb_release -ds
  rustc -V
  lscpu
  free -g
  lsblk -o NAME,MODEL,ROTA,SIZE,MOUNTPOINT
  findmnt -T "$out"
  df -h "$out"
  sysctl kernel.perf_event_paranoid
} >"$out/machine.txt" 2>&1

# Line tables and frame pointers give perf whole stacks; the code is the same. x86-64-v3
# (AVX2, FMA) lets the vector distance loops use 8-wide lanes instead of SSE2's 4. x86 only:
# on arm64 rustc ignores the unknown CPU and the build then misreads floats (thoth-ng-pfu).
rustflags="-C force-frame-pointers=yes"
[ "$(uname -m)" = x86_64 ] && rustflags="$rustflags -C target-cpu=x86-64-v3"
RUSTFLAGS=$rustflags CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
  cargo build --release -p thoth-bench || exit 1

rm -rf "$data"
iostat -dxmt 5 >"$out/iostat.log" 2>&1 &
iostat=$!
./target/release/thoth-bench --config "$config" --workload soak \
  --workload-config "$out/soak.yaml" --data-dir "$data" \
  --csv "$out/soak.csv" --plot "$out/soak.svg" 2>"$out/soak.log" &
bench=$!

# Profiles `name` for 30 s once the CSV's docs_acked column reaches `at`, 30 s later. perf record
# -p now and then exits 255 at once with 0 samples (a thread exiting while perf attaches to each
# one, thoth-ng-qqcm); an immediate retry fails too, one 2 s later works. So it retries every 2 s,
# up to 10 times while the bench runs, restarting the states sampler to keep it on perf's window,
# and logs each try, perf's exit code and its stderr to perf-NAME.log.
profile() {
  local name=$1 at=$2 try st rc
  command -v perf >/dev/null || return
  until tail -1 "$out/soak.csv" 2>/dev/null | awk -F, -v at="$at" '$3 + 0 >= at {f = 1} END {exit !f}'; do
    kill -0 "$bench" 2>/dev/null || return
    sleep 5
  done
  sleep 30
  for try in 1 2 3 4 5 6 7 8 9 10; do
    [ "$try" -gt 1 ] && sleep 2
    kill -0 "$bench" 2>/dev/null || return
    states >"$out/states-$name.txt" &
    st=$!
    echo "$(date '+%F %T') try $try, docs_acked $(tail -1 "$out/soak.csv" 2>/dev/null | cut -d, -f3)" >>"$out/perf-$name.log"
    perf record -F 499 -g -p "$bench" -o "$out/perf-$name.data" -- sleep 30 >>"$out/perf-$name.log" 2>&1
    rc=$?
    echo "$(date '+%F %T') perf exit $rc" >>"$out/perf-$name.log"
    if [ -n "$(perf script -i "$out/perf-$name.data" -F comm 2>/dev/null | head -1)" ]; then
      wait "$st"
      return
    fi
    echo "$(date '+%F %T') 0 samples" >>"$out/perf-$name.log"
    kill "$st" 2>/dev/null
    wait "$st"
  done
}

# Every 0.1 s for 30 s, each thread's `tid (name) state` (R runs, S sleeps, D waits on disk) and
# `/proc/.../task/TID/wchan:` the kernel function it waits in, then `---`.
states() {
  local until=$((SECONDS + 30))
  while [ $SECONDS -lt $until ] && kill -0 "$bench" 2>/dev/null; do
    sed -E 's/^([0-9]+ \([^)]*\) .).*/\1/' /proc/"$bench"/task/*/stat 2>/dev/null
    grep -H . /proc/"$bench"/task/*/wchan 2>/dev/null
    echo ---
    sleep 0.1
  done
}

# Every 30 s, the data dir's files and bytes (apparent and allocated) by kind, named as in
# thoth-bench/src/usage.rs plus the manifest, visibility and fjall (PK and Operation
# directories) files, and the files deleted but still open (kind deleted_open, apparent bytes).
# Timed by this script's clock: soak.csv is written through a buffer and lags in settle.
footprint() {
  local t0=$SECONDS at
  echo "elapsed_s,docs_acked,kind,files,bytes,alloc_bytes"
  while kill -0 "$bench" 2>/dev/null; do
    at=$((SECONDS - t0)),$(tail -1 "$out/soak.csv" 2>/dev/null | cut -d, -f3)
    find "$data" -type f -printf '%s %b %P\n' 2>/dev/null | awk -v at="${at:-,}" '
      { p = $3; n = p; sub(/.*\//, "", n); s = n; sub(/\.tmp$/, "", s); e = s; sub(/.*[.-]/, "", e)
        if (n ~ /-ivf-spill\.tmp$/) k = "ivf_spill"; else if (n ~ /-spill\.tmp$/) k = "text_spill"
        else if (p ~ /^directories\//) k = n ~ /\.jnl$/ ? "fjall_journal" : p ~ /\/tables\// ? "fjall_tables" : "fjall_other"
        else if (s ~ /^(MANIFEST|CURRENT)/) k = "manifest"
        else k = e == "pack" ? "pack" : e == "dir" ? "pack_dir" : e == "log" ? "log" \
          : e == "col" ? "projection" : e == "vec" ? "vector_projection" : e == "map" ? "rowset" \
          : e == "bm25" ? "text_index" : e == "eq" || e == "num" ? "filter_index" \
          : e == "lists" ? "ivf_lists" : e == "cbk" ? "codebook" : e == "tsr" ? "visibility" : "other"
        f[k]++; b[k] += $1; a[k] += $2 * 512 }
      END { for (k in f) print at "," k "," f[k] "," b[k] "," a[k] }'
    for fd in /proc/"$bench"/fd/*; do
      case $(readlink "$fd" 2>/dev/null) in *" (deleted)") stat -L -c %s "$fd" 2>/dev/null ;; esac
    done | awk -v at="${at:-,}" '{f++; b += $1} END {print at ",deleted_open," f + 0 "," b + 0 ","}'
    sleep 30
  done
}
footprint >"$out/footprint.csv" &

profile ingest $((docs / 3)) &
profile settle "$docs" &

status=0
wait "$bench" || status=$?
echo "exit=$status" >>"$out/soak.log"
kill "$iostat" 2>/dev/null
wait
for f in "$out"/perf-*.data; do
  [ -e "$f" ] && perf script -i "$f" 2>/dev/null | gzip >"${f%.data}.txt.gz"
done
gzip -f "$out"/states-*.txt 2>/dev/null
[ "${KEEP_DATA:-}" = 1 ] || rm -rf "$data"
tar czf "$out.tgz" --exclude='*.data' --exclude="$(basename "$out")/data" -C "$(dirname "$out")" "$(basename "$out")"
echo "$(date '+%F %T') exit=$status: $out.tgz"
tail -2 "$out/soak.log"

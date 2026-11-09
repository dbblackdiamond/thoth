#!/usr/bin/env bash
# Runs the soak gate (README.md): each engine budget at DOCS documents on one Shard, then the
# Shard sweep (1, 2, 4, 8 Shards of one Engine) at SWEEP_DOCS on the 1.5 GiB default budget. One run at a
# time on one data directory, emptied between runs. Each run leaves <name>.yaml, .csv, .svg,
# .log (stderr, the verdict last) and .disk (bytes on disk at the end) in OUT.
#
# Usage, from the repository root: thoth-bench/scripts/run-gate.sh OUT [DOCS] [SWEEP_DOCS]
set -uo pipefail
out=${1:?usage: run-gate.sh OUT [DOCS] [SWEEP_DOCS]}
docs=${2:-20000000}
sweep=${3:-5000000}
bench=./target/release/thoth-bench
cargo build --release -p thoth-bench || exit 1
mkdir -p "$out"

run() {
  local name=$1 config=$2 shards=$3 n=$4
  printf 'docs: %s\nshards: %s\nsettle_timeout: 1h\n' "$n" "$shards" >"$out/$name.yaml"
  rm -rf "$out/data"
  local verdict=pass
  "$bench" --config "thoth-bench/config/$config.yaml" --workload soak \
    --workload-config "$out/$name.yaml" --data-dir "$out/data" \
    --csv "$out/$name.csv" --plot "$out/$name.svg" 2>"$out/$name.log" || verdict=FAIL
  du -sk "$out/data" | awk '{print $1 * 1024}' >"$out/$name.disk"
  echo "$(date '+%F %T') $name: $verdict"
}

for budget in gate-512m default gate-4g gate-16g; do
  run "budget-$budget" "$budget" 1 "$docs"
done
for shards in 1 2 4 8; do
  run "shards-$shards" default "$shards" "$sweep"
done
rm -rf "$out/data"

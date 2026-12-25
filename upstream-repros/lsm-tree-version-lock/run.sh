#!/usr/bin/env bash
# run.sh OUT_DIR
#
# Builds the repro twice (lsm-tree 3.1.10 as published, and with a sleep injected
# in file::rewrite_atomic), then runs:
#   (a) patched, LSM_SLOW_SYNC_MS = 0, 200, 1000            (SECS_A each, default 30)
#   (b) unpatched, without and with a disk-load generator  (SECS_B each, default 60)
# The db and the load files go in OUT_DIR/data, so put OUT_DIR on the filesystem
# under test. Writes one OUT_DIR/<run>.txt per run and OUT_DIR/summary.txt.
# Needs cargo and python3. Disk use stays under ~2 GB (the load's stream file is 1 GiB).
set -euo pipefail
[ $# -eq 1 ] || { echo "usage: $0 OUT_DIR" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$1"
out=$(cd "$1" && pwd)
cd "$here"

cargo build --release

if [ ! -d vendor/lsm-tree-3.1.10 ]; then
    src=$(cargo metadata --format-version 1 | python3 -c '
import json, os, sys
print(next(os.path.dirname(p["manifest_path"]) for p in json.load(sys.stdin)["packages"]
           if p["name"] == "lsm-tree" and p["version"] == "3.1.10"))')
    mkdir -p vendor
    cp -R "$src" vendor/lsm-tree-3.1.10.tmp
    python3 - vendor/lsm-tree-3.1.10.tmp/src/file.rs <<'EOF'
import sys
path = sys.argv[1]
src = open(path).read()
anchor = "    temp_file.as_file_mut().sync_all()?;\n"
assert src.count(anchor) == 1, "rewrite_atomic changed: patch by hand"
inject = (
    "    // repro: stand-in for a slow sync (the caller holds the version history write lock)\n"
    "    if let Some(ms) = std::env::var(\"LSM_SLOW_SYNC_MS\").ok().and_then(|v| v.parse().ok()) {\n"
    "        std::thread::sleep(std::time::Duration::from_millis(ms));\n"
    "    }\n"
)
open(path, "w").write(src.replace(anchor, anchor + inject))
EOF
    mv vendor/lsm-tree-3.1.10.tmp vendor/lsm-tree-3.1.10
fi
cargo build --release --manifest-path patched/Cargo.toml

{
    date -u
    uname -a
    rustc --version
    df -PT "$out" 2>/dev/null | grep . || df -P "$out" # -T (fs type) is Linux-only
    echo
} > "$out/summary.txt"

run() {
    local name=$1 bin=$2
    shift 2
    echo "== $name" | tee -a "$out/summary.txt"
    env "$@" DIR="$out/data" "$bin" | tee "$out/$name.txt" | tee -a "$out/summary.txt"
    echo >> "$out/summary.txt"
}

a=patched/target/release/repro
b=target/release/repro
run a-delay-0    $a SECS="${SECS_A:-30}" LSM_SLOW_SYNC_MS=0
run a-delay-200  $a SECS="${SECS_A:-30}" LSM_SLOW_SYNC_MS=200
run a-delay-1000 $a SECS="${SECS_A:-30}" LSM_SLOW_SYNC_MS=1000
run b-no-load    $b SECS="${SECS_B:-60}" DISK_LOAD_THREADS=0
run b-disk-load  $b SECS="${SECS_B:-60}" DISK_LOAD_THREADS=4

echo "summary: $out/summary.txt"

#!/usr/bin/env bash
# Model-checks the replication protocol (spec/replication/README.md).
#
#   spec/run.sh                 every model in spec/replication/models.list
#   spec/run.sh NAME [NAME...]  the models named (each spec/replication/NAME.cfg)
#
# Downloads TLC once into spec/.tools/ (gitignored), checks its SHA-256, and runs each model
# with 4 workers (other work shares the machine). Prints one line per model: its name, the
# result TLC gives, the distinct states and the time, and compares the result with the one
# models.list expects (pass, or the invariant a fidelity model must break).
set -euo pipefail

TLA_VERSION=v1.7.4
TLA_SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
TLA_URL="https://github.com/tlaplus/tlaplus/releases/download/${TLA_VERSION}/tla2tools.jar"
WORKERS=${TLC_WORKERS:-4}

here=$(cd "$(dirname "$0")" && pwd)
tools="$here/.tools"
jar="$tools/tla2tools-${TLA_VERSION}.jar"
models="$here/replication"

sha256() { shasum -a 256 "$1" 2>/dev/null | cut -d' ' -f1 || sha256sum "$1" | cut -d' ' -f1; }

if [[ ! -f "$jar" ]]; then
    mkdir -p "$tools"
    curl -fsSL -o "$jar.part" "$TLA_URL"
    mv "$jar.part" "$jar"
fi
if [[ "$(sha256 "$jar")" != "$TLA_SHA256" ]]; then
    echo "tla2tools.jar: SHA-256 mismatch, expected $TLA_SHA256" >&2
    rm -f "$jar"
    exit 1
fi

# name -> expected result, from models.list ("pass", or the property TLC must find broken)
declare -a names=() expects=()
while read -r name expect _; do
    [[ -z "$name" || "$name" == \#* ]] && continue
    names+=("$name"); expects+=("$expect")
done < "$models/models.list"

expected() {
    local i
    for i in "${!names[@]}"; do
        [[ "${names[$i]}" == "$1" ]] && { echo "${expects[$i]}"; return; }
    done
    echo "?"
}

run=("$@")
[[ ${#run[@]} -eq 0 ]] && run=("${names[@]}")

failed=0
mkdir -p "$tools/out"
for name in "${run[@]}"; do
    out="$tools/out/$name.out"
    # TLC's states (GBs) go outside the repository, where file watchers leave them alone.
    states_dir=$(mktemp -d "${TMPDIR:-/tmp}/tlc-$name.XXXXXX")
    start=$(date +%s)
    ( cd "$models" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers "$WORKERS" \
        -metadir "$states_dir" -config "$name.cfg" Replication.tla ) > "$out" 2>&1 || true
    secs=$(( $(date +%s) - start ))
    rm -rf "$states_dir"
    states=$(grep -Eo '[0-9,]+ distinct states found' "$out" | tail -1 | cut -d' ' -f1)
    if grep -q 'Model checking completed. No error has been found' "$out"; then
        got=pass
    elif broken=$(grep -Eo '(Invariant|Temporal properties?) [A-Za-z0-9]* ?(is|were) violated' "$out" | head -1); then
        got=$(echo "$broken" | awk '{print ($1 == "Invariant") ? $2 : "liveness"}')
    elif grep -q 'Deadlock reached' "$out"; then
        got=deadlock
    else
        got=error
    fi
    want=$(expected "$name")
    verdict=ok
    [[ "$got" != "$want" ]] && { verdict=UNEXPECTED; failed=1; }
    printf '%-28s %-20s %14s states %6ss  expected %-20s %s\n' \
        "$name" "$got" "${states:-?}" "$secs" "$want" "$verdict"
done
echo "TLC output: $tools/out/"
exit $failed

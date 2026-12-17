#!/usr/bin/env bash
# Model-checks the TLA+ models under spec/ with TLC.
#
#   spec/run.sh DIR                 every model in spec/DIR/models.list
#   spec/run.sh DIR NAME [NAME...]  the models named (each spec/DIR/NAME.cfg)
#
# models.list holds one model per line: its name, its module (a .tla file in DIR), the result
# TLC must give (pass, or the property it must find broken, or deadlock) and what it checks.
# TLC is downloaded once into spec/.tools/ (gitignored) and its SHA-256 checked. Each model runs
# with TLC_WORKERS workers (4 by default: other work shares the machine). One line per model:
# its result, distinct states, time, and whether the result is the one models.list expects.
# TLC's output, with any counterexample, is kept in spec/.tools/out/DIR-NAME.out.
set -euo pipefail

TLA_VERSION=v1.7.4
TLA_SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
TLA_URL="https://github.com/tlaplus/tlaplus/releases/download/${TLA_VERSION}/tla2tools.jar"
WORKERS=${TLC_WORKERS:-4}

[[ $# -ge 1 ]] || { echo "usage: spec/run.sh DIR [NAME...]" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
dir="$here/$1"
shift
[[ -f "$dir/models.list" ]] || { echo "$dir/models.list: not found" >&2; exit 2; }
tools="$here/.tools"
jar="$tools/tla2tools-${TLA_VERSION}.jar"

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

declare -a names=() modules=() expects=()
while read -r name module expect _; do
    [[ -z "$name" || "$name" == \#* ]] && continue
    names+=("$name"); modules+=("$module"); expects+=("$expect")
done < "$dir/models.list"

run=("$@")
[[ ${#run[@]} -eq 0 ]] && run=("${names[@]}")

failed=0
mkdir -p "$tools/out"
for name in "${run[@]}"; do
    module="" want="?"
    for i in "${!names[@]}"; do
        [[ "${names[$i]}" == "$name" ]] && { module=${modules[$i]}; want=${expects[$i]}; }
    done
    [[ -n "$module" ]] || { echo "$name: not in models.list" >&2; failed=1; continue; }
    out="$tools/out/$(basename "$dir")-$name.out"
    # TLC's states (GBs) go outside the repository, where file watchers leave them alone.
    states_dir=$(mktemp -d "${TMPDIR:-/tmp}/tlc-$name.XXXXXX")
    start=$(date +%s)
    ( cd "$dir" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers "$WORKERS" \
        -metadir "$states_dir" -config "$name.cfg" "$module" ) > "$out" 2>&1 || true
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
    verdict=ok
    [[ "$got" != "$want" ]] && { verdict=UNEXPECTED; failed=1; }
    printf '%-24s %-24s %14s states %6ss  expected %-24s %s\n' \
        "$name" "$got" "${states:-?}" "$secs" "$want" "$verdict"
done
echo "TLC output: $tools/out/"
exit $failed

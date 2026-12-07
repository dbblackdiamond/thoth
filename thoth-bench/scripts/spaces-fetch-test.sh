#!/bin/bash
# Tests spaces-fetch.sh on a small set compressed with zstd and served over a local http server,
# as Spaces serves it: the whole fetch, the prefix mode (PREFIX_DOCS) with SHA256SUMS and with
# PREFIX_SUMS, and a prefix larger than the set. Needs curl, zstd and python3. Prints "ok".
set -euo pipefail
FETCH=$(cd "$(dirname "$0")" && pwd)/spaces-fetch.sh
T=$(mktemp -d)
http=
# The script's status, not the stopped server's (set -e holds in the trap too).
trap 's=$?; [ -z "$http" ] || { kill "$http"; wait "$http" || true; } 2> /dev/null; rm -rf "${T:?}"; exit $s' EXIT
mkdir "$T/set" "$T/served"
# 50 rows of 8 dims, 50 corpus lines, 3 queries.
python3 -I -c 'import random, struct, sys
r = random.Random(0)
for name, rows in (("base.fbin", 50), ("queries.fbin", 3)):
    with open(f"{sys.argv[1]}/{name}", "wb") as f:
        f.write(struct.pack("<II", rows, 8) + struct.pack(f"<{rows * 8}f", *(r.random() for _ in range(rows * 8))))
with open(f"{sys.argv[1]}/corpus.jsonl", "w") as f:
    f.writelines(f"{{\"text\": \"passage {i}\"}}\n" for i in range(50))' "$T/set"
(cd "$T/set" && sha256sum base.fbin corpus.jsonl queries.fbin > "$T/served/SHA256SUMS")
for f in base.fbin corpus.jsonl queries.fbin; do zstd -q "$T/set/$f" -o "$T/served/$f.zst"; done
python3 -I -u -m http.server 0 --bind 127.0.0.1 --directory "$T/served" > "$T/http.log" 2>&1 &
http=$!
port=
for _ in $(seq 100); do
  port=$(sed -n 's/.* port \([0-9]*\) .*/\1/p' "$T/http.log")
  [ -z "$port" ] || break
  sleep 0.1
done
urls() { for o in SHA256SUMS base.fbin.zst corpus.jsonl.zst queries.fbin.zst; do echo "$o http://127.0.0.1:$port/$o"; done; }
fail() { echo "FAIL: $*" >&2; exit 1; }
[ -n "$port" ] || fail "no http server: $(cat "$T/http.log")"

# The whole set: every file as it was, SHA256SUMS checked.
urls | bash "$FETCH" "$T/whole" > "$T/whole.log" 2>&1 || fail "whole fetch: $(cat "$T/whole.log")"
for f in base.fbin corpus.jsonl queries.fbin; do cmp -s "$T/set/$f" "$T/whole/$f" || fail "whole $f differs"; done

# The first 20 documents: the header says 20 rows, the rows are the set's first 20, the
# corpus its first 20 lines; queries.fbin whole and checked against SHA256SUMS.
urls | PREFIX_DOCS=20 bash "$FETCH" "$T/prefix" > "$T/prefix.log" 2>&1 || fail "prefix fetch: $(cat "$T/prefix.log")"
[ "$(od -An -tu4 -N8 "$T/prefix/base.fbin" | xargs)" = "20 8" ] || fail "prefix header: $(od -An -tu4 -N8 "$T/prefix/base.fbin")"
[ "$(wc -c < "$T/prefix/base.fbin")" -eq $((8 + 20 * 8 * 4)) ] || fail "prefix size"
cmp -s <(tail -c +9 "$T/prefix/base.fbin") <(head -c $((8 + 20 * 8 * 4)) "$T/set/base.fbin" | tail -c +9) || fail "prefix rows"
cmp -s "$T/prefix/corpus.jsonl" <(head -n 20 "$T/set/corpus.jsonl") || fail "prefix corpus"
grep -q 'queries.fbin: OK' "$T/prefix.log" || fail "prefix: queries.fbin not checked"
! grep -q 'base.fbin: OK\|FAILED' "$T/prefix.log" || fail "prefix: the cut files checked against the whole set's sums"

# PREFIX_SUMS: the cut files checked too, and a changed one caught.
(cd "$T/prefix" && sha256sum base.fbin corpus.jsonl queries.fbin > "$T/prefix.sums")
urls | PREFIX_DOCS=20 PREFIX_SUMS="$T/prefix.sums" bash "$FETCH" "$T/again" > "$T/again.log" 2>&1 \
  || fail "PREFIX_SUMS fetch: $(cat "$T/again.log")"
[ "$(grep -c ': OK' "$T/again.log")" -eq 3 ] || fail "PREFIX_SUMS: not 3 files checked"
sed -i.bak 's/^./0/' "$T/prefix.sums"
! urls | PREFIX_DOCS=20 PREFIX_SUMS="$T/prefix.sums" bash "$FETCH" "$T/bad" > /dev/null 2>&1 || fail "a wrong sum passed"

# More documents than the set holds: refused.
! urls | PREFIX_DOCS=60 bash "$FETCH" "$T/over" > "$T/over.log" 2>&1 || fail "60 of 50 rows passed"
grep -q 'the set holds 50' "$T/over.log" || fail "60 of 50: $(cat "$T/over.log")"
echo ok

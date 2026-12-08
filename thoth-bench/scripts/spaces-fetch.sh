#!/bin/bash
# Fetches presigned Spaces objects into a directory: reads "object url" lines on stdin (from
# spaces-presign.sh). A .zst object streams through zstd, so no compressed copy lands on disk;
# any other is copied as is. Then checks the SHA256SUMS among them, which lists the
# uncompressed files (docs/performance/droplet-baseline.md, section 8). Needs curl and zstd.
#
# With PREFIX_DOCS=N, the set's first N documents (thoth-ng-yyyx.66.1): base.fbin keeps its
# first N rows, its header's count set to N, and corpus.jsonl its first N lines; each download
# stops there. SHA256SUMS lists the whole files, so it then checks the other files only, or,
# with PREFIX_SUMS, that sums file instead, which lists the cut files too (e.g. from a fetch of
# the same prefix before: sha256sum base.fbin corpus.jsonl ...).
#
# Usage: [PREFIX_DOCS=N [PREFIX_SUMS=file]] spaces-fetch.sh <dir> < urls
set -euo pipefail
DIR=${1:?usage: spaces-fetch.sh <dir> < urls}
N=${PREFIX_DOCS:-}
SUMS=
[ -z "${PREFIX_SUMS:-}" ] || SUMS=$(cd "$(dirname "$PREFIX_SUMS")" && pwd)/$(basename "$PREFIX_SUMS")
mkdir -p "$DIR"
cd "$DIR"
u32() { od -An -tu4 -j "$2" -N4 "$1" | tr -d ' '; }
le32() { printf "$(printf '\\x%02x' $(($1 & 255)) $(($1 >> 8 & 255)) $(($1 >> 16 & 255)) $(($1 >> 24 & 255)))"; }
while read -r obj url; do
  s=$(date +%s)
  out=${obj%.zst}
  case $N:$obj in
    ?*:base.fbin.zst)
      # The 8-byte header (rows, dims), then N rows; closing the pipe there ends the download, so
      # curl and zstd fail on purpose: the size is the check.
      curl -s --fail "$url" | zstd -d -q -c 2> /dev/null | {
        dd bs=8 count=1 of="$out" 2> /dev/null
        head -c $((N * $(u32 "$out" 4) * 4)) >> "$out"
      } || true
      rows=$(u32 "$out" 0) dims=$(u32 "$out" 4)
      [ "$rows" -ge "$N" ] && [ "$(wc -c < "$out")" -eq $((8 + N * dims * 4)) ] \
        || { echo "$out: not $N rows of $dims dims: the set holds $rows, or the download failed" >&2; exit 1; }
      le32 "$N" | dd of="$out" bs=4 count=1 conv=notrunc 2> /dev/null ;;
    ?*:corpus.jsonl.zst)
      curl -s --fail "$url" | zstd -d -q -c 2> /dev/null | head -n "$N" > "$out" || true
      [ "$(wc -l < "$out")" -eq "$N" ] || { echo "$out: not $N lines: the download failed" >&2; exit 1; } ;;
    *.zst) curl -sS --fail "$url" | zstd -d -q -f -o "$out" ;;
    *) curl -sS --fail -o "$out" "$url" ;;
  esac
  echo "$out: $(($(wc -c < "$out") / 1000000)) MB in $(($(date +%s) - s)) s"
done
if [ -n "$SUMS" ]; then
  sha256sum -c "$SUMS"
elif [ -f SHA256SUMS ] && [ -n "$N" ]; then
  sha256sum -c <(grep -v -E ' \*?(base\.fbin|corpus\.jsonl)$' SHA256SUMS)
elif [ -f SHA256SUMS ]; then
  sha256sum -c SHA256SUMS
fi

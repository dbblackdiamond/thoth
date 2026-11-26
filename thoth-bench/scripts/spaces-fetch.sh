#!/bin/bash
# Fetches presigned Spaces objects into a directory: reads "object url" lines on stdin (from
# spaces-presign.sh). A .zst object streams through zstd, so no compressed copy lands on disk;
# any other is copied as is. Then checks the SHA256SUMS among them, which lists the
# uncompressed files (docs/droplet-baseline.md, section 8). Needs curl and zstd.
#
# Usage: spaces-fetch.sh <dir> < urls
set -euo pipefail
DIR=${1:?usage: spaces-fetch.sh <dir> < urls}
mkdir -p "$DIR"
cd "$DIR"
while read -r obj url; do
  s=$(date +%s)
  case $obj in
    *.zst) obj=${obj%.zst}; curl -sS --fail "$url" | zstd -d -q -f -o "$obj" ;;
    *) curl -sS --fail -o "$obj" "$url" ;;
  esac
  echo "$obj: $(( $(stat -c %s "$obj") / 1000000 )) MB in $(( $(date +%s) - s )) s"
done
if [ -f SHA256SUMS ]; then
  sha256sum -c SHA256SUMS
fi

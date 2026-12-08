#!/bin/bash
# Prints "object url" for every object under a Spaces prefix, each URL presigned for reading,
# for spaces-fetch.sh on a droplet (docs/performance/droplet-baseline.md, section 8): the key stays on the
# host that runs this. Needs the aws CLI v2.
#
# Usage: spaces-presign.sh <key file> [s3://bucket/prefix] [endpoint] [expires, s]
# The key file holds the access key id on line 1 and the secret on line 2, each the last
# whitespace-separated field of its line (so "Access key: DO00..." works too).
set -euo pipefail
KEY=${1:?usage: spaces-presign.sh <key file> [s3://bucket/prefix] [endpoint] [expires, s]}
SRC=${2:-s3://thoth-datasets/msmarco-api-set}
EP=${3:-https://sfo3.digitaloceanspaces.com}
EXPIRES=${4:-21600}
AWS_ACCESS_KEY_ID=$(awk 'NR == 1 {print $NF}' "$KEY")
AWS_SECRET_ACCESS_KEY=$(awk 'NR == 2 {print $NF}' "$KEY")
# The key file only: never the host's own ~/.aws credentials or config.
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_DEFAULT_REGION=us-east-1
export AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_CONFIG_FILE=/dev/null
aws s3 ls "$SRC/" --endpoint-url "$EP" | awk '{print $4}' | while read -r obj; do
  echo "$obj $(aws s3 presign "$SRC/$obj" --expires-in "$EXPIRES" --endpoint-url "$EP")"
done

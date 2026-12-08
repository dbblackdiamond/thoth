#!/usr/bin/env bash
# Runs baseline.sh once per RUN, one after another, each under the bench lock; a failed run
# does not stop the queue. Logs each run's start and its real exit code to RESULTS/queue.log
# and its output to RESULTS/NAME.log. Launch detached (see docs/performance/droplet-baseline.md).
#
# Usage, from anywhere in a clone: thoth-bench/scripts/baseline-queue.sh RESULTS DATA RUN...
#   RUN: DOCS or DOCS:PROFILE, e.g. 20M 40M:balanced 40M:write (PROFILE as in baseline.sh).
#   Results land in RESULTS/NAME{,.tgz,.log}, NAME = PROFILE|default-docs-HOST-SHA; each run's
#   data dir is DATA/NAME, which baseline.sh deletes at the end.
set -u
results=${1:?usage: baseline-queue.sh RESULTS DATA RUN...}
data=${2:?usage: baseline-queue.sh RESULTS DATA RUN...}
shift 2
[ $# -gt 0 ] || { echo "no RUN given" >&2; exit 2; }
cd "$(dirname "$0")/../.." || exit 1
# shellcheck disable=SC1091
[ -e "$HOME/.cargo/env" ] && . "$HOME/.cargo/env"
mkdir -p "$results" "$data"
sha=$(git rev-parse --short HEAD)
host=$(hostname -s)
log() { echo "$(date '+%F %T') $*" >>"$results/queue.log"; }
log "queue start at $sha: $*"
for run in "$@"; do
  docs=${run%%:*}
  profile=
  [ "$run" = "$docs" ] || profile=${run#*:}
  name=${profile:-default}-$(echo "$docs" | tr 'M' 'm')-$host-$sha
  log "start $name"
  flock -x /tmp/thoth-bench.lock thoth-bench/scripts/baseline.sh "$docs" "$results/$name" "$data/$name" ${profile:+"$profile"} \
    >"$results/$name.log" 2>&1
  status=$? # read before anything else runs: log's $(date) would reset it
  log "end $name exit=$status"
done
log "queue done"

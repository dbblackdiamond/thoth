#!/bin/bash
# thoth-ng-nre.10 on plexsrv, the runbook as one script: corpus -> thoth first stages (relevance.rs) ->
# ColBERT GPU pass -> eval, each step under the bench lock. Paths are plexsrv's; 2026-11-23 run: 4 h 47 min, 62 GB.
set -euo pipefail
source ~/.cargo/env
R=~/source/thoth-ng-nre10; SC=$R/thoth-bench/scripts
MS=~/datasets/msmarco-v2; MX=$MS/mxbai-embed-large-v1-10m; W=~/nre10
# The nested corpus lives with the dataset since 2026-11-23; a host without it builds its own under $W.
C=$MS/nre10-nested-corpus; [ -f $C/corpus.json ] || C=$W/corpus
PY=~/source/mxbai-msmarco/venv/bin/python
SIZES=250000,1000000,4000000,max

cd ~
step() { echo "=== $(date '+%F %T') $1"; }
if [ ! -f $C/corpus.json ]; then
  step corpus; flock /tmp/thoth-bench.lock $PY -I $SC/nre10-corpus.py $MS $MX $C --sizes $SIZES
fi
step relevance; flock /tmp/thoth-bench.lock $R/target/release/examples/relevance $R/thoth-bench/config/default.yaml $C $MS $MX $W/data $W/out $SIZES
step colbert; flock /tmp/thoth-bench.lock $PY -I $SC/nre10-colbert.py $MS $C $MX $W/out
step eval; $PY -I $SC/nre10-eval.py $W/out/runs $MS > $W/eval.md
step done; df -h ~ | tail -1

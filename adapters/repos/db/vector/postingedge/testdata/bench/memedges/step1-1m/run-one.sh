#!/bin/bash
# run-one.sh <db|wd> <base|step1> <suffix> [smoke]
# One run of the measure of step 1 of the windows (bench-report.md of
# feat/posting-edge-index, "El paso 1 de las ventanas"): the candidate of
# today or the same with step 1, 8 callers, the clocks of the batches, no cold
# queries, on dbpedia 1M (m1m-run-callers.sh, arm control) or on the first
# million of wiki-dpr (run10m-callers.sh, kind ram). It waits for a quiet
# machine first (quiet.sh); the runner puts up the marker of a timed session.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
set_=$1 arm=$2 sfx=${3:-} smoke=${4:-}
case $arm in
base) BIN=$MD/postingedge-mem-step1base.test TREE=$S/step1base ;;
step1) BIN=$MD/postingedge-mem-step1.test TREE=$S/step1tree ;;
*) echo "the arm is base or step1"; exit 1 ;;
esac
label=step1-$set_-$arm$sfx
bash $S/step1/quiet.sh
case $set_ in
db)
  if [ "$smoke" = smoke ]; then
    export DIAG_N=30000 MEM_INDEX_ROOT=smoke
  fi
  RUN_CALLERS=8 DIAG_COLD=0 bash "$MD/m1m-run-callers.sh" "$label" control "$BIN" "$TREE" PE_EFC=96 PE_MEMSPLIT=1 \
    PE_BATCH_CLOCKS=1 > "$MD/$label.out" 2>&1
  status=$?
  out=$MD/$label.out
  ;;
wd)
  export DIAG_N=1000000
  if [ "$smoke" = smoke ]; then
    export DIAG_N=50000 T10_INDEX_ROOT=smoke
  fi
  RUN_CALLERS=8 DIAG_COLD=0 bash "$T/run10m-callers.sh" "$label" ram "$BIN" PE_MEMSPLIT=1 PE_BATCH_CLOCKS=1 \
    > "$T/$label.out" 2>&1
  status=$?
  out=$T/$label.out
  ;;
*) echo "the set is db or wd"; exit 1 ;;
esac
echo "$(date '+%Y-%m-%d %H:%M:%S') $label exit $status"
grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$out" | tail -n 4

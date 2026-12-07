#!/bin/bash
# run-one.sh <db|wd> <off|step2> <suffix> [smoke]
# One run of the measure of step 2 of the windows (bench-report.md of
# feat/posting-edge-index, "El paso 2 de las ventanas"): the candidate with
# step 2 (the binary of step2tree), with its two parts on, or the same binary
# with both off (PE_NO_LATE_DELIVERY=1: a batch writes its record with the
# index held, as the candidate with step 1 does), 8 callers, the clocks of the
# batches, no cold queries, on dbpedia 1M (m1m-run-callers.sh, arm control) or
# on the first million of wiki-dpr (run10m-callers.sh, kind ram). It waits for
# a quiet machine first (quiet.sh); the runner puts up the marker of a timed
# session.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
set_=$1 arm=$2 sfx=${3:-} smoke=${4:-}
BIN=$MD/postingedge-mem-step2.test TREE=$S/step2tree
case $arm in
off) EXTRA=(PE_NO_LATE_DELIVERY=1) ;;
step2) EXTRA=() ;;
*) echo "the arm is off or step2"; exit 1 ;;
esac
label=step2-$set_-$arm$sfx
bash $S/step1/quiet.sh
case $set_ in
db)
  if [ "$smoke" = smoke ]; then
    export DIAG_N=30000 MEM_INDEX_ROOT=smoke
  fi
  RUN_CALLERS=8 DIAG_COLD=0 bash "$MD/m1m-run-callers.sh" "$label" control "$BIN" "$TREE" PE_EFC=96 PE_MEMSPLIT=1 \
    PE_BATCH_CLOCKS=1 ${EXTRA[@]+"${EXTRA[@]}"} > "$MD/$label.out" 2>&1
  status=$?
  out=$MD/$label.out
  ;;
wd)
  export DIAG_N=1000000
  if [ "$smoke" = smoke ]; then
    export DIAG_N=50000 T10_INDEX_ROOT=smoke
  fi
  RUN_CALLERS=8 DIAG_COLD=0 bash "$T/run10m-callers.sh" "$label" ram "$BIN" PE_MEMSPLIT=1 PE_BATCH_CLOCKS=1 \
    ${EXTRA[@]+"${EXTRA[@]}"} > "$T/$label.out" 2>&1
  status=$?
  out=$T/$label.out
  ;;
*) echo "the set is db or wd"; exit 1 ;;
esac
echo "$(date '+%Y-%m-%d %H:%M:%S') $label exit $status"
grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$out" | tail -n 4

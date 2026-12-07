#!/bin/bash
# run-arm.sh <set: db|wd> <arm> <binary> <tree> <draw> [smoke]
# One run of quality alone of an arm that is a binary: the index it grows at
# 1M with 8 callers, the default limit of sources of the search of an insert
# (64) and the queries with no limit, on dbpedia 1M (m1m-run-callers.sh, arm
# control) or on the first million of wiki-dpr (run10m-callers.sh, kind ram).
# The invocations are those of the measure of step 1 (step1/run-one.sh) and of
# the session of quality of 7 December (quality/run-one.sh, the arm of 64).
# What counts is the recall and the loads; the times are not measures, and
# nothing else compiles meanwhile. Label: q-<set>-<arm>-<draw>.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
set_=$1 arm=$2 BIN=$3 TREE=$4 draw=$5 smoke=${6:-}
label=q-$set_-$arm-$draw
if [ "$smoke" = smoke ]; then
  label=q-$set_-$arm-smoke$draw
fi
if [ ! -x "$BIN" ] || [ ! -d "$TREE" ]; then
  echo "no binary $BIN or no tree $TREE"; exit 1
fi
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
grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$out" | tail -n 3

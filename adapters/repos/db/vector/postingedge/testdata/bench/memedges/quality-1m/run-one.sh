#!/bin/bash
# run-one.sh <arm: none|64|32> <draw> [smoke]
# One run of the session of quality alone at dbpedia 1M (bench-report.md of
# feat/posting-edge-index, the user's order of 7 December, "una sesión solo de
# calidad"): the candidate of today without step 1 of the windows (the binary
# of 00534c77e5), 8 callers, the queries with no limit of sources, and the
# limit of sources of the search of an insert of the arm: none, 64 (the
# default) or 32. What counts is the recall and the loads of the index it
# grows; its times are not measures, and nothing else compiles meanwhile.
# The invocation is that of the base arm of the measure of step 1
# (step1/run-one.sh), with the limit of the arm.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
arm=$1 draw=$2 smoke=${3:-}
BIN=$MD/postingedge-mem-step1base.test
TREE=$S/step1base
case $arm in
none) SRC=(PE_INSERT_SOURCES=-1) ;;
64) SRC=() ;;
32) SRC=(PE_INSERT_SOURCES=32) ;;
*) echo "the arm is none, 64 or 32"; exit 1 ;;
esac
label=q-db-$arm-$draw
if [ "$smoke" = smoke ]; then
  label=q-db-$arm-smoke$draw
  export DIAG_N=30000 MEM_INDEX_ROOT=smoke
fi
bash $S/step1/quiet.sh
RUN_CALLERS=8 DIAG_COLD=0 bash "$MD/m1m-run-callers.sh" "$label" control "$BIN" "$TREE" PE_EFC=96 PE_MEMSPLIT=1 \
  PE_BATCH_CLOCKS=1 ${SRC[@]+"${SRC[@]}"} > "$MD/$label.out" 2>&1
status=$?
echo "$(date '+%Y-%m-%d %H:%M:%S') $label exit $status"
grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$MD/$label.out" | tail -n 3

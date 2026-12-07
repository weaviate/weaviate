#!/bin/bash
# run.sh <q|t> <db|wd> <off|nosplit|step2> <suffix> [smoke]
# One run of the night of the late split (bench-report.md of
# feat/posting-edge-index, "El split tardío: pre-registro de la noche del 7 al
# 8"): the binary of the step 2 of the windows (postingedge-mem-step2.test, of
# 2e06ef6c2c) with both parts off (off: PE_NO_LATE_DELIVERY=1), with the batch
# delivered after the index is let go and the split in the hold of its batch
# (nosplit: PE_NO_LATE_SPLIT=1), or with both parts on (step2), 8 callers, the
# clocks of the batches, no cold queries, on dbpedia 1M (m1m-run-callers.sh,
# arm control) or on the first million of wiki-dpr (run10m-callers.sh, kind
# ram). The invocation is that of step2/run-one.sh and of quality/run-arm.sh.
#   q  a run of quality alone: its times are not measures; label
#      q-<set>-<arm>-<suffix>
#   t  a timed run: label ls-<set>-<arm><suffix>
# It waits for a machine with no compile or test in flight first (quiet.sh);
# the runner puts up the marker of a timed session.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
what=$1 set_=$2 arm=$3 sfx=${4:-} smoke=${5:-}
BIN=$MD/postingedge-mem-step2.test TREE=$S/step2tree
case $arm in
off) EXTRA=(PE_NO_LATE_DELIVERY=1) ;;
nosplit) EXTRA=(PE_NO_LATE_SPLIT=1) ;;
step2) EXTRA=() ;;
*) echo "the arm is off, nosplit or step2"; exit 1 ;;
esac
case $what in
q) label=q-$set_-$arm-$sfx ;;
t) label=ls-$set_-$arm$sfx ;;
*) echo "q or t"; exit 1 ;;
esac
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

#!/bin/bash
# The session at the first million of wiki-dpr 768d (the first million of the
# order of the night; its recall against the truth of that million) of the two
# experiments on the search of an insert (bench-report.md of
# feat/posting-edge-index, "Los dos experimentos de la búsqueda del insert"):
# every arm one after the other with run10m.sh ram and DIAG_N=1000000, the
# same binary as the session of dbpedia, today's index ("todos") first and
# once more at the end.
#
#   bash exp-session-wd.sh <suffix>                                   # labels exp-wd<suffix>-<arm>
#   DIAG_N=50000 T10_INDEX_ROOT=smoke bash exp-session-wd.sh -smoke   # the same invocations, smaller
#
# The arms are those of exp-session-db.sh, with all twice (all, all2).
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
BIN=$MD/postingedge-mem-exp-da22a6019c-c.test
sfx=${1:-}
export DIAG_N=${DIAG_N:-1000000}
run() {
  label=exp-wd$sfx-$1
  shift
  bash "$T/run10m.sh" "$label" ram "$BIN" PE_MEMSPLIT=1 "$@" > "$T/$label.out" 2>&1
  status=$?
  echo "$(date '+%Y-%m-%d %H:%M:%S') $label exit $status"
  grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$T/$label.out" | tail -4
  if grep -q "^NOT RUN" "$T/$label.out"; then
    echo "the session stops at $label"
    exit 1
  fi
}
echo "$(date '+%Y-%m-%d %H:%M:%S') the session exp-wd$sfx starts, $DIAG_N vectors"
run all PE_PLAN_COUNTS=1000
run chosen PE_CAPTURE_CHOSEN=1
run s64 PE_SOURCES=64 PE_PLAN_COUNTS=1000 PE_POINTS_ALL_SOURCES=1
run s32 PE_SOURCES=32 PE_PLAN_COUNTS=1000 PE_POINTS_ALL_SOURCES=1
run s16 PE_SOURCES=16 PE_PLAN_COUNTS=1000 PE_POINTS_ALL_SOURCES=1
run all2 PE_PLAN_COUNTS=1000
run clocks PE_BATCH_CLOCKS=1
echo "$(date '+%Y-%m-%d %H:%M:%S') the session exp-wd$sfx is done"

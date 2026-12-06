#!/bin/bash
# The session at dbpedia 1M x 1536d of the two experiments on the search of an
# insert (bench-report.md of feat/posting-edge-index, "Los dos experimentos de
# la búsqueda del insert"): every arm one after the other with m1m-run.sh, the
# invocation of always (arm control, 8 callers, PE_EFC=96), one binary for all
# (the harness of 10M with the switches, over local/pe-insert-search-experiments
# da22a6019c), the control first.
#
#   bash exp-session-db.sh <suffix>                                  # labels exp-db<suffix>-<arm>
#   DIAG_N=30000 MEM_INDEX_ROOT=smoke bash exp-session-db.sh -smoke  # the same invocations, smaller
#
# The arms:
#   all     today's index ("todos"), with the counts of 1 000 plans once settled
#   chosen  a) the plan keeps the vectors of the neighbors it chose only
#   s64, s32, s16  b) at most M sources a loaded posting, in the searches of the
#           inserts and of the queries; the counts of 1 000 plans, and the
#           points again with no limit in the queries
#   clocks  today's index with the clocks of the batches, apart from the arms
#           that are compared
# Every arm carries PE_MEMSPLIT=1 (the footprint and the runtime's memory
# every 10 s), so that all of them carry the same.
# Each run waits for a free machine by itself (m1m-run.sh); one that is not
# run stops the session.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
BIN=$MD/postingedge-mem-exp-da22a6019c-c.test
TREE=$S/expwt
sfx=${1:-}
run() {
  label=exp-db$sfx-$1
  shift
  bash "$MD/m1m-run.sh" "$label" control "$BIN" "$TREE" PE_EFC=96 PE_MEMSPLIT=1 "$@" > "$MD/$label.out" 2>&1
  status=$?
  echo "$(date '+%Y-%m-%d %H:%M:%S') $label exit $status"
  grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$MD/$label.out" | tail -4
  if grep -q "^NOT RUN" "$MD/$label.out"; then
    echo "the session stops at $label"
    exit 1
  fi
}
echo "$(date '+%Y-%m-%d %H:%M:%S') the session exp-db$sfx starts"
run all PE_PLAN_COUNTS=1000
run chosen PE_CAPTURE_CHOSEN=1
run s64 PE_SOURCES=64 PE_PLAN_COUNTS=1000 PE_POINTS_ALL_SOURCES=1
run s32 PE_SOURCES=32 PE_PLAN_COUNTS=1000 PE_POINTS_ALL_SOURCES=1
run s16 PE_SOURCES=16 PE_PLAN_COUNTS=1000 PE_POINTS_ALL_SOURCES=1
run clocks PE_BATCH_CLOCKS=1
echo "$(date '+%Y-%m-%d %H:%M:%S') the session exp-db$sfx is done"

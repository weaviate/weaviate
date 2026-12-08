#!/bin/bash
# run-10m.sh [smoke]
# The 10M run of the final candidate (the same pre-registration, point 5):
# killed with SIGKILL at 5 000 000 and gone on with, as t10-f, with the end of
# t10-i: settled, the points, closed and opened again, switched to rows and
# measured there. run10m.sh waits for a free machine, checks the disk, runs
# under caffeinate, puts up the marker and removes the index at the end.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
BIN=$MD/postingedge-mem-final.test
label=t10-j
if [ "${1:-}" = smoke ]; then
  label=smoke100k-j
  export DIAG_N=100000 T10_INDEX_ROOT=smoke
fi
bash "$T/run10m.sh" "$label" kill "$BIN" PE_REOPEN_SWITCH=1 PE_MEMSPLIT=1 PE_PLAN_COUNTS=1000 \
  PE_POINTS_QUERY_SOURCES=64 PE_ROWS_QUERY_SOURCES=64 > "$T/$label.out" 2>&1
status=$?
echo "$(date '+%Y-%m-%d %H:%M:%S') $label exit $status"
grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$T/$label.out" | tail -n 6

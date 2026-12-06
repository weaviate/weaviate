#!/bin/bash
# The session at dbpedia 1M x 1536d of point 4 of the order of 6 December
# (bench-report.md of feat/posting-edge-index, "La configuración candidata a
# 1M con 8 y con 15 llamadores"): the candidate configuration (the binary of
# feat/posting-edge-edgelog with nothing set: the plan reads the vectors of
# the neighbors it chose, 32 sources to build, no limit in the queries) with 8
# and with 15 callers, the clocks of the batches on in both, and HFresh with
# 15 writers, as the night ran it, and once more with the block and mutex
# profiles of the test binary, for where its goroutines wait. The arm of 8
# callers is switched to rows at its end and measured there with and without
# a limit of 64 sources in the queries.
#
#   CAND_BIN=<binary> bash cand-session-db.sh <suffix>      # labels cand-db<suffix>-<arm>
#   DIAG_N=30000 MEM_INDEX_ROOT=smoke HEAP_INDEX_ROOT=smoke CAND_BIN=<binary> bash cand-session-db.sh -smoke
#
# Each run waits for a free machine by itself (m1m-run-callers.sh,
# heap1m-run.sh); one that is not run stops the session.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
BIN=${CAND_BIN:?CAND_BIN: the binary of the candidate branch}
TREE=$S/edgelog
sfx=${1:-}
ended() {
  echo "$(date '+%Y-%m-%d %H:%M:%S') $1 exit $2"
  grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$MD/$1.out" | tail -4
  if grep -q "^NOT RUN" "$MD/$1.out"; then
    echo "the session stops at $1"
    exit 1
  fi
}
pe() {
  label=cand-db$sfx-c$1
  callers=$1
  shift
  RUN_CALLERS=$callers bash "$MD/m1m-run-callers.sh" "$label" control "$BIN" "$TREE" PE_EFC=96 PE_MEMSPLIT=1 \
    PE_BATCH_CLOCKS=1 "$@" > "$MD/$label.out" 2>&1
  ended "$label" $?
}
hf() {
  label=cand-db$sfx-$1
  shift
  bash "$MD/heap1m-run.sh" "$label" hfresh "$@" > "$MD/$label.out" 2>&1
  ended "$label" $?
}
echo "$(date '+%Y-%m-%d %H:%M:%S') the session cand-db$sfx starts"
# The arm of 8 callers is also the second draw of the index built with 32
# sources (the user's order of 15:3x), and carries the measure of the limit of
# the queries in rows: closed and opened again (B), switched to rows, measured
# there, and measured there again with 64 sources in the queries, the cold
# queries of both included.
pe 8 PE_REOPEN_SWITCH=1 PE_ROWS_QUERY_SOURCES=64
pe 15
hf hf15 -bench.hfresh.writers=15
hf hf15prof -bench.hfresh.writers=15 "-test.blockprofile=$MD/cand-db$sfx-hf15prof/block.pprof" \
  "-test.mutexprofile=$MD/cand-db$sfx-hf15prof/mutex.pprof"
echo "$(date '+%Y-%m-%d %H:%M:%S') the session cand-db$sfx is done"

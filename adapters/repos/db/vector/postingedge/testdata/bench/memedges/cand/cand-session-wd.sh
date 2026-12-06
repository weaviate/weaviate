#!/bin/bash
# The session at the first million of wiki-dpr (768d) of point 4 of the order
# of 6 December (bench-report.md of feat/posting-edge-index, "La configuración
# candidata a 1M con 8 y con 15 llamadores"): as memedges-diag/cand-session-db.sh,
# with the runners of the 10M runs at DIAG_N=1000000: the candidate
# configuration with 8 and with 15 callers, the clocks of the batches on in
# both, and HFresh (the harness that maps the train set) with 15 writers, as
# the night ran it, and once more with the block and mutex profiles.
#
#   CAND_BIN=<binary> bash cand-session-wd.sh <suffix>      # labels cand-wd<suffix>-<arm>
#   DIAG_N=50000 T10_INDEX_ROOT=smoke CAND_BIN=<binary> bash cand-session-wd.sh -smoke
#
# Each run waits for a free machine by itself; one that is not run stops the
# session.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
BIN=${CAND_BIN:?CAND_BIN: the binary of the candidate branch}
sfx=${1:-}
export DIAG_N=${DIAG_N:-1000000}
ended() {
  echo "$(date '+%Y-%m-%d %H:%M:%S') $1 exit $2"
  grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$T/$1.out" | tail -4
  if grep -q "^NOT RUN" "$T/$1.out"; then
    echo "the session stops at $1"
    exit 1
  fi
}
pe() {
  label=cand-wd$sfx-c$1
  callers=$1
  shift
  RUN_CALLERS=$callers bash "$T/run10m-callers.sh" "$label" ram "$BIN" PE_MEMSPLIT=1 PE_BATCH_CLOCKS=1 "$@" \
    > "$T/$label.out" 2>&1
  ended "$label" $?
}
hf() {
  label=cand-wd$sfx-$1
  shift
  bash "$T/run10m-hfdisk.sh" "$label" "$@" > "$T/$label.out" 2>&1
  ended "$label" $?
}
echo "$(date '+%Y-%m-%d %H:%M:%S') the session cand-wd$sfx starts, $DIAG_N vectors"
# The arm of 8 callers is also the second draw of the index built with 32
# sources (the user's order of 15:3x), and carries the measure of the limit of
# the queries in rows: after its switch to rows (which the ram kind of the
# runner always does) and its measure there, the same measure again with 64
# sources in the queries, the cold queries included.
pe 8 PE_ROWS_QUERY_SOURCES=64
pe 15
hf hf15 -bench.hfresh.writers=15
hf hf15prof -bench.hfresh.writers=15 "-test.blockprofile=$T/cand-wd$sfx-hf15prof/block.pprof" \
  "-test.mutexprofile=$T/cand-wd$sfx-hf15prof/mutex.pprof"
echo "$(date '+%Y-%m-%d %H:%M:%S') the session cand-wd$sfx is done"

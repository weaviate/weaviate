#!/bin/bash
# run-c8.sh [smoke]
# The 1M run of the final candidate for its row in the single table
# (bench-report.md of feat/posting-edge-index, "El split tardío y la candidata
# final: pre-registro de la noche del 7 al 8", point 4): dbpedia 1M with the
# invocation of cand-db-c8 (cand-session-db.sh: 8 callers, the clocks of the
# batches, the cold queries, closed and opened again, switched to rows, and
# measured there once more with 64 sources in the queries), with the binary
# of the final candidate (postingedge-mem-final.test, of finaltree). A timed
# run: the runner waits for a free machine and puts up the marker.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
BIN=$MD/postingedge-mem-final.test TREE=$S/finaltree
label=final-db-c8
if [ "${1:-}" = smoke ]; then
  label=final-db-c8-smoke
  export DIAG_N=30000 MEM_INDEX_ROOT=smoke
fi
bash $S/step1/quiet.sh
RUN_CALLERS=8 bash "$MD/m1m-run-callers.sh" "$label" control "$BIN" "$TREE" PE_EFC=96 PE_MEMSPLIT=1 \
  PE_BATCH_CLOCKS=1 PE_REOPEN_SWITCH=1 PE_ROWS_QUERY_SOURCES=64 > "$MD/$label.out" 2>&1
status=$?
echo "$(date '+%Y-%m-%d %H:%M:%S') $label exit $status"
grep -E "^NOT RUN|--- (PASS|FAIL)|^(PASS|FAIL)" "$MD/$label.out" | tail -n 4

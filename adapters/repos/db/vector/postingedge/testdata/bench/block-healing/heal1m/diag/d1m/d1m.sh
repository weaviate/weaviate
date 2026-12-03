#!/bin/bash
# The diagnosis of the prototype at 1M with the binary of the night
# (bench-report.md, "El diagnóstico del prototipo a 1M, con el binario de la
# noche", pre-registered 3 December 07:03, the user's order of 06:57): run300k.sh
# with DIAG_N=0, postingedge-nightc4.test of healnight4, the profiles, sample(1)
# at 1 500 s, and the marker of a timed session. Every timed measure must end
# before 9:30: if the test still runs at 09:15 it is stopped, and run300k.sh's
# trap takes the index and the marker down.
set -u
DG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag
cd "$DG" || exit 1
date '+== %F %T d1m starts'
DIAG_MARKER=1 DIAG_N=0 DIAG_BIN=$DG/postingedge-nightc4.test \
  DIAG_TREE=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/healnight4 \
  DIAG_SAMPLE_AT=1500 bash "$DG/run300k.sh" d1m > "$DG/d1m.out" 2>&1 &
rpid=$!
while kill -0 "$rpid" 2> /dev/null; do
  if [ "$(date +%H%M)" -ge 0915 ] && [ "$(date +%H%M)" -lt 1200 ]; then
    date '+== %T past 09:15: the diagnosis is stopped'
    pkill -f 'postingedge-nightc4[.]test -test[.]run' || true
    break
  fi
  sleep 30
done
wait "$rpid"
echo "run300k exit $?"
# The timer of sample(1) outlives a run that ends before it.
pkill -f '^sleep 1500$' || true
date '+== %F %T d1m ends'

#!/bin/bash
# The diagnosis of the prototype, its short runs one after the other
# (bench-report.md, «El prototipo: por qué cuesta tanta CPU por vector...»,
# pre-registered 2 December 13:52, amendment 1 at 14:04):
#   p1: 300 000 with the cpu, block and mutex profiles, and sample(1) at
#       600 s for 20 s (it slows the run while it lasts);
#   p0: the same, with no profile and no sample: the CPU a vector is read
#       from this one;
#   the simulation's 300 000 again: the first one (sim300k-1/) had another
#       session's reader and a 3 s test binary in its first ~35 s.
# Each step has its own wait for a quiet machine; the two of the prototype put
# up the marker of a timed session (DIAG_MARKER=1), the simulation's its own.
set -u
DG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag
cd $DG || exit 1
date "+== %Y-%m-%d %H:%M:%S chain-diag1 starts"
DIAG_MARKER=1 DIAG_SAMPLE_AT=600 DIAG_SAMPLE_SECONDS=20 bash $DG/run300k.sh p1 > $DG/p1.out 2>&1
echo "p1 exit $?"
date "+== %Y-%m-%d %H:%M:%S p1 done"
DIAG_MARKER=1 DIAG_PROFILES=0 bash $DG/run300k.sh p0 > $DG/p0.out 2>&1
echo "p0 exit $?"
date "+== %Y-%m-%d %H:%M:%S p0 done"
bash $DG/sim300k.sh run > $DG/sim300k-run.out 2>&1
echo "sim300k exit $?"
date "+== %Y-%m-%d %H:%M:%S chain-diag1 done"

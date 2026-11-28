#!/bin/bash
# The timed session of the second part of the definitive measures at 1M over
# the index grown with dense doc ids, again (bench-report.md of
# feat/posting-edge-index, "Medidas definitivas a 1M, segunda parte (a)",
# pre-registered on 2026-11-28). The first try (def1m/p2/timed-dense.sh, in
# the first night chain) ran with def1m/def2.test, a binary built before the
# night harness learned to turn the neighbors of the dataset into dense doc
# ids: every recall came out 0 and no point was found. This copy runs with
# def1m/dense.test (the same tree, m2 8ed921ed59 with the night harness, built
# at 10:03 with that), over a new clone of the index of the simulation
# (/Volumes/v40bench/sim1m/index), since the first try laid its clone out.
# The batch cell of v4.0 is not repeated: it ran in the first try.
# Usage: timed-dense-b.sh [smoke]: with smoke, 200 queries, 20 of them cold,
# one pass with one thread, no layout, no marker, and the clone is removed.
set -u
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
smoke=${1:-}
mode=routing
B=$S/def1m/dense.test
C=$S/def1m/p2/routing-dense-b
V=/Volumes/v40bench/def1m/routing-dense
Q=5000; COLD=500; PASSES=3; THREADS=1,8
if [ "$smoke" = smoke ]; then
  C=$S/def1m/p2/routing-dense-smoke; V=/Volumes/v40bench/def1m/routing-dense-smoke; Q=200; COLD=20; PASSES=1; THREADS=1
fi
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
DROP="ok=0; for try in 1 2 3 4 5; do diskutil unmount '/Volumes/v40bench' > /dev/null 2>&1 && ok=1 && break; sleep 2; done; [ \$ok = 1 ] && diskutil mount 'disk3s7' > /dev/null"
mkdir -p $C $V
find /Volumes/v40bench/def1m/routing-dense /Volumes/v40bench/def1m/routing-dense-smoke -type d -name index -prune -exec rm -rf {} + 2> /dev/null
cp -c -R /Volumes/v40bench/sim1m/index $V/index || exit 3

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
if [ "$smoke" != smoke ]; then
  printf 'the definitive measures at 1M, second part: the timed search of %s over the dense index, again (def1m/p2/timed-dense-b.sh), since %s for about half an hour; taken down by the experiments session\n' "$mode" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
  date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
  while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
  date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"
fi

points() { # state
  date "+== %H:%M:%S points, $1 (idle $(hid_idle) s)"
  (cd $S/diag/m2/adapters/repos/db/vector/postingedge && PE_DENSE=1 PE_DATASET=$D PE_DIR=$V/index PE_CACHE=$mode \
    PE_POINTS=$C/points-$1.json PE_THREADS=8 PE_QUERIES=$Q \
    $B -test.run '^TestNightPoints$' -test.v -test.timeout 0 > $C/points-$1.log 2>&1)
  echo "points $1 exit $?"
}
timed() { # state
  date "+== %Y-%m-%d %H:%M:%S timed, $1 (idle $(hid_idle) s)"
  (cd $S/diag/m2/adapters/repos/db/vector/postingedge && PE_DENSE=1 PE_DATASET=$D PE_DIR=$V/index PE_CACHE=$mode \
    PE_POINTS=$C/points-$1.json PE_OUT=$C/timed-$1.json PE_QUERIES=$Q PE_COLD=$COLD PE_PASSES=$PASSES PE_TIMEDTHREADS=$THREADS \
    PE_DROP="$DROP" $B -test.run '^TestNightTimed$' -test.v -test.timeout 0 > $C/timed-$1.log 2>&1)
  echo "timed $1 exit $?"
}
layout() {
  date "+== %H:%M:%S layout (idle $(hid_idle) s)"
  (cd $S/diag/m2/adapters/repos/db/vector/postingedge && PE_DIR=$V/index PE_CACHE=$mode PE_LAYOUT=1 PE_OUT=$C/layout.json \
    $B -test.run '^TestNightLayout$' -test.v -test.timeout 0 > $C/layout.log 2>&1)
  echo "layout exit $?"
}

points asleft
timed asleft
if [ "$smoke" = smoke ]; then
  find /Volumes/v40bench/def1m/routing-dense-smoke -type d -name index -prune -exec rm -rf {} +
  date "+== %Y-%m-%d %H:%M:%S smoke done"
  exit 0
fi
layout
points laidout
timed laidout
date "+== %Y-%m-%d %H:%M:%S done (idle $(hid_idle) s)" | tee $C/end.txt
pmset -g log 2>/dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 5 > $C/pmset-sleep-wake.txt
rm -f /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/timed-session.lock

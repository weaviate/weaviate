#!/bin/bash
# The lever D measured (bench-report.md of feat/posting-edge-index, "Plan B,
# palanca D: el split lee sus vectores antes de tomar el índice",
# pre-registered on 2026-11-28): over clones of the 10M index, with one binary
# (planb/planb-d.test: the bench tree with the four levers, off by default,
# and the clocks of the diagnostic): the queries next to 8 callers with the
# lever off and on, two passes of each, alternated; the inserts alone, off and
# on. And, which does not decide the lever: the four levers on together, the
# configuration of the next branch, at 10M and over a clone of the 1M index
# next to the base. Clones removed after each pass; no index is opened
# itself. No maintenance, the clock started once the segments of the store
# have stood still for 15 s. Nothing here builds. Timed: marker, idle wait,
# caffeinate.
# Usage: leverd.sh [smoke]: with smoke, over clones of the 100k index, 15 s,
# one pass off, one on and one with every lever, and no marker.
set -u
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
smoke=${1:-}
X=$S/diag
L=$S/leverd/run
B=$S/planb/planb-d.test
V=/Volumes/v40bench/grow10m
D=$HOME/Documents/datasets/wikidpr-10m-e5-inplace.bin
D1=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
P=adapters/repos/db/vector/postingedge
ALL="PE_APPLYCHUNK=8 PE_BUDGETROWS=2 PE_POSTINGMARKS=1 PE_SPLITPREFETCH=1"
[ -x $B ] || { echo "no $B"; exit 4; }
[ "$smoke" = smoke ] && L=$S/leverd/smoke
mkdir -p $L $V/clones $S/leverd/clones /Volumes/v40bench/sim1m/clone

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
if [ "$smoke" != smoke ]; then
  printf 'the lever D measured at 10M, and every lever together at 10M and at 1M (leverd/leverd.sh), timed, since %s for about forty minutes; taken down by the experiments session\n' "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
  date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
  while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
  date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"
fi

clear_clones() {
  find /Volumes/v40bench/grow10m/clones -type d -name index -prune -exec rm -rf {} +
  find /Volumes/v40bench/sim1m/clone -type d -name index -prune -exec rm -rf {} +
  find /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/leverd/clones -type d -name index -prune -exec rm -rf {} +
}

# run <size> <name> <test> [NAME=value ...]
run() {
  local size=$1 name=$2 test=$3
  shift 3
  local C=$L/$name dir data=$D
  mkdir -p $C
  case $size in
  100k)
    dir=$S/leverd/clones/$name/index
    mkdir -p $S/leverd/clones/$name
    cp -c -R $X/i100k/index $dir || exit 3
    set -- PE_ROWS=100000 "$@"
    ;;
  1m)
    dir=/Volumes/v40bench/sim1m/clone/index
    data=$D1
    cp -c -R /Volumes/v40bench/sim1m/index $dir || exit 3
    find $dir/lsm -type f -exec cat {} + > /dev/null
    ;;
  10m)
    local free=$(df -k $V | tail -n 1 | awk '{print int($4/1048576)}')
    if [ "$free" -lt 10 ]; then
      date "+== %H:%M:%S $name NOT RUN: $free GiB free, under 10"
      return
    fi
    dir=$V/clones/$name/index
    mkdir -p $V/clones/$name
    cp -c -R $V/index $dir || exit 3
    find $dir/lsm -type f -exec cat {} + > /dev/null
    ;;
  esac
  date "+== %H:%M:%S $name: $test $* (idle $(hid_idle) s)"
  (cd $S/planb/src/$P && exec env PE_DATASET=$data PE_DIR=$dir PE_OUT=$C/result.json PE_NOMAINTENANCE=1 PE_SETTLE=15 "$@" \
    $B -test.run "^$test\$" -test.v -test.timeout 0 > $C/run.log 2>&1) &
  local pid=$!
  python3 -I -B $X/monitor.py $pid $C/monitor.jsonl 2 > $C/monitor.err 2>&1 &
  wait $pid
  echo "$name exit $?"
  wait
  clear_clones
}

if [ "$smoke" = smoke ]; then
  QS="PE_EF=17 PE_QTHREADS=1 PE_CALLERS=8 PE_SECONDS=15 PE_NVECTORS=30000"
  run 100k s-off TestDiagQueries $QS
  run 100k s-on TestDiagQueries $QS PE_SPLITPREFETCH=1
  run 100k s-all TestDiagQueries $QS $ALL
  run 100k s-ins-on TestDiagInserts PE_CALLERS=8 PE_N=4000 PE_SPLITPREFETCH=1
  date "+== %Y-%m-%d %H:%M:%S smoke done"
  exit 0
fi

QI="PE_EF=24 PE_QTHREADS=1 PE_CALLERS=8 PE_SECONDS=180 PE_NVECTORS=60000"
for round in a b; do
  run 10m d-off-$round TestDiagQueries $QI
  run 10m d-on-$round TestDiagQueries $QI PE_SPLITPREFETCH=1
done
run 10m d-ins-off TestDiagInserts PE_CALLERS=8 PE_N=16000
run 10m d-ins-on TestDiagInserts PE_CALLERS=8 PE_N=16000 PE_SPLITPREFETCH=1
# Every lever together: the configuration of the next branch. Not deciding.
run 10m all-on TestDiagQueries $QI $ALL
run 10m all-ins-on TestDiagInserts PE_CALLERS=8 PE_N=16000 $ALL
Q1="PE_EF=21 PE_QTHREADS=1 PE_CALLERS=8 PE_SECONDS=60 PE_NVECTORS=60000"
run 1m q1m-base TestDiagQueries $Q1
run 1m q1m-all TestDiagQueries $Q1 $ALL

date "+== %Y-%m-%d %H:%M:%S done (idle $(hid_idle) s)" | tee $L/end.txt
pmset -g log 2>/dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 5 > $L/pmset-sleep-wake.txt
rm -f /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/timed-session.lock

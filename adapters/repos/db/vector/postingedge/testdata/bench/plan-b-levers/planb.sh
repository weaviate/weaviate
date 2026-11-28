#!/bin/bash
# The small levers, measured (bench-report.md of feat/posting-edge-index,
# "Plan B: las palancas pequeñas, medidas", pre-registered on 2026-11-28):
# over clones of the 10M index, with one binary (planb/planb.test: the base
# with the levers, off by default, and the clocks of the diagnostic):
# the queries next to 8 callers with the batch applied whole and in holds of 8
# inserts, with and without the quota of rows by budget; and the search of an
# insert and the inserts with the marks of the deleted vectors read by member
# and by posting. Clones removed after each pass; the index itself is never
# opened. No maintenance, the clock started once the segments of the store
# have stood still for 15 s. Nothing here builds. Timed: marker, idle wait,
# caffeinate.
set -u
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
X=$S/diag
L=$S/planb/run
V=/Volumes/v40bench/grow10m
D=$HOME/Documents/datasets/wikidpr-10m-e5-inplace.bin
P=adapters/repos/db/vector/postingedge
mkdir -p $L $V/clones

printf 'the small levers measured at 10M (planb/planb.sh), timed, since %s for about an hour and a half; taken down by the experiments session\n' "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"

# run <name> <test> [NAME=value ...]
run() {
  local name=$1 test=$2
  shift 2
  local C=$L/$name
  local free=$(df -k $V | tail -n 1 | awk '{print int($4/1048576)}')
  if [ "$free" -lt 10 ]; then
    date "+== %H:%M:%S $name NOT RUN: $free GiB free, under 10"
    return
  fi
  mkdir -p $C $V/clones/$name
  cp -c -R $V/index $V/clones/$name/index || exit 3
  find $V/clones/$name/index/lsm -type f -exec cat {} + > /dev/null
  date "+== %H:%M:%S $name: $test $* (idle $(hid_idle) s)"
  (cd $S/planb/src/$P && exec env PE_DATASET=$D PE_DIR=$V/clones/$name/index PE_OUT=$C/result.json PE_NOMAINTENANCE=1 PE_SETTLE=15 "$@" \
    $S/planb/planb.test -test.run "^$test\$" -test.v -test.timeout 0 > $C/run.log 2>&1) &
  local pid=$!
  python3 -I -B $X/monitor.py $pid $C/monitor.jsonl 2 > $C/monitor.err 2>&1 &
  wait $pid
  echo "$name exit $?"
  wait
  find /Volumes/v40bench/grow10m/clones -type d -name index -prune -exec rm -rf {} +
}

# Lever A: the holds of the index while a batch is applied.
QI="PE_EF=24 PE_QTHREADS=1 PE_CALLERS=8 PE_SECONDS=180 PE_NVECTORS=60000"
run a-base TestDiagQueries $QI
run a-chunk8 TestDiagQueries $QI PE_APPLYCHUNK=8
run a-chunk8-rows2 TestDiagQueries $QI PE_APPLYCHUNK=8 PE_BUDGETROWS=2
run a-rows16 TestDiagQueries $QI PE_BUDGETROWS=16
run a-chunk1-rows1 TestDiagQueries $QI PE_APPLYCHUNK=1 PE_BUDGETROWS=1
# The inserts alone, for their rate without the thread of queries.
run a-ins-base TestDiagInserts PE_CALLERS=8 PE_N=16000
run a-ins-chunk8-rows2 TestDiagInserts PE_CALLERS=8 PE_N=16000 PE_APPLYCHUNK=8 PE_BUDGETROWS=2
run a-ins-chunk1-rows1 TestDiagInserts PE_CALLERS=8 PE_N=16000 PE_APPLYCHUNK=1 PE_BUDGETROWS=1

# Lever B: the marks of the deleted vectors, by member and by posting.
for round in a b; do
  run b-member-$round TestDiagSearch PE_THREADS=1 PE_N=8000
  run b-posting-$round TestDiagSearch PE_THREADS=1 PE_N=8000 PE_POSTINGMARKS=1
done
run b-ins-member TestDiagInserts PE_CALLERS=8 PE_N=8000
run b-ins-posting TestDiagInserts PE_CALLERS=8 PE_N=8000 PE_POSTINGMARKS=1

date "+== %Y-%m-%d %H:%M:%S done (idle $(hid_idle) s)" | tee $L/end.txt
pmset -g log 2>/dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 5 > $L/pmset-sleep-wake.txt
rm -f /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/timed-session.lock

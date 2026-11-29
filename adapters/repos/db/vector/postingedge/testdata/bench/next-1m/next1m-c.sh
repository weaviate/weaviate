#!/bin/bash
# The next branch at 1M, the cells that follow the levers one at a time
# (bench-report.md of feat/posting-edge-index, "`next` a 1M, las palancas de
# una en una", 2026-11-29): 1M with one caller with the levers that hold, and
# the repeats of the growth with the levers off and with the split reading
# ahead alone, which tell a lever from a draw. The protocol and the binary of
# next1m-b.sh (dbpedia, 990 000 vectors, next/next.test, the levers by the
# environment); after each growth, its heap and its recall and loads. One
# index at a time: each is removed once it is read. Nothing here builds.
# Timed: marker, idle wait, caffeinate.
# Usage: next1m-c.sh <cells> <levers>: the cells are names of c1-on (one
#   caller, the levers given), off-2, off-3 (8 callers, no lever) and
#   prefetch-2, prefetch-3 (8 callers, PE_SPLITPREFETCH=1 alone); the levers,
#   the environment of c1-on, in quotes.
#   next1m-c.sh smoke <levers>: 20 000 rows of c1-on, off-2 and prefetch-2,
#   in their own directory, and no marker.
set -u
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
W=$S/next/1m
B=$S/next/next.test
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
T=$S/proto/src/adapters/repos/db/vector/postingedge
cells=$1
LEVERS=$2
[ -x $B ] || { echo "no $B"; exit 4; }
smoke=""
if [ "$cells" = smoke ]; then
  smoke="PE_ROWS=20000"; W=$S/next/1m-smoke; cells="c1-on off-2 prefetch-2"
fi
mkdir -p $W

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
if [ -z "$smoke" ]; then
  printf 'the next branch at 1M: one caller, and the repeats of the growth (next/next1m-c.sh %s), timed, since %s; taken down by the experiments session\n' "$cells" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
  date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
  while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
  date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"
fi

clear_index() {
  find /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/next/1m /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/next/1m-smoke -type d -name index -prune -exec rm -rf {} + 2> /dev/null
}

ours() { # name callers levers...
  local name=$1 callers=$2
  shift 2
  local C=$W/$name
  local free=$(df -k $W | tail -n 1 | awk '{print int($4/1048576)}')
  if [ "$free" -lt 16 ]; then
    date "+== %H:%M:%S $name NOT RUN: $free GiB free, under 16"
    return
  fi
  mkdir -p $C
  date "+== %Y-%m-%d %H:%M:%S $name: grow, routing, $callers callers, levers: $* (idle $(hid_idle) s)"
  (cd $T && exec env PE_DATASET=$D PE_DIR=$C/index PE_OUT=$C/grow.json PE_CALLERS=$callers PE_CACHE=routing \
    PE_STRETCH=60 PE_MINFREE=3 $smoke "$@" $B -test.run '^TestNightGrow$' -test.v -test.timeout 0 > $C/grow.log 2>&1) &
  local pid=$!
  python3 -I -B $S/def1m/monitor.py $pid $C/monitor.jsonl 10 > $C/monitor.err 2>&1 &
  wait $pid
  echo "$name grow exit $?"
  wait
  date "+== %H:%M:%S $name: heap"
  (cd $T && env PE_DIR=$C/index PE_CACHE=routing PE_HEAP=$C/heap.heap PE_OUT=$C/heap.json "$@" \
    $B -test.run '^TestNightHeap$' -test.v -test.timeout 0 -test.memprofilerate=1 > $C/heap.log 2>&1)
  echo "$name heap exit $?"
  date "+== %H:%M:%S $name: points"
  (cd $T && env PE_DATASET=$D PE_DIR=$C/index PE_CACHE=routing PE_POINTS=$C/points.json PE_THREADS=8 PE_QUERIES=1000 $smoke "$@" \
    $B -test.run '^TestNightPoints$' -test.v -test.timeout 0 > $C/points.log 2>&1)
  echo "$name points exit $?"
  clear_index
}

for cell in $cells; do
  case $cell in
  c1-on) ours c1-on 1 $LEVERS ;;
  off-2 | off-3) ours $cell 8 ;;
  prefetch-2 | prefetch-3) ours $cell 8 PE_SPLITPREFETCH=1 ;;
  *) echo "no cell $cell" ;;
  esac
done

if [ -n "$smoke" ]; then
  date "+== %Y-%m-%d %H:%M:%S smoke done"
  exit 0
fi
date "+== %Y-%m-%d %H:%M:%S done (idle $(hid_idle) s)" | tee $W/end-$(date '+%H%M').txt
pmset -g log 2>/dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 5 > $W/pmset-sleep-wake.txt
rm -f /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/timed-session.lock

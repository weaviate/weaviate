#!/bin/bash
# 10M of wiki-dpr grown by inserts with the next branch (bench-report.md of
# feat/posting-edge-index, "Las medidas de next", pre-registered on
# 2026-11-28): the invocation of the growth of the base (grow10m/grow.sh: 8
# callers, codes in memory, a stretch every 300 s), with next/next.test and
# the levers by the environment; then its points over the 1 000 queries of
# the dataset. The index stays where it is grown. Nothing here builds. Timed:
# marker, idle wait, caffeinate.
# Usage: next10m.sh "<levers>"; next10m.sh smoke "<levers>": the first 20 000
#   rows, no marker, and the index is removed.
set -u
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
G=$S/next/10m
B=$S/next/next.test
D=$HOME/Documents/datasets/wikidpr-10m-e5-inplace.bin
T=$S/proto/src/adapters/repos/db/vector/postingedge
smoke=""
if [ "$1" = smoke ]; then
  smoke="PE_ROWS=20000"; G=$S/next/10m-smoke; shift
fi
LEVERS=$1
[ -x $B ] || { echo "no $B"; exit 4; }
mkdir -p $G
[ -e $G/index ] && { echo "$G/index exists already"; exit 5; }

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
if [ -z "$smoke" ]; then
  printf '10M of wiki-dpr grown by inserts with the next branch (next/next10m.sh), timed, since %s for about nine hours; taken down by the experiments session\n' "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
  date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
  while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
  date "+== %H:%M:%S idle for $(hid_idle) s"
fi

date "+== %Y-%m-%d %H:%M:%S grow, levers: $LEVERS" | tee $G/start.txt
(cd $T && exec env PE_DATASET=$D PE_DIR=$G/index PE_OUT=$G/grow.json PE_CALLERS=8 PE_STRETCH=300 PE_MINFREE=4 $smoke $LEVERS \
  $B -test.run '^TestNightGrow$' -test.v -test.timeout 0 > $G/grow.log 2>&1) &
pid=$!
python3 -I -B $S/def1m/monitor.py $pid $G/monitor.jsonl 30 > $G/monitor.err 2>&1 &
wait $pid
echo "grow exit $?"
wait
date "+== %H:%M:%S points"
(cd $T && env PE_DATASET=$D PE_DIR=$G/index PE_CACHE=routing PE_POINTS=$G/points.json PE_THREADS=8 $smoke $LEVERS \
  $B -test.run '^TestNightPoints$' -test.v -test.timeout 0 > $G/points.log 2>&1)
echo "points exit $?"
du -sk $G/index | awk '{printf "index: %.1f GB\n", $1/976562.5}'
if [ -n "$smoke" ]; then
  find /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/next/10m-smoke -type d -name index -prune -exec rm -rf {} +
  date "+== %Y-%m-%d %H:%M:%S smoke done"
  exit 0
fi
date "+== %Y-%m-%d %H:%M:%S done" | tee $G/end.txt
pmset -g log 2>/dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 8 > $G/pmset-sleep-wake.txt
rm -f /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/timed-session.lock

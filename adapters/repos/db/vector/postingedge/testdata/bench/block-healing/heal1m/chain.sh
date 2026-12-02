#!/bin/bash
# The ingest of one shard at 1M with queries running, the four indexes
# (bench-report.md of feat/posting-edge-index, "El sanado por bloques en el
# índice real: el prototipo y su medida", pre-registered on 2 December, and
# its amendment 1 of c5fd2929fc): dbpedia 1M (990 000 vectors of 1536
# dimensions), 8 callers in batches of 100 as the night harness, in the order
# base-a, base-b, next, heal, HFresh. The base is grown twice, with the same
# binary and invocation; HEAL1M_BASE_B=0 leaves base-b out, and the reader
# then takes next's six growths of 29 November as the reference.
#
# Queries during the ingest: one goroutine, the first 1 000 queries of the
# dataset in a loop, 50 a second on a fixed grid (an instant missed by a
# late query is dropped), from the end of the base (10 000 vectors in) until
# settled; ef 21 for the posting-edge index (0.95 on the base grown at 1M by 8
# callers, def1m routing-c8), searchProbe 145 with rescoreLimit 350 for
# HFresh (0.95 on its 1M built by inserts, bench-report "Criterio 4"); a
# concurrency budget of 8 for both. Recall at k = 10 against the vectors in
# when each query started (TestHeal1MTruth). After settled, the ef curve
# (TestHeal1MPoints) and the searchProbe sweep (in TestHFreshHeal1M).
#
# Nothing here builds: build.sh does, before (base next hfresh; heal once the
# prototype is there). Timed: the marker, the smokes, the wait for 15 minutes
# of an idle machine, under caffeinate -i -s, and before every timed run a
# wait until no process takes more than 1.5 cores. One index at a time, each
# removed once read, none started with less than 16 GiB free.
#
# Wall time, step by step (idle machine; from def1m of 28 November and the
# smokes of 2 December, which ran next to the untimed 10M count):
#   check of the binaries, marker                 0 min
#   truth over the 990 000 places                ~1.5 min (once; kept if there)
#   smokes at 50 000: base, next, heal, HFresh    ~5 min (~1.5 + 1.5 + 1 + 1)
#   wait for 900 s of idle                        15 min if the machine was in use, 0 if already idle
#   base-a: grow ~26 min (1 478 s in def1m + the queries), points ~0.5   ~27 min
#   base-b: the same                              ~27 min (HEAL1M_BASE_B=0: 0)
#   next: grow ~24 min (1 395 s on 29 Nov), points ~0.5                  ~25 min
#   heal: not known; the criterion would be ~5 min settled, capped at 60 min ~5 to 60 min
#   HFresh: rows ~1, objects ~0.5, ingest and queues ~4 (198 s in def1m), sweep ~2   ~8 min
#   total with base-b about 2 h (heal at 10 min); without it about 1 h 30
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
W=$S/heal1m
R=$W/runs
X=/Volumes/v40bench/heal1m
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
TRUTH=$W/truth-dbpedia-1000q.bin
BASE_BIN=$W/postingedge-vh1base.test
NEXT_BIN=$W/postingedge-vh1next.test
HEAL_BIN=$W/postingedge-vh1heal.test
HF_BIN=$W/hfresh-vh1.test
BASE_PKG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/reach/src/adapters/repos/db/vector/postingedge
NEXT_PKG=$S/nextwt/adapters/repos/db/vector/postingedge
HEAL_PKG=$S/healwt/adapters/repos/db/vector/postingedge
HF_PKG=$S/prop/integ/adapters/repos/db/vector/hfresh
BASE_B=${HEAL1M_BASE_B:-1}
HEAL_WORKERS=${HEAL1M_HEAL_WORKERS:-}
EF=21
PROBE=145
PACE=50
SMOKE_N=50000

if [ -z "${HEAL1M_CAFFEINATED:-}" ]; then
  exec env HEAL1M_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$@"
fi

# The binaries, before anything: the prototype's is the placeholder step.
missing=0
for bin in $BASE_BIN $NEXT_BIN $HF_BIN; do
  if [ ! -x "$bin" ]; then
    echo "NOT RUN: $bin is missing; bash $W/build.sh base next hfresh"
    missing=1
  fi
done
if [ ! -x "$HEAL_BIN" ]; then
  echo "NOT RUN: the binary of the prototype, $HEAL_BIN, is not there yet."
  echo "  Once feat/posting-edge-heal compiles and its tests pass: bash $W/build.sh heal"
  echo "  (it builds the tree of the prototype with the harness laid over by -overlay; if the prototype"
  echo "  renamed healConfig.workers, healStats, growHealStats.RecentVectors or fetchedSearch.record, fix"
  echo "  $W/harness/postingedge/bench_heal1m_heal_test.go first)."
  missing=1
fi
[ "$missing" = 0 ] || exit 1
if [ -n "$(bash $S/timed-check.sh)" ]; then
  echo "NOT RUN: $(bash $S/timed-check.sh)"
  exit 1
fi

runs="base-a"
[ "$BASE_B" = 1 ] && runs="$runs base-b"
runs="$runs next heal hfresh"
printf 'the ingest at 1M with queries, the four indexes (heal1m/chain.sh: %s), timed, since %s for about two hours; taken down when the chain ends\n' \
  "$runs" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
trap 'rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock' EXIT
mkdir -p $R $X
for bin in $BASE_BIN $NEXT_BIN $HEAL_BIN $HF_BIN; do
  cat "$bin.src.txt" 2> /dev/null | head -2
done

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
ioreg_written() { ioreg -c IOBlockStorageDriver -r -w0 | grep -o '"Bytes (Write)"=[0-9]*' | awk -F= '{s += $2} END {printf "%d\n", s}'; }
room() {
  local free=$(df -k $X | tail -n 1 | awk '{print int($4/1048576)}')
  if [ "$free" -lt 16 ]; then
    date "+== %H:%M:%S $1 NOT RUN: $free GiB free, under 16"
    return 1
  fi
  return 0
}
clear_index() {
  find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -prune -exec rm -rf {} +
}
# quiet waits, before a timed run, until no process takes more than one and
# a half cores (the untimed counts of other sessions, which the idle wait does
# not see), logging what it waits for once a minute.
quiet() {
  [ "${TIMED:-0}" = 1 ] || return 0
  local busy
  while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
    date "+== %H:%M:%S $1 waits for a busy machine: $(echo $busy | cut -c1-160)"
    sleep 60
  done
}

# ours name binary package n out heal: the grow with the queries, then the
# points; n is 0 for all the rows.
ours() {
  local name=$1 bin=$2 pkg=$3 n=$4 C=$5 heal=$6
  local healenv=""
  [ "$heal" = 1 ] && healenv="PE_HEAL=1 PE_HEAL_WORKERS=$HEAL_WORKERS"
  room $name || return 1
  quiet $name
  mkdir -p $C
  date "+== %Y-%m-%d %H:%M:%S $name: grow with the queries, n=$n"
  ioreg_written > $C/ioreg-before.txt
  (cd $pkg && exec env PE_DATASET=$D PE_DIR=$X/$name PE_OUT=$C/result.json PE_TRUTH=$TRUTH PE_LABEL=$name PE_N=$n \
    PE_CALLERS=8 PE_CACHE=routing PE_EF=$EF PE_PACE=$PACE PE_QUERIES=1000 PE_QSTART=10000 PE_QBUDGET=8 \
    PE_STRETCH=60 PE_MINFREE=3 PE_SETTLEMAX=3600 $healenv \
    $bin -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0 > $C/grow.log 2>&1)
  local status=$?
  ioreg_written > $C/ioreg-after.txt
  echo "$name grow exit $status"
  if [ $status = 0 ]; then
    date "+== %H:%M:%S $name: points"
    (cd $pkg && exec env PE_DATASET=$D PE_DIR=$X/$name PE_OUT=$C/result.json PE_TRUTH=$TRUTH PE_AFTER=1 PE_CACHE=routing \
      PE_THREADS=8 PE_QUERIES=1000 PE_QBUDGET=8 $healenv \
      $bin -test.run '^TestHeal1MPoints$' -test.v -test.timeout 0 > $C/points.log 2>&1)
    status=$?
    echo "$name points exit $status"
  fi
  du -sk $X/$name 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}'
  clear_index
  return $status
}

hfresh() { # name n out
  local name=$1 n=$2 C=$3
  room $name || return 1
  quiet $name
  mkdir -p $C
  date "+== %Y-%m-%d %H:%M:%S $name: HFresh, 8 writers, with the queries, n=$n"
  ioreg_written > $C/ioreg-before.txt
  (cd $HF_PKG && exec $HF_BIN -test.run '^TestHFreshHeal1M$' -test.v -test.timeout 0 \
    -bench.hfresh.dataset $D -bench.hfresh.dir $X/$name -bench.hfresh.writers 8 -bench.hfresh.out $C/result.json \
    -bench.heal.truth $TRUTH -bench.heal.label $name -bench.heal.n $n -bench.heal.probe $PROBE -bench.heal.pace $PACE \
    -bench.heal.qset 1000 -bench.heal.qstart 10000 -bench.heal.minfree 3 > $C/run.log 2>&1)
  local status=$?
  ioreg_written > $C/ioreg-after.txt
  echo "$name exit $status"
  du -sk $X/$name 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}'
  clear_index
  return $status
}

# The truth, untimed, once.
date "+== %Y-%m-%d %H:%M:%S the truth"
(cd $BASE_PKG && exec env PE_DATASET=$D PE_TRUTH=$TRUTH PE_QUERIES=1000 \
  $BASE_BIN -test.run '^TestHeal1MTruth$' -test.v -test.timeout 0 > $W/truth.log 2>&1) || {
  echo "the truth failed: $W/truth.log"
  exit 1
}
tail -n 3 $W/truth.log | head -n 1

# The smokes: every invocation of the timed runs, at 50 000 vectors. One that
# fails stops the chain before anything is timed.
clear_index
ok=1
ours smoke-base $BASE_BIN $BASE_PKG $SMOKE_N $R/smoke/base 0 || ok=0
[ $ok = 1 ] && { ours smoke-next $NEXT_BIN $NEXT_PKG $SMOKE_N $R/smoke/next 0 || ok=0; }
[ $ok = 1 ] && { ours smoke-heal $HEAL_BIN $HEAL_PKG $SMOKE_N $R/smoke/heal 1 || ok=0; }
[ $ok = 1 ] && { hfresh smoke-hfresh $SMOKE_N $R/smoke/hfresh || ok=0; }
if [ $ok != 1 ]; then
  date "+== %H:%M:%S a smoke failed: nothing timed runs"
  exit 1
fi
python3 -I -B $W/table.py $R/smoke --runs base,next,heal,hfresh > $R/smoke/table.txt 2>&1
date "+== %H:%M:%S the smokes passed"

date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"
TIMED=1

ours base-a $BASE_BIN $BASE_PKG 0 $R/base-a 0
[ "$BASE_B" = 1 ] && ours base-b $BASE_BIN $BASE_PKG 0 $R/base-b 0
ours next $NEXT_BIN $NEXT_PKG 0 $R/next 0
ours heal $HEAL_BIN $HEAL_PKG 0 $R/heal 1
hfresh hfresh 0 $R/hfresh

date "+== %Y-%m-%d %H:%M:%S done" | tee $W/end.txt
pmset -g log 2> /dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 5 > $W/pmset-sleep-wake.txt
python3 -I -B $W/table.py $R > $R/table.txt 2>&1
cat $R/table.txt

#!/bin/bash
# The simulation's work per vector healed on the first 300 000 arrivals, for
# the table per vector of the prototype against the simulation
# (heal1m/diag/brief-sim.md, 2 December): TestSimTime part 4 of
# local/diag-insert with the prototype's form, zero:votes16:w8:recent:brake32
# (votes with G = 16 and threshold 0, completion 16/1, crossing by code with
# deposits of 16 and exact reads only at settling, the estimator kept, the
# brake at B = ceil(live postings / 32), 8 workers), as part4-1m-brake of
# heal/time-brake.sh would run it, with three changes, none of them in what
# the run does:
#   - PE_TIME_MAX_ARRIVALS=300000: the arrivals stop at the 300 000th, which
#     are doc ids 0 to 299 999 of the dense 1M index = rows nightOrder[0:300000]
#     of dbpedia, the vectors and the order of the harness's first 300 000;
#     the run then settles what is left (at most B recent vectors);
#   - PE_TIME_CHECKS=30: a checkpoint every 10 000 arrivals, so the one at
#     10 000 (the prototype's base, which it does not heal) and the one at
#     300 000 are there; the measures are in no clock;
#   - PE_TIME_WORK_COUNTERS=1: the counters the simulation lacked (the recent
#     vectors crossed per block, the old lists looked at by code and the
#     entries into them, the entries at settling), off by default.
# The binary is heal1m/diag/sim300k.test, built from local/diag-insert;
# heal/time-brake.test is left as it is. Over an APFS clone of
# /Volumes/v40bench/sim1m/index, never the index itself, with a clone of the
# cache of the postings found ahead (heal/1m/ahead16-1m.bin), so that no run
# here can write to heal/'s.
#
# Usage: sim300k.sh <step> [...]
#   build    gofmt, vet and build heal1m/diag/sim300k.test (-trimpath), with its
#            source commit beside it; refused while a timed measure is on or
#            another compile runs
#   tests    the tests that need no index, the counters' among them; not timed
#   pieces   the counters change nothing: over the clone of 100k, TestSimTime
#            pieces:votes16 with PE_TIME_WORK_COUNTERS=1 against TestSimHeal's
#            form (i) of heal/smoke-brake/pieces-heal-before.json, the same
#            lists and searches at every measure (time.py --same); not timed
#   smoke    the invocation of run in small, not timed: the first
#            SIM300K_SMOKE_ARRIVALS (30 000) arriving, a checkpoint every
#            10 000; results in heal1m/diag/smoke/
#   run      the run: the gate (SIM300K_WAIT=1 waits for it), no process over
#            1.5 cores, the marker, caffeinate -i -s, the run, the readers, the
#            marker down. No idle wait (SIM300K_IDLE=1 adds the 900 s of
#            heal/time-brake.sh) and no second run if touched (the reader says
#            whether it was). Results: heal1m/diag/sim300k.{json,log,md} and
#            sim300k-table.md
#   read     the readers again over heal1m/diag/sim300k.json
#
# Wall: build ~1.5 min; pieces ~3 min; smoke ~3 min; run ~6 to 10 min (the
# 1M copy loaded ~5 s, today's curve ~10 s, the healing of 300 000 ~1.5 min of
# wall at W = 8, 30 measures of ~3 to 15 s each).
# Never edited while it is queued or running.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
DG=$S/heal1m/diag
B=$DG/sim300k.test
PK=adapters/repos/db/vector/postingedge
SRC=$S/diag/src
P=$SRC/$PK
D1=${SIM300K_D1:-$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin}
D10=${SIM300K_D10:-$HOME/Documents/datasets/wikidpr-10m-e5-inplace.bin}
WORDS=zero:votes16:w8:recent:brake32
ARRIVALS=300000
CHECKS=30
SMOKE_ARRIVALS=${SIM300K_SMOKE_ARRIVALS:-30000}
ANCHOR=241
ZERORATE1M=9058
QUERIES=1000
CLONE=/Volumes/v40bench/sim1m/clonesim300k
AHEAD=$DG/ahead16-1m.bin
PIECES_REF=$S/heal/smoke-brake/pieces-heal-before.json
MARK="the simulation's work per vector on the first 300 000 arrivals (heal1m/diag/sim300k.sh run), timed"

[ -f $S/timed-check.sh ] || { echo "no $S/timed-check.sh: no gate to look at"; exit 9; }
hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
busy() { [ -e $S/timed-session.lock ] || [ -n "$(bash $S/timed-check.sh)" ]; }
quiet() {
  if busy; then
    echo "a timed measure is on: $(bash $S/timed-check.sh)"
    exit 9
  fi
}
gate() {
  if busy; then
    [ -n "${SIM300K_WAIT:-}" ] || { echo "a timed measure is on: $(bash $S/timed-check.sh)"; exit 9; }
    date "+== %Y-%m-%d %H:%M:%S waiting for the timed measure that is on to end: $(bash $S/timed-check.sh)"
    while busy; do sleep 60; done
  fi
}
# compiling: another go compile, link or vet running (another session's).
compiling() { pgrep -fl 'darwin_arm64/(compile|link|vet) ' | head -3; }
# cores waits until no process takes more than one and a half cores, as
# heal1m/chain.sh does before a timed run.
cores() {
  local hot
  while hot=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$hot" ]; do
    date "+== %H:%M:%S waiting for a busy machine: $(echo $hot | cut -c1-160)"
    sleep 60
  done
}
idle_wait() {
  date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
  while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
  date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"
}
# unmark takes the marker down only if it is still this script's.
unmark() {
  if [ -e $S/timed-session.lock ] && head -1 $S/timed-session.lock | grep -q 'heal1m/diag/sim300k.sh run'; then
    rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
  fi
}
clone() {
  mkdir -p $CLONE
  find /Volumes/v40bench/sim1m/clonesim300k -type d -name index -prune -exec rm -rf {} +
  cp -c -R /Volumes/v40bench/sim1m/index $CLONE/index
}
unclone() {
  find /Volumes/v40bench/sim1m/clonesim300k -type d -name index -prune -exec rm -rf {} +
}
ahead() {
  [ -f $AHEAD ] || cp -c $S/heal/1m/ahead16-1m.bin $AHEAD
}
# sim out-json arrivals checks: TestSimTime part 4 at 1M with WORDS, cut at
# arrivals, a checkpoint every arrivals/checks.
sim() {
  local out=$1 arrivals=$2 checks=$3
  date "+== %Y-%m-%d %H:%M:%S sim300k.test ${out##*/}: $WORDS, $arrivals arriving, $checks checkpoints (idle $(hid_idle) s)"
  : > $out
  (cd $P && env -u PE_DENSE -u PE_EXACT -u PE_QUERIES -u PE_TIME_MAX_ARRIVALS -u PE_TIME_INSTANTS -u PE_TIME_DRAIN \
    -u PE_HEAL_OVER_95 -u PE_HEAL_OVER_99 -u PE_TIME_AHEAD_CACHE -u PE_TIME_EDGE_RECALL -u PE_TIME_CHECKS \
    -u PE_ESTCACHE -u PE_TIME_WORK_COUNTERS \
    PE_OUT=$out PE_TIME="$WORDS" PE_TIME_ANCHOR=$ANCHOR PE_DEADLINE=0 PE_TIME_ZERO_RATE=$ZERORATE1M PE_DATASET=$D1 \
    PE_DIR=$CLONE/index PE_DENSE=1 PE_QUERIES=$QUERIES PE_TIME_AHEAD_CACHE=$AHEAD PE_TIME_MAX_ARRIVALS=$arrivals \
    PE_TIME_CHECKS=$checks PE_TIME_WORK_COUNTERS=1 \
    $B -test.run '^TestSimTime$' -test.v -test.timeout 0 > ${out%.json}.log 2>&1)
  echo "${out##*/} exit $?"
  grep -h -E '^(--- |FAIL|ok|PASS|panic)|: cut|not started|found ahead|read from|WARNING' ${out%.json}.log
}
# readers json at: heal/time.py's tables and this table per vector.
readers() {
  local json=$1 at=$2 md=${1%.json}.md table=${1%.json}-table.md
  python3 -I -B $S/heal/time.py $json --size 1M > $md 2>&1
  echo "time.py exit $? ($(wc -l < $md) lines in $md)"
  python3 -I -B $DG/sim300k.py $json --at $at --base 10000 --log ${json%.json}.log > $table 2>&1
  echo "sim300k.py exit $? ($(wc -l < $table) lines in $table)"
  echo "touched: $(python3 -I -B $S/heal/time.py $json --touched)"
}

for step in "$@"; do
  case $step in
  build)
    quiet
    if [ -n "$(compiling)" ]; then
      echo "another compile is running: $(compiling)"
      exit 9
    fi
    date "+== %H:%M:%S build"
    (cd $SRC && gofmt -l $PK; go vet -tags postingedgebench ./$PK/ && \
      go test -c -trimpath -tags postingedgebench -o $B ./$PK/) > $DG/sim300k-build.log 2>&1
    status=$?
    echo "build exit $status ($(wc -l < $DG/sim300k-build.log) lines in $DG/sim300k-build.log)"
    if [ $status = 0 ]; then
      (cd $SRC && printf 'built %s from %s at %s (local/diag-insert), go test -c -trimpath -tags postingedgebench\n' \
        "$(date '+%Y-%m-%d %H:%M')" "$SRC" "$(git rev-parse HEAD)" && git status --short | head -20) > $B.src.txt
      head -1 $B.src.txt
    fi
    ;;
  tests)
    quiet
    [ -x $B ] || { echo "no $B"; exit 4; }
    (cd $P && $B -test.run '^(TestSimHealWorkCounters|TestSimTimeSpec|TestSimTimeEnterable|TestSimTimeSecondUntil|TestSimTimeQueuedNotInTruth|TestSimHealCrossAtMost|TestSimTimeAheadCache|TestSimHealVoteHop|TestSimHealVotePrefetch|TestSimTimeEdgeRecall|TestSimEdgeExact|TestSimHealWorkClone|TestSimHeal(Offer|Settle|Part2|Pool|BatchDraw)|TestSimDemandSpec)$' \
      -test.v > $DG/sim300k-tests.log 2>&1)
    echo "the tests that need no index: exit $?"
    grep -h -E '^(--- |FAIL|ok|PASS|panic)' $DG/sim300k-tests.log
    ;;
  pieces)
    quiet
    [ -x $B ] || { echo "no $B"; exit 4; }
    [ -f $PIECES_REF ] || { echo "no $PIECES_REF"; exit 4; }
    O=$DG/smoke
    mkdir -p $O/clone100k
    find /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/smoke/clone100k -type d -name index -prune -exec rm -rf {} +
    cp -c -R $S/diag/i100k/index $O/clone100k/index || exit 3
    date "+== %H:%M:%S pieces:votes16 with the counters on"
    (cd $P && env -u PE_DENSE -u PE_TIME_MAX_ARRIVALS -u PE_TIME_AHEAD_CACHE -u PE_TIME_EDGE_RECALL -u PE_TIME_CHECKS \
      -u PE_ESTCACHE PE_DATASET=$D10 PE_DIR=$O/clone100k/index PE_EXACT=1 PE_QUERIES=300 PE_OUT=$O/pieces-counters.json \
      PE_TIME=pieces:votes16 PE_DEADLINE=0 PE_TIME_WORK_COUNTERS=1 \
      $B -test.run '^TestSimTime$' -test.v -test.timeout 0 > $O/pieces-counters.log 2>&1)
    echo "pieces-counters.json exit $?"
    grep -h -E '^(--- |FAIL|ok|PASS|panic)' $O/pieces-counters.log
    echo "the counters on against TestSimHeal's form (i) before them (it has to be the same):"
    python3 -I -B $S/heal/time.py $O/pieces-counters.json --same $PIECES_REF
    find /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/smoke/clone100k -type d -name index -prune -exec rm -rf {} +
    date "+== %H:%M:%S pieces done"
    ;;
  smoke)
    quiet
    [ -x $B ] || { echo "no $B"; exit 4; }
    O=$DG/smoke
    mkdir -p $O
    ahead
    clone || exit 3
    sim $O/sim300k-smoke.json $SMOKE_ARRIVALS $((SMOKE_ARRIVALS / 10000))
    readers $O/sim300k-smoke.json $SMOKE_ARRIVALS
    unclone
    date "+== %Y-%m-%d %H:%M:%S smoke done"
    ;;
  run)
    [ -x $B ] || { echo "no $B"; exit 4; }
    if [ -z "${SIM300K_CAFFEINATED:-}" ]; then
      exec env SIM300K_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" run
    fi
    gate
    cores
    printf '%s, since %s; taken down by the script when it ends\n' "$MARK" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
    trap unmark EXIT
    [ -n "${SIM300K_IDLE:-}" ] && idle_wait
    ahead
    if clone; then
      find $CLONE/index -type f -exec cat {} + > /dev/null
      sim $DG/sim300k.json $ARRIVALS $CHECKS
      readers $DG/sim300k.json $ARRIVALS
    else
      echo "== the clone could not be made"
    fi
    unclone
    date "+== %Y-%m-%d %H:%M:%S sim300k run done (idle $(hid_idle) s)" | tee $DG/end-sim300k.txt
    unmark
    ;;
  read)
    readers $DG/sim300k.json $ARRIVALS
    ;;
  *)
    echo "no step $step"
    ;;
  esac
done

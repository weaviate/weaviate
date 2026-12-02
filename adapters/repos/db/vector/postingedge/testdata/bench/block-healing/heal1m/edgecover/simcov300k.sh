#!/bin/bash
# The edge coverage of the simulation at 300 000 (heal1m/diag/brief-coverage.md):
# the truth of the sample, shared by the three indexes, and the score of the
# lists of TestSimTime part 4 on the same sample once it settles at the prefix.
#
#   bash simcov300k.sh truth           # the truth, once (kept if it is there)
#   bash simcov300k.sh run <label>     # the simulation's run and its coverage
#   SIMCOV_N=30000 bash simcov300k.sh truth run <label>   # the smoke: a prefix of 30 000
#
# truth: TestSimCoverageTruth of heal1m/diag/simcov300k.test (buildcov.sh sim)
#   over an APFS clone of the dense 1M index of today the simulation copies
#   (/Volumes/v40bench/sim1m/index, never the index itself): the 10 000 places
#   of the first SIMCOV_N (300 000) of the order of arrival drawn with the seed
#   of the coverage, the far candidates of the prefix, the 512 nearest of each
#   among the vectors of the prefix by brute force, and the capacity of each in
#   the index of today; in heal1m/diag/cov<N>-truth.bin. Rows, not doc ids:
#   quality300k.sh scores today's base and the prototype with the same file.
#   Untimed, but it takes every core for a minute or two: not while
#   timed-check.sh prints anything.
# run: TestSimTime with the invocation of sim300k.sh run (zero:votes16:w8:recent:brake32,
#   anchor 241, 9 058 a second, 1 000 queries, dense, its 30 checkpoints and its
#   counters), cut at SIMCOV_N arrivals, and with PE_TIME_COVERAGE: when the run
#   settles at the prefix its lists are scored with the truth, in no clock
#   (heal1m/diag/simcov/<label>/coverage.json, with sim.json and sim.log). The
#   cache of the postings found ahead is a clone of its own
#   (heal1m/diag/cov-ahead16-1m.bin), so that this run can never write the one
#   sim300k.sh reads. Under caffeinate -i -s, refused while timed-check.sh
#   prints anything, after a wait until no process takes more than one and a
#   half cores; with DIAG_MARKER=1 it puts up the marker of a timed session and
#   takes it down at the end if it is still its own.
# Neither step edits sim300k.sh, its binary or its clone.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
DG=$S/heal1m/diag
BIN=$DG/simcov300k.test
P=$S/diag/src/adapters/repos/db/vector/postingedge
D1=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
N=${SIMCOV_N:-300000}
SAMPLE=10000
K=512
TRUTH=$DG/cov$N-truth.bin
CLONE=/Volumes/v40bench/sim1m/clonecov300k
AHEAD=$DG/cov-ahead16-1m.bin
WORDS=zero:votes16:w8:recent:brake32
CHECKS=$((N / 10000))
[ "$CHECKS" -lt 1 ] && CHECKS=1
MARK="the edge coverage of the simulation (heal1m/diag/simcov300k.sh run, $N arrivals)"

if [ -z "${SIMCOV_CAFFEINATED:-}" ]; then
  exec env SIMCOV_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$@"
fi
[ -x "$BIN" ] || { echo "NOT RUN: $BIN is missing; bash $DG/buildcov.sh sim"; exit 1; }
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT RUN, the machine is not free: $gate"
  exit 1
fi
[ -d /Volumes/v40bench/sim1m/index ] || { echo "NOT RUN: /Volumes/v40bench/sim1m/index is not there"; exit 1; }

marked=0
unclone() {
  find /Volumes/v40bench/sim1m/clonecov300k -mindepth 1 -maxdepth 1 -type d -name index -prune -exec rm -rf {} +
}
cleanup() {
  unclone
  if [ "$marked" = 1 ] && [ -e $S/timed-session.lock ] && head -1 $S/timed-session.lock | grep -q 'heal1m/diag/simcov300k.sh run'; then
    rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
  fi
}
trap cleanup EXIT
trap 'echo "stopped by a signal"; exit 130' INT TERM
clone() {
  mkdir -p $CLONE
  unclone
  cp -c -R /Volumes/v40bench/sim1m/index $CLONE/index
}
cores() {
  local hot
  while hot=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$hot" ]; do
    date "+== %H:%M:%S waiting for a busy machine: $(echo $hot | cut -c1-160)"
    sleep 60
  done
}

while [ $# -gt 0 ]; do
  step=$1
  shift
  case $step in
  truth)
    if [ -f "$TRUTH" ]; then
      echo "== $TRUTH is there: TestSimCoverageTruth keeps it if it is of the same prefix, sample, K and seed"
    fi
    clone || exit 3
    date "+== %Y-%m-%d %H:%M:%S the truth of the coverage: prefix $N, sample $SAMPLE, K $K"
    (cd $P && env -u PE_TIME PE_DATASET=$D1 PE_DIR=$CLONE/index PE_DENSE=1 PE_COV_TRUTH=$TRUTH PE_COV_PREFIX=$N \
      PE_COV_SAMPLE=$SAMPLE PE_COV_K=$K $BIN -test.run '^TestSimCoverageTruth$' -test.v -test.timeout 0) > $DG/cov$N-truth.log 2>&1
    status=$?
    unclone
    grep -h -E '^(--- |FAIL|ok|PASS|panic)|the truth of the edge coverage|kept' $DG/cov$N-truth.log | cut -c1-400
    echo "truth exit $status"
    [ $status = 0 ] || exit $status
    ;;
  run)
    label=${1:-}
    shift
    case $label in
    "" | *[!A-Za-z0-9._-]*)
      echo "usage: simcov300k.sh run <label>, a label of letters, digits, '.', '_' and '-'"
      exit 1
      ;;
    esac
    [ -f "$TRUTH" ] || { echo "NOT RUN: no $TRUTH; bash $DG/simcov300k.sh truth first (SIMCOV_N=$N)"; exit 1; }
    C=$DG/simcov/$label
    if [ -e "$C" ] && [ -n "$(ls -A "$C")" ]; then
      echo "NOT RUN: $C holds the results of a run already; take another label"
      exit 1
    fi
    mkdir -p $C
    cores
    if [ "${DIAG_MARKER:-0}" = 1 ]; then
      printf '%s, since %s; taken down when it ends\n' "$MARK" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
      marked=1
    fi
    [ -f $AHEAD ] || cp -c $DG/ahead16-1m.bin $AHEAD
    clone || exit 3
    find $CLONE/index -type f -exec cat {} + > /dev/null
    cp $BIN.src.txt $C/binary.src.txt 2> /dev/null
    {
      echo "label $label"
      echo "arrivals $N"
      echo "words $WORDS"
      echo "checks $CHECKS"
      echo "truth $TRUTH"
    } > $C/settings.txt
    date "+== %Y-%m-%d %H:%M:%S simcov300k.test $label: $WORDS, $N arriving, $CHECKS checkpoints, scored with $TRUTH"
    (cd $P && env -u PE_EXACT -u PE_TIME_INSTANTS -u PE_TIME_DRAIN -u PE_HEAL_OVER_95 -u PE_HEAL_OVER_99 \
      -u PE_TIME_EDGE_RECALL -u PE_ESTCACHE \
      PE_OUT=$C/sim.json PE_TIME="$WORDS" PE_TIME_ANCHOR=241 PE_DEADLINE=0 PE_TIME_ZERO_RATE=9058 PE_DATASET=$D1 \
      PE_DIR=$CLONE/index PE_DENSE=1 PE_QUERIES=1000 PE_TIME_AHEAD_CACHE=$AHEAD PE_TIME_MAX_ARRIVALS=$N \
      PE_TIME_CHECKS=$CHECKS PE_TIME_WORK_COUNTERS=1 PE_TIME_COVERAGE=$TRUTH PE_TIME_COVERAGE_OUT=$C/coverage.json \
      $BIN -test.run '^TestSimTime$' -test.v -test.timeout 0) > $C/sim.log 2>&1
    status=$?
    unclone
    echo "$label exit $status"
    grep -h -E '^(--- |FAIL|ok|PASS|panic)|: cut|not started|read from|WARNING|the edge coverage of' $C/sim.log | cut -c1-400
    grep -h -E ', settled: (all|last 10 %|split after arrival|completed|far) ' $C/sim.log | cut -c1-300
    date "+== %Y-%m-%d %H:%M:%S simcov300k run $label done"
    [ $status = 0 ] || exit $status
    ;;
  *)
    echo "no step $step (truth, run <label>)"
    exit 1
    ;;
  esac
done

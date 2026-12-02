#!/bin/bash
# The quality at 0.99 and the edge coverage of today's base and of the prototype
# grown to 300 000 (heal1m/diag/brief-coverage.md):
#
#   bash quality300k.sh <base|heal> <label>
#   QUALITY_N=30000 bash quality300k.sh <base|heal> <label>    # the smoke
#
# It grows the index with TestHeal1MGrow as heal1m/chain.sh's ours does (dbpedia
# in the order of the night, 8 callers in batches of 100, the queries during the
# ingest at ef 21, 50 a second from 10 000 vectors in; for heal, PE_HEAL=1 and
# HEAL1M_HEAL_WORKERS as chain.sh passes them, settled when no recent vector is
# left), with PE_N=QUALITY_N (300 000), no timing of the healing and no profile,
# and two switches of the coverage: PE_ARRIVAL_POSTINGS (the posting of every
# vector right after its round) and, for heal, PE_HEAL_MARKS (the vectors the
# completion found badly covered and those it completed). The index is kept
# (/Volumes/v40bench/heal1m/q300k-<label>); then:
#   - an APFS clone of it for the coverage, taken before anything else opens it;
#   - TestHeal1MPoints on the index, as chain.sh runs it: the smallest ef at
#     0.95 and at 0.99 and the loads there, against the truth of the 1 000
#     queries over the vectors present (truth-dbpedia-1000q.bin keeps, for
#     every query, every vector that was among its 10 nearest when it arrived,
#     with its place: the 10 nearest among the first 300 000 are exact);
#   - TestHeal1MCoverage on the clone, with the truth of the coverage of the
#     same prefix (heal1m/diag/cov<N>-truth.bin, from simcov300k.sh truth);
#   - the index and its clone removed with a find of a literal path.
# Results in heal1m/diag/q300k/<label>/: result.json (the grow and "after", the
# points), coverage.json, arrival-postings.bin, heal-marks.json (heal), the logs.
#
# Binaries: heal1m/diag/postingedge-covbase.test and postingedge-covheal.test
# (buildcov.sh base heal). Under caffeinate -i -s; refused while timed-check.sh
# prints anything, with results already under the label, with a q300k- index
# left, or with less than 16 GiB free; then a wait until no process takes more
# than one and a half cores. DIAG_MARKER=1 puts up the marker of a timed session
# and takes it down at the end, as run300k.sh does. Never with heal1m/chain.sh:
# its clear_index removes every directory under /Volumes/v40bench/heal1m.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
W=$S/heal1m
DG=$W/diag
kind=${1:-}
label=${2:-}
case $kind in
base)
  BIN=$DG/postingedge-covbase.test
  PKG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/reach/src/adapters/repos/db/vector/postingedge
  ;;
heal)
  # Q300K_BIN and Q300K_TREE run a fix of the prototype built from its own
  # tree with the same harness (heal1m/diag/buildfix.sh); default, the
  # prototype as the coverage subagent built it.
  BIN=${Q300K_BIN:-$DG/postingedge-covheal.test}
  PKG=${Q300K_TREE:-$S/healwt}/adapters/repos/db/vector/postingedge
  ;;
*)
  echo "usage: bash quality300k.sh <base|heal> <label>"
  exit 1
  ;;
esac
case $label in
"" | *[!A-Za-z0-9._-]*)
  echo "usage: bash quality300k.sh <base|heal> <label>, a label of letters, digits, '.', '_' and '-'"
  exit 1
  ;;
esac
N=${QUALITY_N:-300000}
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
TRUTH=$W/truth-dbpedia-1000q.bin
COVTRUTH=$DG/cov$N-truth.bin
X=/Volumes/v40bench/heal1m
IDX=$X/q300k-$label
CLONE=$X/q300k-$label-cov
C=$DG/q300k/$label
HEAL_WORKERS=${HEAL1M_HEAL_WORKERS:-}
EF=21
PACE=50

if [ -z "${QUALITY_CAFFEINATED:-}" ]; then
  exec env QUALITY_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$@"
fi

if [ ! -x "$BIN" ]; then
  echo "NOT RUN: $BIN is missing; bash $DG/buildcov.sh $kind"
  exit 1
fi
if [ ! -f "$COVTRUTH" ]; then
  echo "NOT RUN: no truth of the coverage at $N, $COVTRUTH; SIMCOV_N=$N bash $DG/simcov300k.sh truth"
  exit 1
fi
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT RUN, the machine is not free: $gate"
  exit 1
fi
if [ -e "$C" ] && [ -n "$(ls -A "$C")" ]; then
  echo "NOT RUN: $C holds the results of a run already; take another label"
  exit 1
fi
if [ ! -d /Volumes/v40bench ]; then
  echo "NOT RUN: /Volumes/v40bench is not mounted"
  exit 1
fi
left=$(find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'q300k-*' 2> /dev/null)
if [ -n "$left" ]; then
  echo "NOT RUN: an index of an earlier run is left: $left"
  echo "  find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'q300k-*' -prune -exec rm -rf {} +"
  exit 1
fi
free=$(df -k /Volumes/v40bench | tail -n 1 | awk '{print int($4/1048576)}')
if [ "$free" -lt 16 ]; then
  echo "NOT RUN: $free GiB free on /Volumes/v40bench, under 16"
  exit 1
fi

mkdir -p "$C" "$X"
log() { date "+== %Y-%m-%d %H:%M:%S $*" | tee -a "$C/run.log"; }
marked=0
cleanup() {
  find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'q300k-*' -prune -exec rm -rf {} +
  if [ "$marked" = 1 ] && [ -e $S/timed-session.lock ] && head -1 $S/timed-session.lock | grep -q 'heal1m/diag/quality300k.sh'; then
    rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
  fi
}
trap cleanup EXIT
trap 'log "stopped by a signal"; exit 130' INT TERM

if [ "${DIAG_MARKER:-0}" = 1 ]; then
  printf 'the quality and the edge coverage at %d (heal1m/diag/quality300k.sh %s %s), since %s; taken down when it ends\n' \
    "$N" "$kind" "$label" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
  marked=1
fi

healenv=()
marks=()
if [ "$kind" = heal ]; then
  healenv=(PE_HEAL=1 "PE_HEAL_WORKERS=$HEAL_WORKERS")
  # Q300K_TIMING=1: the split of the workers' wall time (PE_HEAL_TIMING), as
  # run300k.sh has it on; one time mark a phase.
  [ "${Q300K_TIMING:-0}" = 1 ] && healenv+=(PE_HEAL_TIMING=1)
  marks=("PE_HEAL_MARKS=$C/heal-marks.json")
fi
{
  echo "kind $kind"
  echo "label $label"
  echo "vectors $N"
  echo "binary $BIN"
  echo "heal workers ${HEAL_WORKERS:-default}"
  echo "index $IDX"
  echo "clone $CLONE"
  echo "truth of the queries $TRUTH"
  echo "truth of the coverage $COVTRUTH"
} > "$C/settings.txt"
cp "$BIN.src.txt" "$C/binary.src.txt" 2> /dev/null
head -2 "$BIN.src.txt" 2> /dev/null | tee -a "$C/run.log"

while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
  log "$label waits for a busy machine: $(echo $busy | cut -c1-160)"
  sleep 60
done

log "$kind $label: grow with the queries, n=$N"
(cd "$PKG" && exec env PE_DATASET=$D PE_DIR=$IDX PE_OUT=$C/result.json PE_TRUTH=$TRUTH PE_LABEL=q300k-$label PE_N=$N \
  PE_CALLERS=8 PE_CACHE=routing PE_EF=$EF PE_PACE=$PACE PE_QUERIES=1000 PE_QSTART=10000 PE_QBUDGET=8 PE_STRETCH=60 \
  PE_MINFREE=3 PE_SETTLEMAX=3600 PE_ARRIVAL_POSTINGS=$C/arrival-postings.bin ${healenv[@]+"${healenv[@]}"} \
  ${marks[@]+"${marks[@]}"} "$BIN" -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0) > "$C/grow.log" 2>&1 &
gpid=$!
# The CPU of the test every 10 s (ps.txt: the epoch, %CPU, cumulative CPU
# time, RSS in KB), as run300k.sh has it: the CPU a vector of the last tenth
# of the prefix is read from it.
(
  while kill -0 "$gpid" 2> /dev/null; do
    echo "$(date +%s) $(ps -o pcpu=,time=,rss= -p "$gpid")"
    sleep 10
  done
) > "$C/ps.txt" 2>&1 &
spid=$!
wait "$gpid"
status=$?
wait "$spid" 2> /dev/null
log "$label grow exit $status"
grep -h -E 'the base:|last insert:|settled \(|the completion found|^--- |^(FAIL|ok|PASS)' "$C/grow.log" | cut -c1-300
du -sk "$IDX" 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}' | tee -a "$C/run.log"
if [ $status = 0 ]; then
  # The clone first: the points open the index, and the coverage reads what
  # the grow left.
  cp -c -R "$IDX" "$CLONE" || status=3
fi
if [ $status = 0 ]; then
  log "$label: points"
  (cd "$PKG" && exec env PE_DATASET=$D PE_DIR=$IDX PE_OUT=$C/result.json PE_TRUTH=$TRUTH PE_AFTER=1 PE_CACHE=routing \
    PE_THREADS=8 PE_QUERIES=1000 PE_QBUDGET=8 ${healenv[@]+"${healenv[@]}"} \
    "$BIN" -test.run '^TestHeal1MPoints$' -test.v -test.timeout 0) > "$C/points.log" 2>&1
  status=$?
  log "$label points exit $status"
  grep -h -E 'recall 0\.9[59]:|^--- |^(FAIL|ok|PASS)' "$C/points.log" | cut -c1-300
fi
if [ $status = 0 ]; then
  log "$label: coverage"
  marksenv=()
  [ "$kind" = heal ] && marksenv=("PE_HEAL_MARKS=$C/heal-marks.json")
  (cd "$PKG" && exec env PE_DIR=$CLONE PE_COV_TRUTH=$COVTRUTH PE_COV_OUT=$C/coverage.json PE_LABEL=q300k-$label \
    PE_CACHE=routing PE_ARRIVAL_POSTINGS=$C/arrival-postings.bin ${healenv[@]+"${healenv[@]}"} \
    ${marksenv[@]+"${marksenv[@]}"} "$BIN" -test.run '^TestHeal1MCoverage$' -test.v -test.timeout 0) > "$C/coverage.log" 2>&1
  status=$?
  log "$label coverage exit $status"
  grep -h -E 'bench_heal1m_coverage_test.go:[0-9]+: |^--- |^(FAIL|ok|PASS)' "$C/coverage.log" | cut -c1-300
fi
find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'q300k-*' -prune -exec rm -rf {} +
log "$label done, exit $status; the index and its clone removed"
exit $status

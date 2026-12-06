#!/bin/bash
# One run of the heap step (memedges-diag/brief-phase6.md, item 1, and the
# pre-registration of bench-report.md, "La cola añadida por el usuario a las
# 17:4x"): the frozen base in rows without healing, or HFresh, grown at 1M as
# the runs of the night grew them and measured in the same process. A copy of
# m1m-run.sh for these two binaries; m1m-run.sh is left as it is, since it
# runs the measures of the RAM mode.
#
#   bash heap1m-run.sh <label> base   [KEY=VALUE ...]   # postingedge-base-heap.test (buildbase.sh)
#   bash heap1m-run.sh <label> hfresh [-flag=value ...] # hfresh-heap.test (buildhf.sh)
#
# base: TestHeal1MGrow of the frozen base with the invocation of the night
#   (heal1m/chain.sh: dbpedia 1M in the order of the night, 8 callers in
#   batches of 100, the queries during the ingest at ef 21, 50 a second from
#   10 000 vectors in, budget 8, no PE_HEAL: rows, no healing), and
#   PE_INPROC=1: once settled, the heap after two collections, the points
#   (0.95, 0.99 and ef 160, the warm ones twice, the second kept), with
#   DIAG_COLD=1 (the default) the cold queries, then the index closed and the
#   heap again. The KEY=VALUE pairs go into the environment, before the fixed
#   ones: PE_EFC=160 or PE_EFC=96 is how efConstruction is given.
# hfresh: TestHFreshHeal1M with the invocation of the night (chain.sh:
#   -bench.hfresh.writers 8, searchProbe 145 during the ingest, 50 a second
#   from 10 000 in, 1000 queries; the index config is that of openDiskBench,
#   untouched: the night's) and -bench.heal.heap. The extra arguments are
#   flags of the binary.
#
#   DIAG_N=30000 bash heap1m-run.sh ...  # the smoke: the same invocation, smaller
#   HEAP_INDEX_ROOT=smoke                # the index under memedges-diag/idx, not
#                                        # /Volumes/v40bench/memedges
#   DIAG_PROFILES=0                      # base: no CPU profile (the default takes
#                                        # one of the ingest alone, for
#                                        # profsplit_rows.py); hfresh never
#                                        # takes one, as the night
#
# The run is under caffeinate -i -s, waits until no process takes more than
# one and a half cores, puts up the marker of a timed session (timed-check.sh
# tells the other sessions not to compile) and takes it down at the end, and
# logs the HID idle time every 30 s. The index is removed when the run ends,
# by a find of a literal folder name under the index root (heap-*). The
# results go to memedges-diag/<label>/, and readheap.py prints the report,
# kept as report.txt; for the base, profsplit_rows.py adds the split of the
# CPU of the search.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
W=$S/heal1m
label=${1:-} kind=${2:-}
case $label in
"" | *[!A-Za-z0-9._-]*)
  echo "usage: bash heap1m-run.sh <label> <base|hfresh> [extra ...]"
  exit 1
  ;;
esac
case $kind in
base)
  # The binary and its package are given (RUN_BIN, RUN_PKG): a copy of
  # heap1m-run.sh for a base built from another tree (buildbase-tree.sh).
  BIN=${RUN_BIN:?the binary}
  PKG=${RUN_PKG:?the package of its tree}
  BUILD="bash $MD/buildbase-tree.sh"
  ;;
hfresh)
  BIN=$MD/hfresh-heap.test
  PKG=$S/prop/integ/adapters/repos/db/vector/hfresh
  BUILD="bash $MD/buildhf.sh"
  ;;
*)
  echo "the kind is base or hfresh, not '$kind'"
  exit 1
  ;;
esac
shift 2
EXTRA=("$@")

if [ -z "${HEAP_CAFFEINATED:-}" ]; then
  exec env HEAP_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$label" "$kind" ${EXTRA[@]+"${EXTRA[@]}"}
fi

N=${DIAG_N:-0}
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
TRUTH=$W/truth-dbpedia-1000q.bin
case ${HEAP_INDEX_ROOT:-} in
"") X=/Volumes/v40bench/memedges ;;
smoke) X=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/idx ;;
*)
  echo "HEAP_INDEX_ROOT is empty or smoke, not '$HEAP_INDEX_ROOT'"
  exit 1
  ;;
esac
# removeIndexes removes the indexes of these runs, by the literal folder of
# each root.
removeIndexes() {
  case $X in
  /Volumes/v40bench/memedges)
    find /Volumes/v40bench/memedges -mindepth 1 -maxdepth 1 -type d -name 'heap-*' -prune -exec rm -rf {} +
    ;;
  /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/idx)
    find /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/idx -mindepth 1 -maxdepth 1 -type d \
      -name 'heap-*' -prune -exec rm -rf {} +
    ;;
  esac
}
IDX=$X/heap-$label
C=$MD/$label
COLD=${DIAG_COLD:-1}
PROFILES=${DIAG_PROFILES:-1}
[ "$kind" = hfresh ] && PROFILES=0

if [ ! -x "$BIN" ]; then
  echo "NOT RUN: $BIN is missing; $BUILD"
  exit 1
fi
if [ ! -d "$PKG" ]; then
  echo "NOT RUN: $PKG is not a package"
  exit 1
fi
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT RUN, the machine is not free: $gate"
  exit 1
fi
if pgrep -fl 'go-build|go test' | grep -v '/b001/exe/' | grep -q .; then
  echo "NOT RUN, a compile or a test is in flight"
  exit 1
fi
if [ -e "$C" ] && [ -n "$(ls -A "$C")" ]; then
  echo "NOT RUN: $C holds the results of a run already; take another label"
  exit 1
fi
mkdir -p "$X" || exit 1
left=$(find "$X" -mindepth 1 -maxdepth 1 -type d \( -name 'heap-*' -o -name 'mem-*' \) 2> /dev/null)
if [ -n "$left" ]; then
  echo "NOT RUN: an index of an earlier run is left: $left"
  echo "  (heap-* are of this script, mem-* of m1m-run.sh; each removes its own by its literal path)"
  exit 1
fi
free=$(df -k "$X" | tail -n 1 | awk '{print int($4/1048576)}')
if [ "$free" -lt 16 ]; then
  echo "NOT RUN: $free GiB free on the disk of $X, under 16"
  exit 1
fi
store=$(diskutil info "$(df "$X" | tail -n 1 | awk '{print $NF}')" | awk -F: '/APFS Physical Store/ {gsub(/[ \t]/, "", $2); print $2; exit}')
DISK=${store%s[0-9]*}
if [ -z "$DISK" ]; then
  DISK=$(df "$X" | tail -n 1 | awk '{print $1}' | sed -E 's#^/dev/##; s#s[0-9]+$##')
fi

mkdir -p "$C"
log() { date "+== %Y-%m-%d %H:%M:%S $*" | tee -a "$C/run.log"; }
ioreg_written() { ioreg -c IOBlockStorageDriver -r -w0 | grep -o '"Bytes (Write)"=[0-9]*' | awk -F= '{s += $2} END {printf "%d\n", s}'; }
idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF / 1000000000); exit}'; }

marked=0
cleanup() {
  [ -n "${spid:-}" ] && kill "$spid" 2> /dev/null
  [ -n "${ipid:-}" ] && kill "$ipid" 2> /dev/null
  [ -n "${hpid:-}" ] && kill "$hpid" 2> /dev/null
  [ -n "${bpid:-}" ] && kill -0 "$bpid" 2> /dev/null && kill "$bpid" 2> /dev/null
  removeIndexes
  [ "$marked" = 1 ] && rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
}
trap cleanup EXIT
trap 'log "stopped by a signal"; exit 130' INT TERM

printf 'the heap step (memedges-diag/heap1m-run.sh %s, %s, %s vectors), since %s; taken down when it ends\n' \
  "$label" "$kind" "$N" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
marked=1

{
  echo "label $label"
  echo "kind $kind"
  echo "vectors $N (0 = every row)"
  echo "binary $BIN"
  echo "package $PKG"
  echo "extra ${EXTRA[*]:-none}"
  echo "cold $COLD (base only)"
  echo "cpu profile $PROFILES"
  echo "iostat disk $DISK"
  echo "index $IDX"
} > "$C/settings.txt"
cp "$BIN.src.txt" "$C/binary.src.txt" 2> /dev/null
echo "$BIN" > "$C/binary.txt"
head -2 "$BIN.src.txt" 2> /dev/null | tee -a "$C/run.log"

(
  while true; do
    echo "$(date +%s) $(idle)" >> "$C/$label-hid.txt"
    sleep 30
  done
) &
hpid=$!

while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
  log "$label waits for a busy machine: $(echo $busy | cut -c1-160)"
  sleep 60
done

# The CPU profile of the base is of the ingest alone (PE_CPUPROFILE: from the
# start of the timed inserts to settled), not of the whole process.
PROFENV=()
[ "$PROFILES" = 1 ] && PROFENV=(PE_CPUPROFILE=$C/cpu.pprof)
COLDENV=()
[ "$COLD" = 1 ] && COLDENV=(PE_COLD=1)

ioreg_written > "$C/ioreg-before.txt"
log "$label: $kind, n=$N, cpu profile $PROFILES, cold $COLD, extra ${EXTRA[*]:-none}"
if [ "$kind" = base ]; then
  (cd "$PKG" && exec /usr/bin/time -l -o "$C/rusage.txt" env ${EXTRA[@]+"${EXTRA[@]}"} ${COLDENV[@]+"${COLDENV[@]}"} ${PROFENV[@]+"${PROFENV[@]}"} \
    PE_DATASET=$D PE_DIR=$IDX PE_OUT=$C/result.json PE_TRUTH=$TRUTH PE_LABEL=heap-$label PE_N=$N PE_CALLERS=8 \
    PE_CACHE=routing PE_EF=21 PE_PACE=50 PE_QUERIES=1000 PE_QSTART=10000 PE_QBUDGET=8 PE_STRETCH=60 PE_MINFREE=3 \
    PE_SETTLEMAX=3600 PE_INPROC=1 PE_THREADS=8 \
    "$BIN" -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0) > "$C/grow.log" 2>&1 &
else
  (cd "$PKG" && exec /usr/bin/time -l -o "$C/rusage.txt" "$BIN" -test.run '^TestHFreshHeal1M$' -test.v -test.timeout 0 \
    -bench.hfresh.dataset "$D" -bench.hfresh.dir "$IDX" -bench.hfresh.writers 8 -bench.hfresh.out "$C/result.json" \
    -bench.heal.truth "$TRUTH" -bench.heal.label "heap-$label" -bench.heal.n "$N" -bench.heal.probe 145 \
    -bench.heal.pace 50 -bench.heal.qset 1000 -bench.heal.qstart 10000 -bench.heal.minfree 3 -bench.heal.heap \
    ${EXTRA[@]+"${EXTRA[@]}"}) > "$C/grow.log" 2>&1 &
fi
tpid=$!
bpid=""
for _ in $(seq 1 50); do
  bpid=$(pgrep -P "$tpid" | head -n 1)
  [ -n "$bpid" ] && break
  sleep 0.1
done
echo "time $tpid, test ${bpid:-not found}" >> "$C/run.log"
(
  while kill -0 "$tpid" 2> /dev/null; do
    line=$(iostat -d -K -c 2 -w 10 "$DISK" | tail -n 1)
    echo "$(date +%s) $line"
  done
) > "$C/iostat.txt" 2>&1 &
ipid=$!
(
  while [ -n "$bpid" ] && kill -0 "$bpid" 2> /dev/null; do
    echo "$(date +%s) $(ps -o pcpu=,time=,rss= -p "$bpid")"
    sleep 10
  done
) > "$C/ps.txt" 2>&1 &
spid=$!
wait "$tpid"
status=$?
log "$label exit $status"
grep -h -E '^--- |^(FAIL|ok|PASS)|panic' "$C/grow.log" | cut -c1-300 | tee -a "$C/run.log"
wait "$spid" 2> /dev/null
kill "$ipid" 2> /dev/null
wait "$ipid" 2> /dev/null
spid="" ipid="" bpid=""
ioreg_written > "$C/ioreg-after.txt"
du -sk "$IDX" 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}' | tee -a "$C/run.log"
removeIndexes
python3 -I -B "$MD/readheap.py" "$C" > "$C/report.txt" 2>&1
if [ -s "$C/cpu.pprof" ]; then
  { echo; echo "-- the search's CPU by bucket, rows mode (profsplit_rows.py)"; python3 -I -B "$MD/profsplit_rows.py" "$C"; } \
    >> "$C/report.txt" 2>&1
fi
cat "$C/report.txt"
exit $status

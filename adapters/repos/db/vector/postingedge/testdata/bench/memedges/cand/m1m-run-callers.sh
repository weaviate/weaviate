#!/bin/bash
# A copy of m1m-run.sh for the order of 6 December (bench-report.md of
# feat/posting-edge-index, point 4: 8 callers against 15): the same script
# with the callers of the ingest taken from RUN_CALLERS (8 without it), which
# the original fixes at 8 after the KEY=VALUE pairs. The original is left as
# it is, since it runs the measures everything is compared with.
#
#   RUN_CALLERS=15 bash m1m-run-callers.sh <the arguments of the original>
#
# One run of the in-memory edges prototype (bench-report.md, "Prototipo: las
# aristas en memoria", amendment 1, and the user's changes of 4 December), in
# one process: heal1m/diag/run300k.sh and d1m-run.sh made one, over the harness
# copy of memedges-diag (buildmem.sh). TestHeal1MGrow grows the index as the
# runs of the night (dbpedia 1M in the order of the night, 8 callers in
# batches of 100, the queries during the ingest at ef 21, 50 a second from
# 10 000 vectors in, settled when no recent vector is left), and then, with
# PE_INPROC=1, in the same process: the heap after two collections with the
# split of the index (memHeap), the points (0.95, 0.99 and ef 160, the warm
# ones in two passes, the second kept), with DIAG_COLD=1 the cold queries
# (PE_COLD: one at a time, every file the search may read evicted from the
# page cache before each), then the index closed, opened again, the time until
# nothing is pending, a probe insert held by the brake, the points at ef 160
# midway, and the heap, the points and the cold queries once more.
#
#   bash m1m-run.sh <label> <arm> <binary> <tree> [KEY=VALUE ...]
#
#   arm: ram      the index in memory, healing by blocks (PE_HEAL=1)
#        mass     the index in memory, the mass load of measure 4 (PE_HEAL=1
#                 PE_MASSLOAD=1): the healing paused and no brake during the
#                 ingest, resumed once the last insert returned, and waited for
#                 until nothing is pending; then the same in-process steps
#        kill     the control in two processes (C of brief-dump.md): the first
#                 kills itself with SIGKILL once PE_KILL_AT vectors are in
#                 (600 000 for every row, the same share of DIAG_N for a
#                 smoke, unless PE_KILL_AT=... is given), its result kept as
#                 result-part1.json and its log as grow-part1.log; the second
#                 (PE_RESUME=1) opens the same index, repairs it from its dump
#                 and goes on with the vectors left, and measures as the
#                 control does. The index is removed only at the end.
#   The control (arm control) laid out by posting dumps its lists, and is
#   closed and opened again from its dump in the process at its end (B).
#        control  the index in memory, the insert of always (no PE_HEAL); not
#                 opened again, nothing would heal it
#        switch   the control, switched to rows in its process in place of B
#                 (PE_SWITCH=1, memedges-diag/brief-switch.md): the answers at
#                 ef 160 before, the switch timed by step with a probe query
#                 next to it, the heap after, the answers after, the points and
#                 the cold queries in rows, and the heap closed
#        rows     the edges in rows on disk, healing by blocks (PE_ROW_EDGES=1):
#                 the index of before, measured the same way
#
#   DIAG_N=30000 bash m1m-run.sh ...  # the smoke: the same invocation, smaller
#   MEM_INDEX_ROOT=smoke              # where the index goes: by default
#                                     # /Volumes/v40bench/memedges, the disk of the
#                                     # runs of the night; smoke puts it in
#                                     # memedges-diag/idx, for the smokes of whoever
#                                     # may not write to that disk. The folders the
#                                     # run removes are named literally, below.
#
# The KEY=VALUE pairs go into the environment of the run. The run is under
# caffeinate -i -s, waits until no process takes more than one and a half
# cores, puts up the marker of a timed session (timed-check.sh tells the other
# sessions not to compile) and takes it down at the end, and logs the HID idle
# time every 30 s to <label>-hid.txt, which never stops the run. Profiles
# (cpu, block, mutex) as run300k.sh takes them, DIAG_PROFILES=0 for none;
# sample(1) of the process at DIAG_SAMPLE_AT seconds (1500 by default, as the
# runs of the locks).
#
# The index is removed when the run ends, by a find of a literal folder name
# under the index root. The results go to memedges-diag/<label>/, and the
# reader (readmem.py) prints the report, kept as report.txt.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
W=$S/heal1m
label=${1:-} arm=${2:-} BIN=${3:-} TREE=${4:-}
case $label in
"" | *[!A-Za-z0-9._-]*)
  echo "usage: bash m1m-run.sh <label> <arm: ram|mass|control|switch|kill|rows> <binary> <tree> [KEY=VALUE ...]"
  exit 1
  ;;
esac
case $arm in
ram) ARMENV=(PE_HEAL=1) ;;
mass) ARMENV=(PE_HEAL=1 PE_MASSLOAD=1) ;;
kill) ARMENV=() ;;
control) ARMENV=() ;;
switch) ARMENV=(PE_SWITCH=1) ;;
rows) ARMENV=(PE_HEAL=1 PE_ROW_EDGES=1) ;;
*)
  echo "the arm is ram, mass, control, switch, kill or rows, not '$arm'"
  exit 1
  ;;
esac
shift 4
EXTRA=("$@")
# The binary as given, from where the script is called: the run goes into
# the package of the tree.
case $BIN in
/*) ;;
*) BIN=$PWD/$BIN ;;
esac

if [ -z "${MEM_CAFFEINATED:-}" ]; then
  exec env MEM_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$label" "$arm" "$BIN" "$TREE" ${EXTRA[@]+"${EXTRA[@]}"}
fi

N=${DIAG_N:-0}
PKG=$TREE/adapters/repos/db/vector/postingedge
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
TRUTH=$W/truth-dbpedia-1000q.bin
case ${MEM_INDEX_ROOT:-} in
"") X=/Volumes/v40bench/memedges ;;
smoke) X=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/idx ;;
*)
  echo "MEM_INDEX_ROOT is empty or smoke, not '$MEM_INDEX_ROOT'"
  exit 1
  ;;
esac
# removeIndexes removes the indexes of the runs, by the literal folder of each
# root.
removeIndexes() {
  case $X in
  /Volumes/v40bench/memedges)
    find /Volumes/v40bench/memedges -mindepth 1 -maxdepth 1 -type d -name 'mem-*' -prune -exec rm -rf {} +
    ;;
  /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/idx)
    find /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/idx -mindepth 1 -maxdepth 1 -type d \
      -name 'mem-*' -prune -exec rm -rf {} +
    ;;
  esac
}
IDX=$X/mem-$label
C=$MD/$label
BLOCKRATE=100000
MUTEXFRAC=10
COLD=${DIAG_COLD:-1}

if [ ! -x "$BIN" ]; then
  echo "NOT RUN: $BIN is missing; bash $MD/buildmem.sh <tree> <name>"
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
left=$(find "$X" -mindepth 1 -maxdepth 1 -type d -name 'mem-*' 2> /dev/null)
if [ -n "$left" ]; then
  echo "NOT RUN: an index of an earlier run is left: $left"
  echo "  bash -c: find $X -mindepth 1 -maxdepth 1 -type d -name 'mem-*' -prune -exec rm -rf {} + (by its literal path)"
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
  [ -n "${mpid:-}" ] && kill "$mpid" 2> /dev/null
  [ -n "${hpid:-}" ] && kill "$hpid" 2> /dev/null
  [ -n "${bpid:-}" ] && kill -0 "$bpid" 2> /dev/null && kill "$bpid" 2> /dev/null
  removeIndexes
  [ "$marked" = 1 ] && rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
}
trap cleanup EXIT
trap 'log "stopped by a signal"; exit 130' INT TERM

printf 'the in-memory edges prototype (memedges-diag/m1m-run.sh %s, arm %s, %s vectors), since %s; taken down when it ends\n' \
  "$label" "$arm" "$N" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
marked=1

{
  echo "label $label"
  echo "arm $arm (${ARMENV[*]:-no PE_HEAL})"
  echo "vectors $N (0 = every row)"
  echo "binary $BIN"
  echo "tree $TREE"
  echo "extra ${EXTRA[*]:-none}"
  echo "cold $COLD"
  echo "blockprofilerate $BLOCKRATE"
  echo "mutexprofilefraction $MUTEXFRAC"
  echo "iostat disk $DISK"
  echo "index $IDX"
  echo "sample ${DIAG_SAMPLE_AT:-1500} ${DIAG_SAMPLE_SECONDS:-20}"
} > "$C/settings.txt"
cp "$BIN.src.txt" "$C/binary.src.txt" 2> /dev/null
echo "$BIN" > "$C/binary.txt"
head -2 "$BIN.src.txt" 2> /dev/null | tee -a "$C/run.log"

# The HID idle time every 30 s: the use of the Mac, as noise, never a stop.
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

PROFARGS=(-test.cpuprofile "$C/cpu.pprof"
  -test.blockprofile "$C/block.pprof" -test.blockprofilerate "$BLOCKRATE"
  -test.mutexprofile "$C/mutex.pprof" -test.mutexprofilefraction "$MUTEXFRAC")
[ "${DIAG_PROFILES:-1}" = 0 ] && PROFARGS=()
COLDENV=()
[ "$COLD" = 1 ] && COLDENV=(PE_COLD=1)
# grow_once <suffix> [KEY=VALUE ...] runs TestHeal1MGrow once, with the
# given environment over that of every run, its log in grow<suffix>.log, its
# rusage in rusage<suffix>.txt and the samples of the disk and of ps in
# iostat<suffix>.txt and ps<suffix>.txt; the profiles only for the suffix "".
grow_once() {
  local suffix=$1
  shift
  local prof=()
  [ -z "$suffix" ] && prof=(${PROFARGS[@]+"${PROFARGS[@]}"})
  (cd "$PKG" && exec /usr/bin/time -l -o "$C/rusage$suffix.txt" env ${ARMENV[@]+"${ARMENV[@]}"} ${COLDENV[@]+"${COLDENV[@]}"} \
    ${EXTRA[@]+"${EXTRA[@]}"} PE_DATASET=$D PE_DIR=$IDX PE_OUT=$C/result.json PE_TRUTH=$TRUTH PE_LABEL=mem-$label \
    PE_N=$N PE_CALLERS=${RUN_CALLERS:-8} PE_CACHE=routing PE_EF=21 PE_PACE=50 PE_QUERIES=1000 PE_QSTART=10000 PE_QBUDGET=8 \
    PE_STRETCH=60 PE_MINFREE=3 PE_SETTLEMAX=3600 PE_HEAL_WORKERS= PE_HEAL_TIMING=1 PE_INPROC=1 PE_THREADS=8 "$@" \
    "$BIN" -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0 ${prof[@]+"${prof[@]}"}) > "$C/grow$suffix.log" 2>&1 &
  tpid=$!
  bpid=""
  for _ in $(seq 1 50); do
    bpid=$(pgrep -P "$tpid" | head -n 1)
    [ -n "$bpid" ] && break
    sleep 0.1
  done
  echo "time $tpid, test ${bpid:-not found} (grow$suffix)" >> "$C/run.log"
  (
    while kill -0 "$tpid" 2> /dev/null; do
      line=$(iostat -d -K -c 2 -w 10 "$DISK" | tail -n 1)
      echo "$(date +%s) $line"
    done
  ) > "$C/iostat$suffix.txt" 2>&1 &
  ipid=$!
  (
    while [ -n "$bpid" ] && kill -0 "$bpid" 2> /dev/null; do
      echo "$(date +%s) $(ps -o pcpu=,time=,rss= -p "$bpid")"
      sleep 10
    done
  ) > "$C/ps$suffix.txt" 2>&1 &
  spid=$!
  mpid=""
  SAMPLE_AT=${DIAG_SAMPLE_AT:-1500}
  case $SAMPLE_AT in
  "" | *[!0-9]*) ;;
  *)
    (
      sleep "$SAMPLE_AT"
      if [ -n "$bpid" ] && kill -0 "$bpid" 2> /dev/null; then
        echo "$(date '+%H:%M:%S') sample of $bpid for ${DIAG_SAMPLE_SECONDS:-20} s" >> "$C/run.log"
        sample "$bpid" "${DIAG_SAMPLE_SECONDS:-20}" 1 -mayDie -file "$C/sample$suffix.txt" > /dev/null 2>&1
      fi
    ) &
    mpid=$!
    ;;
  esac
  wait "$tpid"
  status=$?
  [ -n "$mpid" ] && kill "$mpid" 2> /dev/null
  log "$label grow$suffix exit $status"
  grep -h -E '^--- |^(FAIL|ok|PASS)|panic|SIGKILL at|resumed at' "$C/grow$suffix.log" | cut -c1-300 | tee -a "$C/run.log"
  wait "$spid" 2> /dev/null
  kill "$ipid" 2> /dev/null
  wait "$ipid" 2> /dev/null
  spid="" ipid="" bpid=""
}

ioreg_written > "$C/ioreg-before.txt"
if [ "$arm" = kill ]; then
  KILLAT=""
  for kv in ${EXTRA[@]+"${EXTRA[@]}"}; do
    case $kv in PE_KILL_AT=*) KILLAT=${kv#PE_KILL_AT=} ;; esac
  done
  if [ -z "$KILLAT" ]; then
    if [ "$N" = 0 ]; then KILLAT=600000; else KILLAT=$((N * 600000 / 990000)); fi
  fi
  log "$label: arm kill, the first process killed at $KILLAT, n=$N, profiles of the second ${DIAG_PROFILES:-1}, cold $COLD"
  grow_once -part1 PE_KILL_AT=$KILLAT
  if [ -e "$C/result.json" ]; then
    mv "$C/result.json" "$C/result-part1.json"
  fi
  du -sk "$IDX" 2> /dev/null | awk '{printf "index after the kill: %.2f GB\n", $1/976562.5}' | tee -a "$C/run.log"
  grow_once "" PE_RESUME=1
else
  log "$label: arm $arm, grow and measure in one process, n=$N, profiles ${DIAG_PROFILES:-1}, cold $COLD"
  grow_once ""
fi
ioreg_written > "$C/ioreg-after.txt"
du -sk "$IDX" 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}' | tee -a "$C/run.log"
removeIndexes
python3 -I -B "$MD/readmem.py" "$C" > "$C/report.txt" 2>&1
if [ -s "$C/cpu.pprof" ]; then
  # The split of the CPU of the insert's search by bucket, in us a posting,
  # by the method of the diagnosis (profsplit.py).
  { echo; echo "-- the search's CPU by bucket (profsplit.py)"; python3 -I -B "$MD/profsplit.py" "$C"; } >> "$C/report.txt" 2>&1
fi
cat "$C/report.txt"
exit $status

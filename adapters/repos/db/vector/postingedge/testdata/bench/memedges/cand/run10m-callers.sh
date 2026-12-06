#!/bin/bash
# A copy of run10m.sh for the order of 6 December (bench-report.md of
# feat/posting-edge-index, point 4: 8 callers against 15): the same script
# with the callers of the ingest taken from RUN_CALLERS (8 without it), which
# the original fixes at 8 after the KEY=VALUE pairs. The original is left as
# it is, since it runs the measures everything is compared with.
#
#   RUN_CALLERS=15 bash run10m-callers.sh <the arguments of the original>
#
# One of the four weekend runs at 10M x 768d (bench-report.md of
# feat/posting-edge-index, "Las medidas del fin de semana a 10M x 768d",
# 22b54c77cd; memedges-diag/brief-10m.md): m1m-run.sh and heap1m-run.sh made
# one, on wiki-dpr 10M (wikidpr-10m-e5-inplace.bin, 1 000 queries, the truth
# of tenm/truth10m.sh), with the same invocation shape as at 1M: 8 callers in
# batches of 100 for the posting-edge index, 8 writers of one vector for
# HFresh, the queries during the ingest at 50 a second from 10 000 in.
#
#   bash run10m.sh <label> ram  <binary> [KEY=VALUE ...]   # a) tenm/postingedge-mem10m-<commit>.test
#   bash run10m.sh <label> kill <binary> [KEY=VALUE ...]   # b) the same binary
#   bash run10m.sh <label> hfresh [-flag=value ...]        # c) tenm/hfresh-heap10m.test
#   bash run10m.sh <label> base   [KEY=VALUE ...]          # d) tenm/postingedge-base-heap10m.test
#
#   ram   a) the index in memory with its background dump, efConstruction 96
#         (PE_EFC=96), grown to 10M in one process (TestHeal1MGrow), and in the
#         same process (PE_INPROC=1, PE_REOPEN_SWITCH=1): settled, the heap with
#         its split (the store flushed first), the points and the cold queries
#         in RAM; B, closed in order and opened again from the dump, the 1 000
#         answers at ef 160 before and after, measured again; then that index
#         switched to rows: the answers at ef 160 before and after, the heap
#         right before and after (the store flushed first), the probe, the
#         points and the cold queries in rows, and the heap closed. Heap
#         profiles at every heap measure (PE_SWITCH_PROFILE=<run>/heap).
#   kill  b) the control of m1m-run.sh's arm kill: the first process kills
#         itself with SIGKILL once 5 000 000 vectors are in (PE_KILL_AT, half of
#         DIAG_N for a smoke), its result kept as result-part1.json; the second
#         (PE_RESUME=1) opens the same index, repairs it from its dump, goes on
#         to 10M and measures as the control does (settled, then B).
#   hfresh c) TestHFreshHeal1M with -bench.heal.heap, the configuration of the
#         night (openDiskBench, untouched) and the flags of heap1m-run.sh, with
#         GOMEMLIMIT=40GiB (T10_GOMEMLIMIT=off for none): the harness holds the
#         10M train vectors in its heap, 28.6 GiB, and with GOGC=100 alone the
#         heap would grow to about twice that before a collection, past the
#         64 GB of the machine.
#   base  d) the frozen base in rows, PE_EFC=96, with its heap harness
#         (heap1m-run.sh base): settled, heap, points, cold, closed.
#
#   DIAG_N=50000 bash run10m.sh ...   # the smoke: the same invocation, smaller
#   T10_INDEX_ROOT=smoke              # the index under tenm/idx, not
#                                     # /Volumes/v40bench/memedges
#   DIAG_PROFILES=0                   # ram, kill: no cpu, block and mutex
#                                     # profiles; base: no CPU profile of the ingest
#   DIAG_COLD=0                       # no cold queries (posting-edge)
#
# It refuses to start unless the machine is free (timed-check.sh), no compile
# or test is in flight, no index of an earlier run is left under the index
# root, the truth file is there, and the disk has the peak of the run plus
# 10 GiB free (the peaks, and how they were computed, are in
# report-10m-prep.md; for a smoke, the peak scaled by N/10M plus 1 GiB). It
# runs under caffeinate -i -s, puts up the marker of a timed session and takes
# it down at the end, and logs the HID idle time every 30 s to
# <label>-hid.txt (the use of the Mac, as noise: the run never waits for an
# idle machine). Before it starts it waits while a process takes more than
# one and a half cores, as m1m-run.sh does, but 15 minutes at most: then it
# starts anyway and says so in run.log. Every 20 s it samples the size of the
# index (du) and the free space of its disk (disk.txt), which gives the peak
# measured. The index is removed when the run ends, by a find of a literal
# folder name under the index root (t10-*). The results go to
# tenm/<label>/, and the reader prints the report, kept as report.txt.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
MD=$S/memedges-diag
T=$MD/tenm
label=${1:-} kind=${2:-}
case $label in
"" | *[!A-Za-z0-9._-]*)
  echo "usage: bash run10m.sh <label> <ram|kill> <binary> [KEY=VALUE ...] | <label> <hfresh|base> [extra ...]"
  exit 1
  ;;
esac
# PEAK is the most the index of the run takes on disk, in GiB, at 10M
# (report-10m-prep.md, "El disco"); EXPECT what the run is expected to last.
case $kind in
ram)
  BIN=${3:-}
  [ $# -ge 3 ] && shift 3 || shift $#
  ARMENV=(PE_EFC=96 PE_REOPEN_SWITCH=1)
  PEAK=69
  EXPECT="2.0-3.5 h"
  ;;
kill)
  BIN=${3:-}
  [ $# -ge 3 ] && shift 3 || shift $#
  ARMENV=(PE_EFC=96)
  PEAK=69
  EXPECT="1.9-3.3 h"
  ;;
hfresh)
  BIN=$T/hfresh-heap10m.test
  shift 2
  PEAK=59
  EXPECT="1.2-2.3 h"
  ;;
base)
  BIN=$T/postingedge-base-heap10m.test
  shift 2
  ARMENV=(PE_EFC=96)
  PEAK=68
  EXPECT="6.5-8 h"
  ;;
*)
  echo "the kind is ram, kill, hfresh or base, not '$kind'"
  exit 1
  ;;
esac
EXTRA=("$@")
case $BIN in
/*) ;;
"") ;;
*) BIN=$PWD/$BIN ;;
esac

if [ -z "${T10_CAFFEINATED:-}" ]; then
  case $kind in
  ram | kill) exec env T10_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$label" "$kind" "$BIN" ${EXTRA[@]+"${EXTRA[@]}"} ;;
  *) exec env T10_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$label" "$kind" ${EXTRA[@]+"${EXTRA[@]}"} ;;
  esac
fi

N=${DIAG_N:-0}
case $N in
"" | *[!0-9]*)
  echo "DIAG_N is a count of vectors, not '$N'"
  exit 1
  ;;
esac
D=$HOME/Documents/datasets/wikidpr-10m-e5-inplace.bin
TRUTH=$T/truth-wikidpr10m-1000q.bin
case $kind in
ram | kill) PKG=$S/memedges10m/adapters/repos/db/vector/postingedge ;;
base) PKG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/reach/src/adapters/repos/db/vector/postingedge ;;
hfresh) PKG=$S/prop/integ/adapters/repos/db/vector/hfresh ;;
esac
case ${T10_INDEX_ROOT:-} in
"") X=/Volumes/v40bench/memedges ;;
smoke) X=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/tenm/idx ;;
*)
  echo "T10_INDEX_ROOT is empty or smoke, not '$T10_INDEX_ROOT'"
  exit 1
  ;;
esac
# removeIndexes removes the indexes of these runs, by the literal folder of
# each root.
removeIndexes() {
  case $X in
  /Volumes/v40bench/memedges)
    find /Volumes/v40bench/memedges -mindepth 1 -maxdepth 1 -type d -name 't10-*' -prune -exec rm -rf {} +
    ;;
  /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/tenm/idx)
    find /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/memedges-diag/tenm/idx -mindepth 1 -maxdepth 1 -type d \
      -name 't10-*' -prune -exec rm -rf {} +
    ;;
  esac
}
IDX=$X/t10-$label
C=$T/$label
COLD=${DIAG_COLD:-1}
PROFILES=${DIAG_PROFILES:-1}
[ "$kind" = hfresh ] && PROFILES=0

if [ -z "$BIN" ] || [ ! -x "$BIN" ]; then
  echo "NOT RUN: the binary '$BIN' is missing (bash $T/buildmem10m.sh <commit>, bash $T/buildother10m.sh base|hfresh)"
  exit 1
fi
if [ ! -d "$PKG" ]; then
  echo "NOT RUN: $PKG is not a package"
  exit 1
fi
if [ ! -s "$TRUTH" ]; then
  echo "NOT RUN: no truth at $TRUTH (bash $T/truth10m.sh <ram binary>)"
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
left=$(find "$X" -mindepth 1 -maxdepth 1 -type d \( -name 't10-*' -o -name 'mem-*' -o -name 'heap-*' \) 2> /dev/null)
if [ -n "$left" ]; then
  echo "NOT RUN: an index of an earlier run is left: $left"
  echo "  (t10-* are of this script, mem-* of m1m-run.sh, heap-* of heap1m-run.sh; each removes its own by its literal path)"
  exit 1
fi
# The disk: the peak of the run and 10 GiB more, free now. A smoke takes the
# peak scaled by N/10M, and 1 GiB.
if [ "$N" = 0 ]; then
  need=$((PEAK + 10))
else
  need=$((PEAK * N / 10000000 + 1 + 10))
fi
free=$(df -k "$X" | tail -n 1 | awk '{print int($4/1048576)}')
if [ "$free" -lt "$need" ]; then
  echo "NOT RUN: $free GiB free on the disk of $X; the run needs its peak, $PEAK GiB at 10M (scaled for N=$N), and 10 GiB"
  echo "  of margin: $need GiB, $((need - free)) GiB more than there is. Nothing is deleted here: the Go build cache"
  echo "  (~/Library/Caches/go-build, about 19 GB) is the user's to delete."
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
  [ -n "${dpid:-}" ] && kill "$dpid" 2> /dev/null
  [ -n "${bpid:-}" ] && kill -0 "$bpid" 2> /dev/null && kill "$bpid" 2> /dev/null
  removeIndexes
  [ "$marked" = 1 ] && rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
}
trap cleanup EXIT
trap 'log "stopped by a signal"; exit 130' INT TERM

printf 'the 10M runs (memedges-diag/tenm/run10m.sh %s, %s, %s vectors), since %s, expected %s; taken down when it ends\n' \
  "$label" "$kind" "$N" "$(date '+%Y-%m-%d %H:%M')" "$EXPECT" > $S/timed-session.lock
marked=1

KILLAT=""
if [ "$kind" = kill ]; then
  for kv in ${EXTRA[@]+"${EXTRA[@]}"}; do
    case $kv in PE_KILL_AT=*) KILLAT=${kv#PE_KILL_AT=} ;; esac
  done
  if [ -z "$KILLAT" ]; then
    if [ "$N" = 0 ]; then KILLAT=5000000; else KILLAT=$((N / 2)); fi
  fi
fi
GOMEM=""
if [ "$kind" = hfresh ]; then
  GOMEM=${T10_GOMEMLIMIT:-40GiB}
  [ "$GOMEM" = off ] && GOMEM=""
fi
{
  echo "label $label"
  echo "kind $kind (${ARMENV[*]:-no arm environment})"
  echo "vectors $N (0 = every row)"
  echo "binary $BIN"
  echo "package $PKG"
  echo "dataset $D"
  echo "truth $TRUTH (md5 $(md5 -q "$TRUTH"))"
  echo "extra ${EXTRA[*]:-none}"
  echo "cold $COLD"
  echo "profiles $PROFILES"
  [ "$kind" = kill ] && echo "killed at $KILLAT"
  [ "$kind" = hfresh ] && echo "GOMEMLIMIT ${GOMEM:-none}"
  echo "iostat disk $DISK"
  echo "index $IDX"
  echo "peak expected $PEAK GiB at 10M; free at the start $free GiB; needed $need GiB"
  echo "expected duration $EXPECT (at 10M)"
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

waited=0
while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
  if [ "$waited" -ge 15 ]; then
    log "$label starts with a busy machine after waiting 15 min (noise): $(echo $busy | cut -c1-160)"
    break
  fi
  log "$label waits for a busy machine: $(echo $busy | cut -c1-160)"
  sleep 60
  waited=$((waited + 1))
done

# The size of the index and the free space of its disk, every 20 s.
(
  while true; do
    echo "$(date +%s) $(du -sk "$IDX" 2> /dev/null | awk '{print $1}') $(df -k "$X" | tail -n 1 | awk '{print $4}')"
    sleep 20
  done
) > "$C/disk.txt" 2> /dev/null &
dpid=$!

COLDENV=()
[ "$COLD" = 1 ] && COLDENV=(PE_COLD=1)
# run_once <suffix> [KEY=VALUE ...] runs the test once, with the given
# environment over that of every run, its log in grow<suffix>.log, its
# rusage in rusage<suffix>.txt and the samples of the disk and of ps in
# iostat<suffix>.txt and ps<suffix>.txt; the profiles only for the suffix "".
run_once() {
  local suffix=$1
  shift
  case $kind in
  ram | kill)
    local prof=()
    if [ -z "$suffix" ] && [ "$PROFILES" = 1 ]; then
      prof=(-test.cpuprofile "$C/cpu.pprof" -test.blockprofile "$C/block.pprof" -test.blockprofilerate 100000
        -test.mutexprofile "$C/mutex.pprof" -test.mutexprofilefraction 10)
    fi
    local heapenv=()
    if [ "$kind" = ram ]; then
      mkdir -p "$C/heap"
      heapenv=(PE_SWITCH_PROFILE=$C/heap)
    fi
    (cd "$PKG" && exec /usr/bin/time -l -o "$C/rusage$suffix.txt" env ${ARMENV[@]+"${ARMENV[@]}"} ${COLDENV[@]+"${COLDENV[@]}"} \
      ${heapenv[@]+"${heapenv[@]}"} ${EXTRA[@]+"${EXTRA[@]}"} PE_DATASET=$D PE_DIR=$IDX PE_OUT=$C/result.json PE_TRUTH=$TRUTH \
      PE_LABEL=t10-$label PE_N=$N PE_CALLERS=${RUN_CALLERS:-8} PE_CACHE=routing PE_EF=21 PE_PACE=50 PE_QUERIES=1000 PE_QSTART=10000 \
      PE_QBUDGET=8 PE_STRETCH=60 PE_MINFREE=3 PE_SETTLEMAX=3600 PE_HEAL_WORKERS= PE_HEAL_TIMING=1 PE_INPROC=1 PE_THREADS=8 \
      "$@" "$BIN" -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0 ${prof[@]+"${prof[@]}"}) > "$C/grow$suffix.log" 2>&1 &
    ;;
  base)
    local profenv=()
    [ "$PROFILES" = 1 ] && profenv=(PE_CPUPROFILE=$C/cpu.pprof)
    (cd "$PKG" && exec /usr/bin/time -l -o "$C/rusage.txt" env ${ARMENV[@]+"${ARMENV[@]}"} ${EXTRA[@]+"${EXTRA[@]}"} \
      ${COLDENV[@]+"${COLDENV[@]}"} ${profenv[@]+"${profenv[@]}"} PE_DATASET=$D PE_DIR=$IDX PE_OUT=$C/result.json \
      PE_TRUTH=$TRUTH PE_LABEL=t10-$label PE_N=$N PE_CALLERS=${RUN_CALLERS:-8} PE_CACHE=routing PE_EF=21 PE_PACE=50 PE_QUERIES=1000 \
      PE_QSTART=10000 PE_QBUDGET=8 PE_STRETCH=60 PE_MINFREE=3 PE_SETTLEMAX=3600 PE_INPROC=1 PE_THREADS=8 \
      "$BIN" -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0) > "$C/grow.log" 2>&1 &
    ;;
  hfresh)
    local memenv=()
    [ -n "$GOMEM" ] && memenv=(GOMEMLIMIT=$GOMEM)
    (cd "$PKG" && exec /usr/bin/time -l -o "$C/rusage.txt" env ${memenv[@]+"${memenv[@]}"} "$BIN" \
      -test.run '^TestHFreshHeal1M$' -test.v -test.timeout 0 \
      -bench.hfresh.dataset "$D" -bench.hfresh.dir "$IDX" -bench.hfresh.writers 8 -bench.hfresh.out "$C/result.json" \
      -bench.heal.truth "$TRUTH" -bench.heal.label "t10-$label" -bench.heal.n "$N" -bench.heal.probe 145 \
      -bench.heal.pace 50 -bench.heal.qset 1000 -bench.heal.qstart 10000 -bench.heal.minfree 3 -bench.heal.heap \
      ${EXTRA[@]+"${EXTRA[@]}"}) > "$C/grow.log" 2>&1 &
    ;;
  esac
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
  case $kind:$SAMPLE_AT in
  hfresh:* | *: | *:*[!0-9]*) ;;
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
  grep -h -E '^--- |^(FAIL|ok|PASS)|panic|SIGKILL at|resumed at|NOT SETTLED|STOP:' "$C/grow$suffix.log" | cut -c1-300 |
    tee -a "$C/run.log"
  wait "$spid" 2> /dev/null
  kill "$ipid" 2> /dev/null
  wait "$ipid" 2> /dev/null
  spid="" ipid="" bpid=""
}

ioreg_written > "$C/ioreg-before.txt"
if [ "$kind" = kill ]; then
  log "$label: kill, the first process killed at $KILLAT, n=$N, profiles of the second $PROFILES, cold $COLD, expected $EXPECT"
  run_once -part1 PE_KILL_AT=$KILLAT
  if [ -e "$C/result.json" ]; then
    mv "$C/result.json" "$C/result-part1.json"
  fi
  du -sk "$IDX" 2> /dev/null | awk '{printf "index after the kill: %.2f GB\n", $1/976562.5}' | tee -a "$C/run.log"
  run_once "" PE_RESUME=1
else
  log "$label: $kind, n=$N, profiles $PROFILES, cold $COLD, extra ${EXTRA[*]:-none}, expected $EXPECT"
  run_once ""
fi
ioreg_written > "$C/ioreg-after.txt"
du -sk "$IDX" 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}' | tee -a "$C/run.log"
kill "$dpid" 2> /dev/null
dpid=""
awk -v f="$free" 'NF >= 3 && $2 != "" {if ($2 > p) {p = $2; pt = $1}; if (m == "" || $3 < m) {m = $3; mt = $1}}
  END {printf "disk: the index at most %.2f GiB (%.2f GB), %d s into the run; the least free %.2f GiB, %d s in (%d GiB at the start)\n",
    p / 1048576, p * 1024 / 1e9, pt - s0, m / 1048576, mt - s0, f} NR == 1 {s0 = $1}' "$C/disk.txt" | tee -a "$C/run.log"
removeIndexes
case $kind in
ram | kill)
  python3 -I -B "$T/readmem10m.py" "$C" > "$C/report.txt" 2>&1
  if [ -s "$C/cpu.pprof" ]; then
    { echo; echo "-- the search's CPU by bucket (profsplit.py)"; python3 -I -B "$T/profsplit.py" "$C"; } >> "$C/report.txt" 2>&1
  fi
  ;;
*)
  python3 -I -B "$T/readheap10m.py" "$C" > "$C/report.txt" 2>&1
  if [ -s "$C/cpu.pprof" ]; then
    { echo; echo "-- the search's CPU by bucket, rows mode (profsplit_rows.py)"; python3 -I -B "$T/profsplit_rows.py" "$C"; } \
      >> "$C/report.txt" 2>&1
  fi
  ;;
esac
grep -h '^disk:' "$C/run.log" >> "$C/report.txt"
log "$label done"
cat "$C/report.txt"
exit $status

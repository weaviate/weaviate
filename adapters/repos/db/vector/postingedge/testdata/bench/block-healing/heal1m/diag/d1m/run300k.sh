#!/bin/bash
# The short run of the diagnosis of the prototype of the healing by blocks
# (heal1m/diag/brief-proto.md): why its CPU a vector is so high, and why only
# some 3.6 cores are busy with the brake at its cap. It does not count for the
# verdict of the prototype: there is no wait for an idle machine.
#
#   bash run300k.sh <label>                  # 300 000 vectors
#   DIAG_N=30000 bash run300k.sh <label>     # the smoke: the same invocation, smaller
#
# What it runs: the binary of build.sh (postingedge-diagheal.test, the
# prototype with the harness of heal1m) through TestHeal1MGrow, as
# heal1m/chain.sh's ours runs it with heal=1 (dbpedia 1M in the order of the
# night, 8 callers in batches of 100, the queries during the ingest at ef 21,
# 50 a second from 10 000 vectors in, settled when no recent vector is left),
# but with PE_N=300000 and PE_HEAL_TIMING=1 (the split of the wall time of
# the workers), and with no points step. HEAL1M_HEAL_WORKERS is passed on as
# chain.sh does.
#
# Profiles of the run, in heal1m/diag/<label>/: cpu.pprof (100 Hz),
# block.pprof at a rate of 100 000 ns (every blocking event of 100 us or
# more, and a shorter one with the chance of its length over 100 us, which
# the runtime weighs back: the waits that matter here are of the locks of
# the index, of a millisecond and more, and the many short ones of the
# searches and of the store are sampled, not each unwound), and mutex.pprof
# at a fraction of 10 (one contended unlock in ten).
#
# Around it: iostat of the disk that holds /Volumes/v40bench every 10 s
# (iostat.txt: the epoch, KB/t, tps, MB/s; the physical store of its APFS
# container, which the system shares), the bytes the system wrote by ioreg
# before and after, the rusage of the process (rusage.txt, /usr/bin/time -l),
# and its CPU every 10 s (ps.txt: the epoch, %CPU, cumulative CPU time, RSS
# in KB). Under caffeinate -i -s, after a wait until no process takes more
# than one and a half cores, as chain.sh's timed runs.
#
# The CPU profile of a Go process on darwin over-attributes the kernel: the
# smoke of 2 December had 64 s of CPU samples in the preads of readSome when
# the workers spent 3.0 s of wall in them, and 188 s of samples in syscalls
# and the libc calls of the scheduler against 22.7 s of system time for the
# whole process. The reader checks that, run by run. For a view of where the
# threads really are, DIAG_SAMPLE_AT=<seconds> has macOS's sample(1) take
# DIAG_SAMPLE_SECONDS (20) of stacks of every thread, a millisecond apart,
# that many seconds after the test started (sample.txt). It stops every
# thread at each sample, and slows the run while it lasts: off by default.
#
# The index goes to /Volumes/v40bench/heal1m/diag-<label> and is removed once
# the run ends, by a find of a literal path. With DIAG_MARKER=1 it puts up the
# marker of a timed session (timed-check.sh then tells the other sessions not
# to compile) and takes it down at the end; without it, nothing tells them.
#
# At the end the reader (read300k.py) prints the report, kept as report.txt.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
W=$S/heal1m
DG=$W/diag
label=${1:-}
case $label in
"" | *[!A-Za-z0-9._-]*)
  echo "usage: bash run300k.sh <label>, a label of letters, digits, '.', '_' and '-'"
  exit 1
  ;;
esac
N=${DIAG_N:-300000}
# DIAG_BIN and DIAG_TREE take another binary and the tree it was built from
# (added on 3 December for the diagnosis at 1M with the binary of the night,
# postingedge-nightc4.test of healnight4).
BIN=${DIAG_BIN:-$DG/postingedge-diagheal.test}
PKG=${DIAG_TREE:-$S/healwt}/adapters/repos/db/vector/postingedge
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
TRUTH=$W/truth-dbpedia-1000q.bin
X=/Volumes/v40bench/heal1m
IDX=$X/diag-$label
C=$DG/$label
HEAL_WORKERS=${HEAL1M_HEAL_WORKERS:-}
BLOCKRATE=100000
MUTEXFRAC=10
EF=21
PACE=50

if [ -z "${DIAG_CAFFEINATED:-}" ]; then
  exec env DIAG_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$@"
fi

# Before anything: the binary, the machine, the place of the results and of
# the index, the room.
if [ ! -x "$BIN" ]; then
  echo "NOT RUN: $BIN is missing; bash $DG/build.sh"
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
left=$(find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'diag-*' 2> /dev/null)
if [ -n "$left" ]; then
  echo "NOT RUN: an index of an earlier diagnosis is left: $left"
  echo "  find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'diag-*' -prune -exec rm -rf {} +"
  exit 1
fi
free=$(df -k /Volumes/v40bench | tail -n 1 | awk '{print int($4/1048576)}')
if [ "$free" -lt 16 ]; then
  echo "NOT RUN: $free GiB free on /Volumes/v40bench, under 16"
  exit 1
fi
# The disk iostat watches: the physical store of the APFS container of the
# volume (disk0s2 -> disk0).
store=$(diskutil info /Volumes/v40bench | awk -F: '/APFS Physical Store/ {gsub(/[ \t]/, "", $2); print $2; exit}')
DISK=${store%s[0-9]*}
if [ -z "$DISK" ]; then
  DISK=$(df /Volumes/v40bench | tail -n 1 | awk '{print $1}' | sed -E 's#^/dev/##; s#s[0-9]+$##')
fi

mkdir -p "$C" "$X"
log() { date "+== %Y-%m-%d %H:%M:%S $*" | tee -a "$C/run.log"; }
ioreg_written() { ioreg -c IOBlockStorageDriver -r -w0 | grep -o '"Bytes (Write)"=[0-9]*' | awk -F= '{s += $2} END {printf "%d\n", s}'; }

marked=0
cleanup() {
  [ -n "${spid:-}" ] && kill "$spid" 2> /dev/null
  [ -n "${ipid:-}" ] && kill "$ipid" 2> /dev/null
  [ -n "${mpid:-}" ] && kill "$mpid" 2> /dev/null
  [ -n "${bpid:-}" ] && kill -0 "$bpid" 2> /dev/null && kill "$bpid" 2> /dev/null
  find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'diag-*' -prune -exec rm -rf {} +
  [ "$marked" = 1 ] && rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
}
trap cleanup EXIT
trap 'log "stopped by a signal"; exit 130' INT TERM

if [ "${DIAG_MARKER:-0}" = 1 ]; then
  printf 'the diagnosis of the prototype of the healing (heal1m/diag/run300k.sh %s, %d vectors), since %s; taken down when it ends\n' \
    "$label" "$N" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
  marked=1
fi

{
  echo "label $label"
  echo "vectors $N"
  echo "binary $BIN"
  echo "blockprofilerate $BLOCKRATE"
  echo "mutexprofilefraction $MUTEXFRAC"
  echo "heal workers ${HEAL_WORKERS:-default}"
  echo "iostat disk $DISK"
  echo "index $IDX"
  echo "sample ${DIAG_SAMPLE_AT:-off} ${DIAG_SAMPLE_SECONDS:-20}"
} > "$C/settings.txt"
cp "$BIN.src.txt" "$C/binary.src.txt" 2> /dev/null
echo "$BIN" > "$C/binary.txt"
head -2 "$BIN.src.txt" 2> /dev/null | tee -a "$C/run.log"

# The wait for a quiet machine: no process over one and a half cores.
while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
  log "$label waits for a busy machine: $(echo $busy | cut -c1-160)"
  sleep 60
done

# DIAG_PROFILES=0 runs with no profile at all (cpu, block, mutex): the run the
# CPU a vector of the diagnosis is read from, next to one with them.
PROFARGS=(-test.cpuprofile "$C/cpu.pprof"
  -test.blockprofile "$C/block.pprof" -test.blockprofilerate "$BLOCKRATE"
  -test.mutexprofile "$C/mutex.pprof" -test.mutexprofilefraction "$MUTEXFRAC")
[ "${DIAG_PROFILES:-1}" = 0 ] && PROFARGS=()
log "$label: grow with the queries, n=$N, timed healing, profiles ${DIAG_PROFILES:-1}"
ioreg_written > "$C/ioreg-before.txt"
(cd "$PKG" && exec /usr/bin/time -l -o "$C/rusage.txt" env PE_DATASET=$D PE_DIR=$IDX PE_OUT=$C/result.json \
  PE_TRUTH=$TRUTH PE_LABEL=diag-$label PE_N=$N PE_CALLERS=8 PE_CACHE=routing PE_EF=$EF PE_PACE=$PACE PE_QUERIES=1000 \
  PE_QSTART=10000 PE_QBUDGET=8 PE_STRETCH=60 PE_MINFREE=3 PE_SETTLEMAX=3600 PE_HEAL=1 PE_HEAL_WORKERS=$HEAL_WORKERS \
  PE_HEAL_TIMING=1 \
  "$BIN" -test.run '^TestHeal1MGrow$' -test.v -test.timeout 0 ${PROFARGS[@]+"${PROFARGS[@]}"}) > "$C/grow.log" 2>&1 &
tpid=$!
# The process of the test is the child of time.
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
mpid=""
case ${DIAG_SAMPLE_AT:-} in
"" | *[!0-9]*) ;;
*)
  (
    sleep "$DIAG_SAMPLE_AT"
    if [ -n "$bpid" ] && kill -0 "$bpid" 2> /dev/null; then
      echo "$(date '+%H:%M:%S') sample of $bpid for ${DIAG_SAMPLE_SECONDS:-20} s" >> "$C/run.log"
      sample "$bpid" "${DIAG_SAMPLE_SECONDS:-20}" 1 -mayDie -file "$C/sample.txt" > /dev/null 2>&1
    fi
  ) &
  mpid=$!
  ;;
esac
wait "$tpid"
status=$?
[ -n "$mpid" ] && kill "$mpid" 2> /dev/null
ioreg_written > "$C/ioreg-after.txt"
log "$label grow exit $status"
wait "$spid" 2> /dev/null
kill "$ipid" 2> /dev/null
wait "$ipid" 2> /dev/null
spid="" ipid="" bpid=""
du -sk "$IDX" 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}' | tee -a "$C/run.log"
find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -type d -name 'diag-*' -prune -exec rm -rf {} +
python3 -I -B "$DG/read300k.py" "$C" > "$C/report.txt" 2>&1
cat "$C/report.txt"
exit $status

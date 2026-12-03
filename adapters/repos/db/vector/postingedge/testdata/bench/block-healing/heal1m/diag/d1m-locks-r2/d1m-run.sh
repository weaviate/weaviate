#!/bin/bash
# One timed 1M run with the invocation of d1m-locks (bench-report.md, "La
# calidad de los cerrojos: repetición y control con una sola franja",
# pre-registered 3 December 12:18): run300k.sh with DIAG_N=0, the profiles,
# sample(1) at 1 500 s, the marker and DIAG_POINTS=1.
#
#   bash d1m-run.sh <label> <binary> <tree> [KEY=VALUE ...]
#
# The KEY=VALUE pairs go into the environment of the run (PE_HEAL_STRIPES=1,
# PE_HEAL_HOLDS=2). No 15-minute wait for an idle keyboard and mouse: the user
# freed the Mac and asked for its use to be noted as noise. The HID idle time
# is logged every 30 s to <label>-hid.txt and never stops the run.
set -u
DG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag
label=$1 bin=$2 tree=$3
shift 3
cd "$DG" || exit 1
date "+== %F %T $label starts: $bin of $tree, env $*"
env "$@" DIAG_MARKER=1 DIAG_N=0 DIAG_POINTS=1 DIAG_BIN="$bin" DIAG_TREE="$tree" DIAG_SAMPLE_AT=1500 \
  bash "$DG/run300k.sh" "$label" > "$DG/$label.out" 2>&1 &
rpid=$!
idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF / 1000000000); exit}'; }
n=0
while kill -0 "$rpid" 2> /dev/null; do
  if [ $((n % 3)) = 0 ]; then
    echo "$(date +%s) $(idle)" >> "$DG/$label-hid.txt"
  fi
  n=$((n + 1))
  sleep 10
done
wait "$rpid"
echo "run300k exit $?"
pkill -f '^sleep 1500$' || true
date "+== %F %T $label ends"

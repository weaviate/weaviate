#!/bin/bash
# The per-posting locks at 1M against today's diagnosis (bench-report.md,
# "Cerrojos por posting en el apply del sanado", amendments 2 and 3; the user's
# order of 3 December ~10:00): run300k.sh with the invocation of d1m
# (DIAG_N=0, the profiles, sample(1) at 1 500 s, the marker) and
# DIAG_POINTS=1, with postingedge-locks.test of locksnight4.
#   - The Mac is free until 10:50: the run is not started if the machine is
#     not quiet by 10:12, and it is stopped at 10:50 whatever it is doing
#     (run300k.sh's trap takes the index and the marker down).
#   - No 15-minute wait for an idle keyboard and mouse: the user confirmed
#     the Mac stays untouched. Their use is logged during the run (the HID
#     idle time every 30 s, d1m-locks-hid.txt) and read as noise only; it never
#     stops the run.
set -u
DG=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag
cd "$DG" || exit 1
date '+== %F %T d1m-locks starts'
while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
  if [ "$(date +%H%M)" -ge 1012 ]; then
    date "+== %T NOT RUN: the machine was not quiet by 10:12 ($(echo $busy | cut -c1-120))"
    exit 1
  fi
  sleep 10
done
date '+== %T the machine is quiet: launched'
DIAG_MARKER=1 DIAG_N=0 DIAG_POINTS=1 DIAG_BIN=$DG/postingedge-locks.test \
  DIAG_TREE=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/locksnight4 \
  DIAG_SAMPLE_AT=1500 bash "$DG/run300k.sh" d1m-locks > "$DG/d1m-locks.out" 2>&1 &
rpid=$!
idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF / 1000000000); exit}'; }
n=0
while kill -0 "$rpid" 2> /dev/null; do
  if [ "$(date +%H%M)" -ge 1050 ] && [ "$(date +%H%M)" -lt 1200 ]; then
    date '+== %T past 10:50: the run is stopped'
    pkill -f 'postingedge-locks[.]test -test[.]run' || true
    break
  fi
  if [ $((n % 3)) = 0 ]; then
    echo "$(date +%s) $(idle)" >> "$DG/d1m-locks-hid.txt"
  fi
  n=$((n + 1))
  sleep 10
done
wait "$rpid"
echo "run300k exit $?"
pkill -f '^sleep 1500$' || true
date '+== %F %T d1m-locks ends'

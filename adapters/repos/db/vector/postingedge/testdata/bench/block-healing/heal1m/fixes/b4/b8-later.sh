#!/bin/bash
# B x 8 at 300 000 (the user's order of 2 December, 20:45, changing amendment
# 7), which after-night.sh could not run at 00:02: quality300k.sh refused it
# with 15 GiB free on /Volumes/v40bench, under its 16. This script, written at
# 00:10 on 3 December:
#   1. waits until the checks of the cleanup (cleanfix-run/run.sh) and of the
#      merge (merge-verify/run.sh) have ended, and no compiler, linker or
#      golangci-lint runs; none is started after 06:30;
#   2. stops the untimed 10M count (night-10m.sh resumes from its last
#      checkpoint of 2^20 searches);
#   3. deletes the Go build cache (go clean -cache, the user's standing
#      permission of 2026-11-28, between timed runs);
#   4. waits up to 15 minutes for 900 s without use of the Mac, and notes the
#      idle seen;
#   5. runs b8 (PE_HEAL_BRAKE_EVERY=4) with the binary of after-night.sh and
#      its cut rule;
#   6. writes the comparison fc4, b4, b8 to after-night.txt;
#   7. launches the 10M count again, detached.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
DG=$S/heal1m/diag
TREE=$S/healnight4
BIN=$DG/postingedge-nightb.test
LOG=$DG/b8-later.log
R=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" | tee -a "$LOG"; }
late() { [ "$(date +%H%M)" -ge 0630 ] && [ "$(date +%H%M)" -lt 1200 ]; }

log "b8-later starts; waiting for the checks of the cleanup and of the merge"
while pgrep -f 'cleanfix-run/run[.]sh|merge-verify/run[.]sh' >/dev/null ||
  pgrep -f '^[^ ]*/pkg/tool/[^ ]*/(compile|link)( |$)|^[^ ]*golangci-lint run' >/dev/null; do
  sleep 30
done
log "the checks have ended"
relaunch() {
  cd "$R" || exit 1
  nohup caffeinate -i bash "$R/night-10m.sh" >>"$R/night-10m-1202.out" 2>&1 &
  disown
  log "the 10M count runs again as pid $!"
}
if late; then
  log "b8 not started: past 06:30"
  exit 0
fi

pkill -f 'runaway/night-10m[.]sh' || true
pkill -f 'bin/night[.]test -test[.]run' || true
for _ in $(seq 1 60); do
  pgrep -f 'runaway/night-10m[.]sh|bin/night[.]test -test[.]run' >/dev/null || break
  sleep 2
done
log "the 10M count stopped: $(grep -c . "$R/night-10m-1202.out") lines in its log; $(tail -n 1 "$R/out-night/g10m-all-160.log" | cut -c1-160)"

go clean -cache && log "the Go build cache deleted"
log "free on /Volumes/v40bench: $(df -g /Volumes/v40bench | awk 'NR==2 {print $4}') GiB"

idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF / 1000000000); exit}'; }
waited=0
while [ "$(idle)" -lt 900 ] && [ $waited -lt 900 ]; do
  sleep 30
  waited=$((waited + 30))
done
log "idle for $(idle) s after $waited s of waiting"

# The cut rule of after-night.sh, on grow.log of b8.
watch() {
  local label=$1 every=$2 over=0 last=0
  local f=$DG/q300k/$label/grow.log
  while pgrep -f "quality300k[.]sh heal $label" >/dev/null; do
    sleep 60
    [ -f "$f" ] || continue
    line=$(grep -E ' of [0-9]+ in \(' "$f" | tail -n 1)
    [ -n "$line" ] || continue
    arrived=$(echo "$line" | sed -E 's/.* ([0-9]+) of [0-9]+ in .*/\1/')
    recent=$(echo "$line" | sed -E 's/.*\| ([0-9]+) recent to heal.*/\1/')
    b=$(((arrived + 7679) / 7680 * 32 / every))
    if [ "$recent" -gt $((3 * b)) ] && [ "$recent" -gt "$last" ]; then
      over=$((over + 1))
    else
      over=0
    fi
    last=$recent
    if [ $over -ge 2 ]; then
      log "$label CUT by the rule: $recent recent to heal at $arrived in, past 3 x B ($((3 * b))) twice in a row and rising"
      pkill -f 'postingedge-nightb[.]test -test.run' || true
      return 1
    fi
  done
  return 0
}

log "b8 starts (PE_HEAL_BRAKE_EVERY=4)"
DIAG_MARKER=1 Q300K_TIMING=1 PE_HEAL_BRAKE_EVERY=4 Q300K_BIN=$BIN Q300K_TREE=$TREE \
  bash "$DG/quality300k.sh" heal b8 >"$DG/b8.out" 2>&1 &
qpid=$!
sleep 30
watch b8 4
wait $qpid
log "b8 exit $?"
python3 -I -B "$DG/fixmetrics.py" "$DG/q300k/fc4" "$DG/q300k/b4" "$DG/q300k/b8" >"$DG/after-night.txt" 2>&1
log "comparison in after-night.txt"
relaunch
log "b8-later ends"

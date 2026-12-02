#!/bin/bash
# After tonight's measured chain, before the 10M count (the user's order of
# 2 December, 20:20, changing amendment 7): the brake's cap at x4 and x8 at
# 300 000 with the night's binary, then the 10M count.
#
#   1. waits until night-1202.sh has exited (it never touches it);
#   2. builds postingedge-nightb.test from the night's tree (healnight4) with
#      tonight's harness plus PE_HEAL_BRAKE_EVERY (buildfix.sh), and smokes the
#      exact invocation at 30 000 with PE_HEAL_BRAKE_EVERY=8;
#   3. runs quality300k.sh heal b4 (PE_HEAL_BRAKE_EVERY=8, B x 4), then b8
#      (PE_HEAL_BRAKE_EVERY=4, B x 8), each with its own marker and the cut
#      rule below, none started after 06:30;
#   4. writes the comparison against fc4 (fixmetrics.py) to after-night.txt;
#   5. launches the 10M count (pe-work/runaway/night-10m.sh, which resumes
#      where it stopped) detached, and exits.
#
# The cut rule (*mine*, in the report): the run is cut when the backlog (the
# recent vectors to heal of grow.log's lines a minute) is past 3 x B in two
# lines in a row and still rising, with B estimated as the cap times
# ceil(vectors in / (240 x 32)): the live postings of an index of about 240
# members a posting, as the 300 000 runs had (1 247 at 300 000).
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
DG=$S/heal1m/diag
TREE=$S/healnight4
BIN=$DG/postingedge-nightb.test
LOG=$DG/after-night.log
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" | tee -a "$LOG"; }

log "after-night starts; waiting for night-1202.sh to end"
while pgrep -f 'night-1202[.]sh' > /dev/null; do sleep 30; done
log "the chain has ended"
sleep 5

late() { [ "$(date +%H%M)" -ge 0630 ] && [ "$(date +%H%M)" -lt 1200 ]; }

# watch label every: the cut rule, on grow.log of the run in flight
watch() {
  local label=$1 every=$2 over=0 last=0
  local f=$DG/q300k/$label/grow.log
  while pgrep -f "quality300k[.]sh heal $label" > /dev/null; do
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

built=0
if bash "$DG/buildfix.sh" "$TREE" nightb >> "$LOG" 2>&1; then
  log "built $(sed -n 2p "$BIN.src.txt" | cut -c1-100)"
  if QUALITY_N=30000 DIAG_MARKER=1 Q300K_TIMING=1 PE_HEAL_BRAKE_EVERY=8 Q300K_BIN=$BIN Q300K_TREE=$TREE \
    bash "$DG/quality300k.sh" heal smokeb > "$DG/smokeb.out" 2>&1 &&
    python3 -I -B -c '
import json, sys
d = json.load(open(sys.argv[1]))
sys.exit(0 if d["heal"].get("brakeEvery") == 8 else 1)' "$DG/q300k/smokeb/result.json"; then
    log "smoke at 30 000 with PE_HEAL_BRAKE_EVERY=8: ok"
    built=1
  else
    log "smoke at 30 000 FAILED: no B runs (see smokeb.out)"
  fi
else
  log "build FAILED: no B runs (see this log)"
fi

if [ $built = 1 ]; then
  for pair in "b4 8" "b8 4"; do
    set -- $pair
    label=$1 every=$2
    if late; then
      log "$label not started: past 06:30"
      continue
    fi
    log "$label starts (PE_HEAL_BRAKE_EVERY=$every)"
    DIAG_MARKER=1 Q300K_TIMING=1 PE_HEAL_BRAKE_EVERY=$every Q300K_BIN=$BIN Q300K_TREE=$TREE \
      bash "$DG/quality300k.sh" heal "$label" > "$DG/$label.out" 2>&1 &
    qpid=$!
    sleep 30
    watch "$label" "$every"
    wait $qpid
    log "$label exit $?"
  done
  python3 -I -B "$DG/fixmetrics.py" "$DG/q300k/fc4" "$DG/q300k/b4" "$DG/q300k/b8" > "$DG/after-night.txt" 2>&1
  log "comparison in after-night.txt"
fi

log "launching the 10M count"
cd /Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway || exit 1
nohup caffeinate -i bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway/night-10m.sh \
  >> /Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway/night-10m-1202.out 2>&1 &
disown
log "the 10M count runs as pid $!; after-night ends"

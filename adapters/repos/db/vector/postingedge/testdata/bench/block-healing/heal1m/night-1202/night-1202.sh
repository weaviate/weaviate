#!/bin/bash
# Tonight's measured chain, 2 to 3 December (heal1m/diag/brief-night.md, the
# user's order, in this order, and the user's conditions of 18:25 and 18:30):
#   1. today's base grown to 1M, with its snapshots at 300 000 and 600 000
#      (night1m.sh base base): the coverage and the quality reference of the
#      same night;
#   2. HFresh at 1M, with chain.sh's invocation, into a directory of its own
#      that the chain removes: its time to empty its queues is the reference
#      of the criterion;
#   p. if heal1m/diag/night-pending.sh is there and executable, it runs as a
#      step, until 23:30 at most (killed then, by its pid, and the chain goes
#      on): the main session's short run, which may rewrite the two env files
#      below; the chain's marker is DOWN while it runs (quality300k.sh refuses
#      under any marker: run it with DIAG_MARKER=1 for one of its own) and up
#      again after it;
#   3. the prototype at 1M with the fixes that passed their short runs
#      (night1m.sh heal heal), the index kept; quality at 0.95 and 0.99 and
#      coverage by group and by tenth of arrival at 300 000, 600 000 and 1M;
#   4. the same with the 256-posting completion (night1m.sh heal heal256).
# Steps 3 and 4 take their binary when they start, not at the launch: each
# reads its env file then (heal1m/diag/night-proto.env, night-arm.env), logs
# it and the head of the binary's .src.txt. An env file is lines KEY=VALUE
# (# comments and blank lines left out, one pair of quotes around the value
# taken off): Q300K_BIN (the binary, required), Q300K_TREE (its tree,
# required), Q300K_TIMING (0 or 1, default 1), HEAL1M_HEAL_WORKERS and any
# PE_HEAL_* (PE_HEAL_APPLY_WINDOW, PE_HEAL_COMPLETE...), passed to the three
# tests; any other key is logged and left out. Step 4 runs with
# PE_HEAL_COMPLETE=batch256 unless its file sets it otherwise (logged); step
# 3 with none unless its file sets one. A binary must be built with tonight's
# harness (bash heal1m/diag/buildfix.sh <tree> <name>): night1m.sh refuses one
# without the snapshots.
# Then it exits, with the marker down: whoever launched it is told the
# measured part is over. The 10M count is NOT run here: the main session
# launches it after this ends, and it may run past 09:30:
#
#   caffeinate -i bash /Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway/night-10m.sh \
#     >> /Users/abdel/Documents/Projects/hnsw+pq/pe-work/runaway/night-10m-1202.out 2>&1
#
# (night-10m.sh waits while any marker is up, and resumes where it stopped.)
#
#   nohup bash heal1m/diag/night-1202.sh > heal1m/diag/night-1202.out 2>&1 &   # at 21:30
#   NIGHT_SMOKE=1 bash heal1m/diag/night-1202.sh                                # the smoke
#
# Timed, under caffeinate -i -s: the marker of a timed session is up from the
# start to the end of step 4 (but during the pending step). The wait for an
# idle machine: until 15 minutes of idle are seen, but 15 minutes at most;
# then the idle seconds it had are logged and the chain goes on whatever they
# were. Each of night1m.sh and HFresh waits until no process takes more than
# one and a half cores and needs 16 GiB free. A step that fails, or is
# refused, is logged (its exit status and the tail of its log) and the chain
# goes on to the next: no step stops the chain. At 07:30 a hard stop: the
# measured step that runs then is stopped with everything under it, no step
# starts after it, it is logged and the marker goes down; the chain then
# writes its tables and exits.
#
# NIGHT_SMOKE=1: steps 1 to 4 at 60 000 vectors with snapshots at 20 000 and
# 40 000, labels <NIGHT_SMOKE_PREFIX>* (smoke-), results in
# heal1m/diag/night/<prefix>*, no marker, no idle wait, no hard stop unless
# NIGHT_STOP_IN=<seconds> asks for one; the env files and the pending script
# from NIGHT_PROTO_ENV, NIGHT_ARM_ENV and NIGHT_PENDING (none by default), the
# pending step's limit NIGHT_PENDING_IN seconds after it starts instead of
# 23:30 (none by default); the indexes it keeps,
# /Volumes/v40bench/heal1m/night-<prefix>{base,heal,heal256}, are removed by
# whoever reads the smoke.
#
# Wall time, step by step (idle machine; agent-report-night.md section 4):
#   wait for the idle machine                  0 to 15 min
#   1 base ~30 min, 2 HFresh ~9 min, p up to 23:30, 3 heal ~55-65 min,
#   4 heal256 ~65-95 min: from 21:30 with a pending step to 23:30, the measured
#   part ends around 01:30-02:30, five hours before 07:30.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
W=$S/heal1m
DG=$W/diag
X=/Volumes/v40bench/heal1m
SMOKE=${NIGHT_SMOKE:-0}

BASE_BIN=$DG/postingedge-nightbase.test
HF_BIN=$W/hfresh-vh1.test
HF_PKG=$S/prop/integ/adapters/repos/db/vector/hfresh
D=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
TRUTH=$W/truth-dbpedia-1000q.bin
PROBE=145
PACE=50
IDLE_WANTED=900
IDLE_MAX_WAIT=900
STOP_AT=07:30:00
PENDING_UNTIL=23:30:00

if [ "$SMOKE" = 1 ]; then
  N=60000
  SNAPS=20000,40000
  PFX=${NIGHT_SMOKE_PREFIX:-smoke-}
  PREFIXES="20000 40000 60000"
  PROTO_ENV=${NIGHT_PROTO_ENV:-}
  ARM_ENV=${NIGHT_ARM_ENV:-}
  PENDING=${NIGHT_PENDING:-}
else
  N=0
  SNAPS=300000,600000
  PFX=
  PREFIXES="300000 600000 990000"
  PROTO_ENV=$DG/night-proto.env
  ARM_ENV=$DG/night-arm.env
  PENDING=$DG/night-pending.sh
fi
case $PFX in
*[!A-Za-z0-9._-]*)
  echo "NOT RUN: NIGHT_SMOKE_PREFIX=$PFX, letters, digits, '.', '_' and '-' only"
  exit 1
  ;;
esac
STOPF=$DG/night/.stop-$$
STEPPID=$DG/night/.step-$$.pid
MARK="tonight's 1M runs, timed (heal1m/diag/night-1202.sh: base, hfresh, heal, heal256)"

if [ -z "${NIGHT_CAFFEINATED:-}" ]; then
  exec env NIGHT_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$@"
fi

# What the steps need from the start, checked before anything waits. The
# binaries of steps 3 and 4 are read when they start: only shown here.
missing=0
if [ ! -x "$BASE_BIN" ]; then
  echo "NOT RUN: $BASE_BIN is missing; bash $DG/buildnight.sh"
  missing=1
elif ! grep -q -a PE_SNAPSHOT_AT "$BASE_BIN"; then
  echo "NOT RUN: $BASE_BIN was built before the harness of the snapshots; bash $DG/buildnight.sh"
  missing=1
fi
[ -x "$HF_BIN" ] || { echo "NOT RUN: $HF_BIN is missing"; missing=1; }
for p in $PREFIXES; do
  [ -f "$DG/cov$p-truth.bin" ] || { echo "NOT RUN: no $DG/cov$p-truth.bin; SIMCOV_N=$p bash $DG/simcov300k.sh truth"; missing=1; }
done
for label in base heal heal256 hfresh; do
  if [ -e "$DG/night/$PFX$label" ] && [ -n "$(ls -A "$DG/night/$PFX$label")" ]; then
    echo "NOT RUN: $DG/night/$PFX$label holds results already"
    missing=1
  fi
  if [ -e "$X/night-$PFX$label" ]; then
    echo "NOT RUN: $X/night-$PFX$label is there"
    missing=1
  fi
done
[ "$missing" = 0 ] || exit 1
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then
  echo "NOT RUN, the machine is not free: $gate"
  exit 1
fi
mkdir -p "$DG/night" "$X"
for bin in "$BASE_BIN" "$HF_BIN"; do
  echo "$bin: $(head -2 "$bin.src.txt" 2> /dev/null | tr '\n' ' ' | cut -c1-200)"
done
for f in "$PROTO_ENV" "$ARM_ENV"; do
  [ -n "$f" ] || continue
  if [ -f "$f" ]; then
    echo "$f, now (read again when its step starts):"
    sed 's/^/    /' "$f"
  else
    echo "WARNING: $f is not there now; its step fails if it is not there when it starts"
  fi
done
if [ -n "$PENDING" ] && [ -x "$PENDING" ]; then
  echo "$PENDING is there and executable now (looked at again after HFresh)"
fi
echo "free: $(df -k /Volumes/v40bench | tail -n 1 | awk '{printf "%.1f GiB", $4/1048576}')"

marked=0
upmarker() {
  [ "$SMOKE" = 1 ] && return 0
  printf '%s, since %s; taken down when step 4 ends, at 07:30, or while night-pending.sh runs\n' "$MARK" \
    "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
  marked=1
}
# endmarker takes the marker down if it is the chain's.
endmarker() {
  if [ -e $S/timed-session.lock ] && head -1 $S/timed-session.lock | grep -q 'heal1m/diag/night-1202[.]sh'; then
    rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
  fi
  marked=0
}
wpid=""
finish() {
  [ -n "$wpid" ] && kill "$wpid" 2> /dev/null
  [ "$marked" = 1 ] && endmarker
  rm -f "$STEPPID" "$STOPF"
}
trap finish EXIT
trap 'date "+== %H:%M:%S the chain was stopped by a signal"; exit 130' INT TERM
upmarker

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
# kill_tree pid: the process and everything under it, all at once (a bash
# that waits for a child runs its trap only when the child ends).
kill_tree() {
  local all=$1 next=$1 kids p
  while [ -n "$next" ]; do
    kids=""
    for p in $next; do kids="$kids $(pgrep -P "$p" | tr '\n' ' ')"; done
    next=$(echo $kids)
    all="$all $next"
  done
  kill -TERM $all 2> /dev/null
}
# at HH:MM:SS: the epoch of that time today.
at() { date -j -f '%Y-%m-%d %H:%M:%S' "$(date +%Y-%m-%d) $1" +%s; }

# The hard stop: at the next 07:30 from now (NIGHT_STOP_IN seconds from now
# in a smoke that asks for it).
deadline=""
if [ "$SMOKE" != 1 ]; then
  deadline=$(at $STOP_AT)
  [ "$deadline" -le "$(date +%s)" ] && deadline=$((deadline + 86400))
elif [ -n "${NIGHT_STOP_IN:-}" ]; then
  deadline=$(($(date +%s) + NIGHT_STOP_IN))
fi
if [ -n "$deadline" ]; then
  (
    while [ "$(date +%s)" -lt "$deadline" ]; do sleep 10; done
    touch "$STOPF"
    date "+== %Y-%m-%d %H:%M:%S the hard stop ($(date -r "$deadline" '+%H:%M')): no step starts after it"
    if [ -f "$STEPPID" ]; then
      date "+== %H:%M:%S stopping the step that runs, pid $(cat "$STEPPID"), with everything under it"
      kill_tree "$(cat "$STEPPID")"
    fi
    if [ -e $S/timed-session.lock ] && head -1 $S/timed-session.lock | grep -q 'heal1m/diag/night-1202[.]sh'; then
      rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
      date "+== %H:%M:%S the marker is down"
    fi
  ) &
  wpid=$!
  date "+== %Y-%m-%d %H:%M:%S the hard stop is at $(date -r "$deadline" '+%Y-%m-%d %H:%M:%S')"
fi

if [ "$SMOKE" != 1 ]; then
  # At most IDLE_MAX_WAIT for IDLE_WANTED seconds of idle: the chain must
  # start its steps by then whatever the idle was.
  waited_from=$(date +%s)
  date "+== %H:%M:%S waiting for $IDLE_WANTED s of idle, $IDLE_MAX_WAIT s at most (idle now $(hid_idle) s)"
  while [ "$(hid_idle)" -lt "$IDLE_WANTED" ] && [ $(($(date +%s) - waited_from)) -lt "$IDLE_MAX_WAIT" ]; do
    sleep 15
  done
  idle=$(hid_idle)
  if [ "$idle" -ge "$IDLE_WANTED" ]; then
    date "+== %Y-%m-%d %H:%M:%S idle for $idle s after $(($(date +%s) - waited_from)) s of waiting: the steps start"
  else
    date "+== %Y-%m-%d %H:%M:%S NOT IDLE: $idle s of idle after the $IDLE_MAX_WAIT s of waiting: the steps start anyway"
  fi
fi

# step <name> <log> <limit> <command...>: one step, in the background so the
# hard stop can reach it, and killed at <limit> (an epoch, or empty for
# none) if it still runs then. Not started after the hard stop. Whatever it
# returns, the chain goes on; a failure is logged with the tail of its log.
step() {
  local name=$1 steplog=$2 limit=$3 status pid tpid=""
  shift 3
  if [ -e "$STOPF" ]; then
    date "+== %H:%M:%S step $name NOT RUN: past the hard stop"
    return 0
  fi
  date "+== %Y-%m-%d %H:%M:%S step $name"
  "$@" &
  pid=$!
  echo $pid > "$STEPPID"
  if [ -n "$limit" ]; then
    (
      while [ "$(date +%s)" -lt "$limit" ]; do
        kill -0 $pid 2> /dev/null || exit 0
        sleep 5
      done
      if kill -0 $pid 2> /dev/null; then
        date "+== %Y-%m-%d %H:%M:%S step $name still runs at its limit $(date -r "$limit" '+%H:%M:%S'): killed, pid $pid and what is under it"
        kill_tree $pid
      fi
    ) &
    tpid=$!
  fi
  wait $pid
  status=$?
  [ -n "$tpid" ] && kill $tpid 2> /dev/null
  rm -f "$STEPPID"
  if [ $status = 0 ]; then
    date "+== %Y-%m-%d %H:%M:%S step $name exit 0"
  else
    [ -e "$STOPF" ] && date "+== %H:%M:%S step $name was stopped by the hard stop"
    date "+== %Y-%m-%d %H:%M:%S step $name FAILED, exit $status; the chain goes on. The tail of $steplog:"
    tail -n 25 "$steplog" 2> /dev/null | cut -c1-300 | sed 's/^/    /'
  fi
  return 0
}

# heal <label> <env file> <default PE_HEAL_COMPLETE>: night1m.sh heal with the
# binary, the tree and the switches its env file gives now.
heal() {
  local label=$1 file=$2 complete=$3 line key value bin="" tree="" timing=1 envs=()
  date "+== %H:%M:%S $label: $file, as it is now:"
  if [ -z "$file" ] || [ ! -f "$file" ]; then
    echo "    NOT THERE: the step cannot know its binary"
    return 2
  fi
  sed 's/^/    /' "$file"
  [ -n "$(tail -c 1 "$file")" ] && echo
  while IFS= read -r line || [ -n "$line" ]; do
    line=${line%$'\r'}
    case $line in "" | \#*) continue ;; esac
    line=${line#export }
    key=${line%%=*}
    value=${line#*=}
    if [ "$key" = "$line" ]; then
      echo "    left out, not KEY=VALUE: $line"
      continue
    fi
    case $value in \"*\") value=${value#\"} && value=${value%\"} ;; \'*\') value=${value#\'} && value=${value%\'} ;; esac
    case $key in
    Q300K_BIN) bin=$value ;;
    Q300K_TREE) tree=$value ;;
    Q300K_TIMING) timing=$value ;;
    HEAL1M_HEAL_WORKERS | PE_HEAL_*)
      [ "$key" = PE_HEAL_COMPLETE ] && complete=$value
      [ "$key" != PE_HEAL_COMPLETE ] && envs+=("$key=$value")
      ;;
    *) echo "    left out, not a key of the env file: $key" ;;
    esac
  done < "$file"
  if [ -z "$bin" ] || [ -z "$tree" ]; then
    echo "    NO Q300K_BIN or Q300K_TREE in $file"
    return 2
  fi
  echo "    binary $bin: $(head -2 "$bin.src.txt" 2> /dev/null | tr '\n' ' ' | cut -c1-300)"
  echo "    tree $tree, timing $timing, PE_HEAL_COMPLETE ${complete:-none}, passed: ${envs[*]:-none}"
  local cenv=(-u PE_HEAL_COMPLETE)
  [ -n "$complete" ] && cenv=("PE_HEAL_COMPLETE=$complete")
  env -u PE_HEAL_APPLY_WINDOW -u HEAL1M_HEAL_WORKERS "${cenv[@]}" ${envs[@]+"${envs[@]}"} NIGHT_BIN="$bin" \
    NIGHT_TREE="$tree" NIGHT_TIMING="$timing" bash $DG/night1m.sh heal "$label"
}

export NIGHT_IN_CHAIN=1 NIGHT_N=$N NIGHT_SNAPSHOT_AT=$SNAPS

# 1. Today's base.
step "1 ${PFX}base" "$DG/night/${PFX}base/grow.log" "" \
  env -u PE_HEAL_COMPLETE NIGHT_BIN="$BASE_BIN" bash $DG/night1m.sh base "${PFX}base"
tail -n 3 "$DG/night/${PFX}base/run.log" 2> /dev/null

# 2. HFresh, as chain.sh's hfresh(), into its own directory, which the chain
# removes whatever became of the step.
hfresh() {
  local name=night-${PFX}hfresh C=$DG/night/${PFX}hfresh n=$N status free busy
  mkdir -p $C
  free=$(df -k /Volumes/v40bench | tail -n 1 | awk '{print int($4/1048576)}')
  if [ "$free" -lt 16 ]; then
    date "+== %H:%M:%S $name NOT RUN: $free GiB free, under 16" | tee $C/run.log
    return 1
  fi
  while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
    date "+== %H:%M:%S $name waits for a busy machine: $(echo $busy | cut -c1-160)"
    sleep 60
  done
  cp "$HF_BIN.src.txt" "$C/binary.src.txt" 2> /dev/null
  echo "$(date '+%H:%M:%S') $(df -k /Volumes/v40bench | tail -n 1 | awk '{printf "%.1f GiB free", $4/1048576}') at the start" > $C/disk.txt
  date "+== %Y-%m-%d %H:%M:%S $name: HFresh, 8 writers, with the queries, n=$n"
  (cd $HF_PKG && exec $HF_BIN -test.run '^TestHFreshHeal1M$' -test.v -test.timeout 0 \
    -bench.hfresh.dataset $D -bench.hfresh.dir $X/$name -bench.hfresh.writers 8 -bench.hfresh.out $C/result.json \
    -bench.heal.truth $TRUTH -bench.heal.label ${PFX}hfresh -bench.heal.n $n -bench.heal.probe $PROBE -bench.heal.pace $PACE \
    -bench.heal.qset 1000 -bench.heal.qstart 10000 -bench.heal.minfree 3 > $C/run.log 2>&1)
  status=$?
  echo "$name exit $status"
  du -sk $X/$name 2> /dev/null | awk '{printf "index: %.2f GB\n", $1/976562.5}'
  echo "$(date '+%H:%M:%S') $(df -k /Volumes/v40bench | tail -n 1 | awk '{printf "%.1f GiB free", $4/1048576}') at the end, before the removal" >> $C/disk.txt
  grep -h -E '^(--- |FAIL|ok|PASS|panic)' $C/run.log | cut -c1-300
  return $status
}
step "2 ${PFX}hfresh" "$DG/night/${PFX}hfresh/run.log" "" hfresh
find /Volumes/v40bench/heal1m -mindepth 1 -maxdepth 1 -name "night-${PFX}hfresh" -prune -exec rm -rf {} +

# p. The main session's pending script, until 23:30 at most, with the
# chain's marker down.
if [ -n "$PENDING" ] && [ -x "$PENDING" ]; then
  if [ "$SMOKE" = 1 ]; then
    limit=""
    [ -n "${NIGHT_PENDING_IN:-}" ] && limit=$(($(date +%s) + NIGHT_PENDING_IN))
  else
    limit=$(at $PENDING_UNTIL)
  fi
  now=$(date +%s)
  if [ -n "$limit" ] && { [ "$now" -ge "$limit" ] || [ "$(date +%H)" -lt 12 ]; }; then
    date "+== %H:%M:%S step p ($PENDING) NOT RUN: past its limit ($PENDING_UNTIL)"
  else
    [ "$marked" = 1 ] && endmarker && date "+== %H:%M:%S the marker is down while $PENDING runs"
    step "p $(basename "$PENDING")" "$DG/night/${PFX}pending.log" "$limit" \
      bash -c 'exec "$1" > "$2" 2>&1' pending "$PENDING" "$DG/night/${PFX}pending.log"
    tail -n 5 "$DG/night/${PFX}pending.log" 2> /dev/null | sed 's/^/    /'
    if [ ! -e "$STOPF" ] && [ "$SMOKE" != 1 ]; then
      if [ -n "$(bash $S/timed-check.sh)" ]; then
        date "+== %H:%M:%S after the pending step, somebody's marker or timed binary is there: $(bash $S/timed-check.sh | head -2 | tr '\n' ' ' | cut -c1-200)"
      fi
      upmarker
      date "+== %H:%M:%S the marker is up again"
    fi
  fi
else
  date "+== %H:%M:%S no executable ${PENDING:-night-pending.sh}: no pending step"
fi

# 3. The prototype with the fixes that passed, from night-proto.env now.
step "3 ${PFX}heal" "$DG/night/${PFX}heal/grow.log" "" heal "${PFX}heal" "$PROTO_ENV" ""
tail -n 3 "$DG/night/${PFX}heal/run.log" 2> /dev/null

# 4. The same with the 256-posting completion, from night-arm.env now.
step "4 ${PFX}heal256" "$DG/night/${PFX}heal256/grow.log" "" heal "${PFX}heal256" "$ARM_ENV" batch256
tail -n 3 "$DG/night/${PFX}heal256/run.log" 2> /dev/null

# The measured part is over: the marker goes down, then the tables.
[ "$marked" = 1 ] && endmarker
[ -n "$wpid" ] && kill "$wpid" 2> /dev/null
wpid=""
date "+== %Y-%m-%d %H:%M:%S steps 1 to 4 done; the marker is down" | tee "$DG/night/${PFX}end.txt"
python3 -I -B $DG/cov1m.py "$DG/night/${PFX}base" "$DG/night/${PFX}heal" > "$DG/night/${PFX}cov-base-heal.txt" 2>&1
python3 -I -B $DG/cov1m.py "$DG/night/${PFX}base" "$DG/night/${PFX}heal256" > "$DG/night/${PFX}cov-base-heal256.txt" 2>&1
python3 -I -B $DG/cov1m.py "$DG/night/${PFX}heal" "$DG/night/${PFX}heal256" > "$DG/night/${PFX}cov-heal-heal256.txt" 2>&1
python3 -I -B $DG/fixmetrics.py "$DG/night/${PFX}base" "$DG/night/${PFX}heal" "$DG/night/${PFX}heal256" \
  > "$DG/night/${PFX}fixmetrics.txt" 2>&1
pmset -g log 2> /dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 5 > "$DG/night/${PFX}pmset-sleep-wake.txt"
for label in base heal heal256; do
  echo "$PFX$label: $(tail -n 1 "$DG/night/$PFX$label/run.log" 2> /dev/null | cut -c1-200)"
done
date "+== %Y-%m-%d %H:%M:%S the measured chain is over; the 10M count is the main session's to launch (see the head of this script)"
exit 0

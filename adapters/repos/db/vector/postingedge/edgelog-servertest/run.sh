#!/bin/bash
# The server test of feat/posting-edge-edgelog-node (edgelog-handoff.md): a
# single-node Weaviate built from the branch, the defaults of the branch, the
# debug listener on 6060 with DEBUG_ENDPOINTS_ENABLED.
#
#   BIN=<weaviate binary> DATA=<empty data dir> OUT=<empty results dir> bash run.sh
#
# PE_DATASET (read by pe.py) is the dbpedia-openai 1M directory, with
# train.f32 and test.f32. The script removes nothing: DATA is left for you to
# remove once you have looked at it.
#
# 1. PE100k: import 100 000 through REST, query (100 test vectors, limit 10);
# 2. switch every shard of PE100k to rows through the endpoint, query again;
# 3. restart (SIGTERM), query again, a second switch is refused;
# 4. PEKill: import, SIGKILL once about 60 000 are acknowledged, restart,
#    verify every acknowledged object and a sample of self-searches, go on to
#    100 000, query;
# 5. restart with POSTINGEDGE_QUERY_SOURCES=64, query both classes;
# 6. stopped, the meta of PEKill's index moved aside: the start refuses the
#    shard and removes nothing; the meta back, it opens as it was.
# Server logs are server-<n>.log; the steps and their numbers are steps.log.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
: "${BIN:?set BIN}" "${DATA:?set DATA}" "${OUT:?set OUT}"
if [ ! -x "$BIN" ]; then
  echo "NOT RUN: $BIN is missing"
  exit 1
fi
if [ -e "$OUT" ] && [ -n "$(ls -A "$OUT")" ]; then
  echo "NOT RUN: $OUT is not empty"
  exit 1
fi
if [ -e "$DATA" ] && [ -n "$(ls -A "$DATA")" ]; then
  echo "NOT RUN: $DATA is not empty"
  exit 1
fi
mkdir -p "$OUT" "$DATA"
starts=0
spid=""
start_server() { # extra env assignments...
  starts=$((starts + 1))
  (exec env LOG_LEVEL=info LOG_FORMAT=json \
    PERSISTENCE_DATA_PATH="$DATA" \
    AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED=true \
    DEFAULT_VECTORIZER_MODULE=none ENABLE_MODULES= \
    PROMETHEUS_MONITORING_ENABLED=true PROMETHEUS_MONITORING_PORT=2112 \
    GO_PROFILING_PORT=6060 DEBUG_ENDPOINTS_ENABLED=true \
    CLUSTER_HOSTNAME=node1 CLUSTER_IN_LOCALHOST=true \
    CLUSTER_GOSSIP_BIND_PORT=7100 CLUSTER_DATA_BIND_PORT=7101 RAFT_BOOTSTRAP_EXPECT=1 \
    DISABLE_TELEMETRY=true QUERY_MAXIMUM_RESULTS=10000 \
    DISK_USE_WARNING_PERCENTAGE=100 DISK_USE_READONLY_PERCENTAGE=100 \
    "$@" \
    "$BIN" --scheme http --host 127.0.0.1 --port 8080 \
    --read-timeout=600s --write-timeout=600s) > "$OUT/server-$starts.log" 2>&1 &
  spid=$!
  echo "$(date +%T) server $starts started, pid $spid, env: $*" | tee -a "$OUT/steps.log"
  python3 -I -B "$HERE/pe.py" ready | tee -a "$OUT/steps.log"
}
stop_server() { # signal
  [ -z "$spid" ] && return
  kill -"$1" "$spid" 2> /dev/null
  wait "$spid" 2> /dev/null
  echo "$(date +%T) server $spid stopped with SIG$1" | tee -a "$OUT/steps.log"
  spid=""
}
trap 'stop_server TERM' EXIT
py() { python3 -I -B "$HERE/pe.py" "$@" 2>&1 | tee -a "$OUT/steps.log"; return "${PIPESTATUS[0]}"; }
step() { echo "== $(date +%T) $*" | tee -a "$OUT/steps.log"; }
lines() { # server number
  grep -h '"action":"postingedge_mode"\|"action":"postingedge_switch_to_rows"\|switched to rows\|"action":"postingedge_dump_load"\|"action":"postingedge_lists_rebuild"\|"action":"postingedge_lists_from_rows"\|meta\|lsm_recover_from_active_wal' \
    "$OUT/server-$1.log" | grep -i 'postingedge\|meta\|lsm_recover' | cut -c1-900 | sed "s/^/server-$1: /" | tee -a "$OUT/steps.log"
}

start_server
step "1. import 100 000 into PE100k, and query"
py import PE100k 0 100000 "$OUT/import.log" || exit 1
grep -v acked "$OUT/import.log" | tail -2 | tee -a "$OUT/steps.log"
py count PE100k
py query PE100k "$OUT/answers-1.json" || exit 1
step "2. switch, and query again"
py switch PE100k "$OUT/switch.json" || exit 1
py query PE100k "$OUT/answers-2.json" || exit 1
py same "$OUT/answers-1.json" "$OUT/answers-2.json"
step "3. restart, and query again; a second switch is refused"
stop_server TERM
start_server
py query PE100k "$OUT/answers-3.json" || exit 1
py same "$OUT/answers-1.json" "$OUT/answers-3.json"
py switch PE100k "$OUT/switch-again.json"
step "4. PEKill: import, SIGKILL at about 60 000, restart, verify, go on"
python3 -I -B "$HERE/pe.py" import PEKill 0 100000 "$OUT/import-kill.log" > "$OUT/import-kill.out" 2>&1 &
ipid=$!
until grep -q "PEKill: 60000 in" "$OUT/import-kill.log" 2> /dev/null; do
  if ! kill -0 "$ipid" 2> /dev/null; then
    echo "the import ended before 60 000" | tee -a "$OUT/steps.log"
    exit 1
  fi
  sleep 0.2
done
stop_server KILL
wait "$ipid" 2> /dev/null
acked=$(grep -o 'acked [0-9]*' "$OUT/import-kill.log" | tail -1 | cut -d' ' -f2)
echo "acknowledged before the kill: $acked" | tee -a "$OUT/steps.log"
start_server
py count PEKill
py verify PEKill "$acked" 100
# The batch in flight at the kill may be in or not: its rows are imported
# again from the last one acknowledged, as the same objects.
py import PEKill "$acked" 100000 "$OUT/import-kill.log" || exit 1
py count PEKill
py query PEKill "$OUT/answers-kill.json" || exit 1
py count PE100k
step "5. restart with POSTINGEDGE_QUERY_SOURCES=64, and query both"
stop_server TERM
start_server POSTINGEDGE_QUERY_SOURCES=64
py query PE100k "$OUT/answers-qs-100k.json" || exit 1
py same "$OUT/answers-1.json" "$OUT/answers-qs-100k.json"
py query PEKill "$OUT/answers-qs-kill.json" || exit 1
py same "$OUT/answers-kill.json" "$OUT/answers-qs-kill.json"
step "6. the meta of PEKill's index moved aside, on a stopped node"
stop_server TERM
meta=$(find "$DATA" -path '*pekill*' -path '*.postingedge.d/*' -name meta.json | head -1)
echo "the meta: $meta" | tee -a "$OUT/steps.log"
[ -n "$meta" ] || exit 1
(cd "$DATA" && find . -type f ! -name meta.json -print0 | xargs -0 ls -l | awk '{print $5, $9}' | sort -k2) > "$OUT/files-before.txt"
mv "$meta" "$OUT/meta-aside.json"
start_server
py count PEKill
py query PEKill "$OUT/answers-nometa.json"
py count PE100k
stop_server TERM
echo "the files of the index after the start without its meta:" | tee -a "$OUT/steps.log"
(cd "$DATA" && find . -type f ! -name meta.json -print0 | xargs -0 ls -l | awk '{print $5, $9}' | sort -k2) > "$OUT/files-after.txt"
python3 -I -B - "$OUT/files-before.txt" "$OUT/files-after.txt" << 'EOF' | tee -a "$OUT/steps.log"
import sys
def read(p):
    return {line.split(" ", 1)[1].strip(): int(line.split(" ", 1)[0]) for line in open(p) if line.strip()}
a, b = read(sys.argv[1]), read(sys.argv[2])
pe = lambda p: "pekill" in p and "postingedge" in p
gone = sorted(p for p in a if p not in b and pe(p))
print(f"files of PEKill's posting-edge index before: {sum(1 for p in a if pe(p))}, gone after: {len(gone)} {gone[:10]}")
EOF
mv "$OUT/meta-aside.json" "$meta"
step "6b. the meta back"
start_server
py count PEKill
py query PEKill "$OUT/answers-metaback.json" || exit 1
py same "$OUT/answers-kill.json" "$OUT/answers-metaback.json"
stop_server TERM
step "the log lines"
for n in $(seq 1 "$starts"); do
  lines "$n"
done
step "done"

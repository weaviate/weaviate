#!/bin/bash
# Whether this branch opens an index another binary wrote (edgelog-handoff.md,
# "What does not open"): OLD writes, NEW opens.
#
#   OLD=<binary of the other branch> NEW=<binary of this branch> \
#   DATA=<empty data dir> OUT=<empty results dir> bash compat.sh
#
# The old binary creates two classes, PEUnnamed (the default vector) and
# PENamed (one named vector, "a"), imports 12 000 rows into each (past the
# base of 10 000, so that each has built its postings), queries, and stops
# with SIGTERM. The new binary then starts on the same data: what each shard
# says, how many objects each class holds, and whether the queries answer, and
# the same; then again with POSTINGEDGE_BLOCK_HEAL=true. Old binaries are
# started with their own defaults. The script
# removes nothing.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
: "${OLD:?set OLD}" "${NEW:?set NEW}" "${DATA:?set DATA}" "${OUT:?set OUT}"
mkdir -p "$OUT" "$DATA"
if [ -n "$(ls -A "$DATA")" ] || [ -n "$(ls -A "$OUT")" ]; then
  echo "NOT RUN: $DATA or $OUT is not empty"
  exit 1
fi
starts=0
spid=""
start_server() { # binary [env assignments...]
  starts=$((starts + 1))
  bin=$1
  shift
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
    "$bin" --scheme http --host 127.0.0.1 --port 8080 \
    --read-timeout=600s --write-timeout=600s) > "$OUT/server-$starts.log" 2>&1 &
  spid=$!
  echo "$(date +%T) server $starts ($bin $*) started, pid $spid" | tee -a "$OUT/steps.log"
  python3 -I -B "$HERE/pe.py" ready | tee -a "$OUT/steps.log"
}
stop_server() {
  [ -z "$spid" ] && return
  kill -TERM "$spid" 2> /dev/null
  wait "$spid" 2> /dev/null
  echo "$(date +%T) server $spid stopped" | tee -a "$OUT/steps.log"
  spid=""
}
trap stop_server EXIT
py() { python3 -I -B "$HERE/compat.py" "$@" 2>&1 | tee -a "$OUT/steps.log"; }

start_server "$OLD"
py write PEUnnamed "" 12000 "$OUT/unnamed-old.json"
py write PENamed a 12000 "$OUT/named-old.json"
stop_server
start_server "$NEW"
py read PEUnnamed "" "$OUT/unnamed-old.json"
py read PENamed a "$OUT/named-old.json"
stop_server
# And with the healing by blocks on, which the other branch may have had.
start_server "$NEW" POSTINGEDGE_BLOCK_HEAL=true
py read PEUnnamed "" "$OUT/unnamed-old.json"
py read PENamed a "$OUT/named-old.json"
stop_server
for n in 2 3; do
grep -h 'postingedge\|init shard\|PEUnnamed\|PENamed\|pe_graph\|centroid' "$OUT/server-$n.log" | grep -i 'level":"\(error\|warning\)\|postingedge_mode\|postingedge_dump_load\|postingedge_lists' |
  cut -c1-900 | sed "s/^/server-$n: /" | tee -a "$OUT/steps.log"
done

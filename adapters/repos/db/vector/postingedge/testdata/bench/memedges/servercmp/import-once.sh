#!/bin/bash
# import-once.sh <label> <binary> [vectors]
# One timed import of 100 000 vectors of dbpedia 1M through a single-node
# server, by REST in batches of 500 from one client, as the server test of
# edgelog-handoff.md does it (edgelog-servertest/pe.py, the same script for
# every binary): the user's order of 7 December, to tell whether the branch
# feat/posting-edge-edgelog-node imports slower through a server than
# feat/posting-edge-ram-switch (203.9 s against 144.6 s in two runs that
# were not comparable: the second on a loaded machine).
#
# The server starts on an empty data directory with the environment of
# edgelog-servertest/run.sh, the import is timed by pe.py, the CPU of the
# server is read from ps before it stops, and the data directory is removed.
# It puts up the marker of a timed session and takes it down at the end, runs
# under caffeinate, and logs the HID idle time every 15 s.
set -u
S=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch
C=$S/servercmp
PE=$S/rodrigo3/adapters/repos/db/vector/postingedge/edgelog-servertest/pe.py
label=${1:?label} BIN=${2:?binary} N=${3:-100000}
OUT=$C/$label
if [ -z "${CMP_CAFFEINATED:-}" ]; then
  exec env CMP_CAFFEINATED=1 caffeinate -i -s /bin/bash "$0" "$label" "$BIN" "$N"
fi
if [ ! -x "$BIN" ]; then echo "NOT RUN: $BIN is missing"; exit 1; fi
if [ -e "$OUT" ]; then echo "NOT RUN: $OUT is there already; take another label"; exit 1; fi
gate=$(bash $S/timed-check.sh)
if [ -n "$gate" ]; then echo "NOT RUN, the machine is not free: $gate"; exit 1; fi
if pgrep -fl 'go-build|go test|golangci-lint' | grep -v '/b001/exe/' | grep -q .; then
  echo "NOT RUN, a compile or a test is in flight"; exit 1
fi
if [ -e /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/servercmp/data ]; then
  echo "NOT RUN: the data directory of an earlier run is left"; exit 1
fi
mkdir -p "$OUT" /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/servercmp/data
DATA=/Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/servercmp/data
printf 'the import through a server (servercmp/import-once.sh %s), since %s; taken down when it ends\n' \
  "$label" "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock
idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF / 1000000000); exit}'; }
(while true; do echo "$(date +%s) $(idle)" >> "$OUT/hid.txt"; sleep 15; done) &
hpid=$!
spid=""
cleanup() {
  [ -n "$spid" ] && kill -TERM "$spid" 2> /dev/null && wait "$spid" 2> /dev/null
  kill "$hpid" 2> /dev/null
  rm -rf /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/servercmp/data
  rm -f /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/timed-session.lock
}
trap cleanup EXIT
while busy=$(ps -Ao pcpu=,pid=,comm= | awk '$1 > 150 {print}'); [ -n "$busy" ]; do
  echo "$(date +%T) waits for a busy machine: $(echo $busy | cut -c1-120)" | tee -a "$OUT/steps.log"
  sleep 20
done
echo "$(date '+%Y-%m-%d %H:%M:%S') $label: $BIN" | tee -a "$OUT/steps.log"
uptime | tee -a "$OUT/steps.log"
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
  "$BIN" --scheme http --host 127.0.0.1 --port 8080 \
  --read-timeout=600s --write-timeout=600s) > "$OUT/server.log" 2>&1 &
spid=$!
python3 -I -B "$PE" ready | tee -a "$OUT/steps.log"
python3 -I -B "$PE" import PE100k 0 "$N" "$OUT/import.log" 2>&1 | tee -a "$OUT/steps.log"
grep -v acked "$OUT/import.log" | tail -n 2 | tee -a "$OUT/steps.log"
echo "server CPU (ps time, user+system) and RSS KB at the end of the import: $(ps -o time=,rss= -p "$spid")" | tee -a "$OUT/steps.log"
python3 -I -B "$PE" count PE100k 2>&1 | tee -a "$OUT/steps.log"
python3 -I -B "$PE" query PE100k "$OUT/answers.json" 2>&1 | tee -a "$OUT/steps.log"
grep -h '"action":"postingedge_mode"' "$OUT/server.log" | cut -c 1-600 | tee -a "$OUT/steps.log"
uptime | tee -a "$OUT/steps.log"
echo "HID idle seconds, least and most: $(awk '{print $2}' "$OUT/hid.txt" | sort -n | sed -n '1p;$p' | tr '\n' ' ')" | tee -a "$OUT/steps.log"
echo "$(date '+%Y-%m-%d %H:%M:%S') $label done" | tee -a "$OUT/steps.log"

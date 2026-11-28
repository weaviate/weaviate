#!/bin/bash
# HFresh at 10M in its harness of inserts (bench-report.md of
# feat/posting-edge-index, "HFresh a 10M en el arnés de inserts",
# pre-registered on 2026-11-28 by the user's order): wiki-dpr 10M of 768
# dimensions, 8 writers, to its last insert and to its queues empty, as at 1M
# (def1m/chain.sh). The binary is the one of the measure at 1M
# (def1m/hfresh-v50ib.test: integration 20e89f0873 with the reader of the dataset in place of the experiments branch, the harness only); nothing here
# builds. The index goes to the benchmark volume and is removed once it is
# read. Timed: marker, idle wait, caffeinate.
set -u
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
W=$S/hf10m
D=$HOME/Documents/datasets/wikidpr-10m-e5-inplace.bin
HFDIR=$S/prop/integ/adapters/repos/db/vector/hfresh
V=/Volumes/v40bench/hf10m
mkdir -p $W/w8b $V

printf 'HFresh at 10M, 8 writers (hf10m/hf10m-b.sh), timed, since %s for about two hours; taken down by the experiments session\n' "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"

# The objects take 31 GB and the postings some 25 GB, and more while the
# store compacts: it does not start with less than 70 GiB free.
free=$(df -k $V | tail -n 1 | awk '{print int($4/1048576)}')
if [ "$free" -lt 70 ]; then
  date "+== %H:%M:%S NOT RUN: $free GiB free, under 70"
else
  C=$W/w8b
  date "+== %Y-%m-%d %H:%M:%S HFresh, 8 writers, $free GiB free"
  (cd $HFDIR && exec $S/def1m/hfresh-v50ib.test -test.run 'TestHFreshDiskInserts$' -test.timeout 0 -test.v \
    -bench.hfresh.dataset $D -bench.hfresh.dir $V/index -bench.hfresh.writers 8 -bench.hfresh.queries 1000 \
    -bench.hfresh.out $C/result.json > $C/run.log 2>&1) &
  pid=$!
  python3 -I -B $W/monitor.py $pid $C/monitor.jsonl 10 > $C/monitor.err 2>&1 &
  wait $pid
  echo "w8 exit $?"
  wait
  du -sk $V/index | awk '{printf "index: %.1f GB\n", $1/976562.5}'
  df -k $V | tail -n 1 | awk '{printf "free after: %d GiB\n", $4/1048576}'
  find /Volumes/v40bench/hf10m -type d -name index -prune -exec rm -rf {} +
fi

date "+== %Y-%m-%d %H:%M:%S done (idle $(hid_idle) s)" | tee $W/end-b.txt
pmset -g log 2>/dev/null | grep -E '^[0-9-]+ [0-9:]+ \+[0-9]+ (Sleep|Wake|DarkWake)' | tail -n 5 > $W/pmset-sleep-wake-b.txt
rm -f /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/timed-session.lock

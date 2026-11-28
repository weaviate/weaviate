#!/bin/bash
# The event by joint search with the user's amendment (bench-report.md of
# feat/posting-edge-index, "El evento por búsqueda conjunta, y su puerta" and
# "El evento por búsqueda conjunta: enmienda del usuario", pre-registered on
# 2026-11-28). It takes the place of sim2/sim4.sh, which never ran:
#  - the micro-benchmarks of scoring for m queries apart and together, the
#    endpoints of a posting and, new, its members with their delete marks,
#    with tables of 1M and of 10M doc ids;
#  - at 1M: the parts of the search of an insert (the diagnostic binary); the
#    same with the delete marks by member and by posting, two passes of each,
#    alternated (the lever binary); what the searches of the pending vectors
#    of a posting share; the rule of the batch builder inside the simulator;
#    and, last, a pass of inserts with 8 callers for what today's write takes;
#  - at 10M: what the searches of the pending vectors of a posting share.
# Over clones, removed at the end; no index is opened itself. The binaries
# are built before (lock/holds2.test, the diagnostic branch with the
# simulator and both micro-benchmarks; planb/planb.test, the levers); nothing
# here builds. Timed: the micro-benchmarks and the passes are clocks.
set -u
S=/private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad
W=$S/joint2/run
B=$S/lock/holds2.test
BL=$S/planb/planb.test
P=$S/diag/src/adapters/repos/db/vector/postingedge
PL=$S/planb/src/adapters/repos/db/vector/postingedge
D1=$HOME/Documents/datasets/dbpedia-openai-1000k-angular.bin
[ -x $B ] && [ -x $BL ] || { echo "a binary is missing"; exit 4; }
mkdir -p $W/1m $W/10m $W/micro

printf 'the event by joint search with its amendment, a simulation and two micro-benchmarks (joint2/sim4b.sh), timed, since %s for about an hour; taken down by the experiments session\n' "$(date '+%Y-%m-%d %H:%M')" > $S/timed-session.lock

hid_idle() { ioreg -c IOHIDSystem | awk '/HIDIdleTime/ {print int($NF/1000000000); exit}'; }
date "+== %H:%M:%S waiting for 900 s of idle (now $(hid_idle) s)"
while [ "$(hid_idle)" -lt 900 ]; do sleep 30; done
date "+== %Y-%m-%d %H:%M:%S idle for $(hid_idle) s"

# The micro-benchmarks first, with the machine as quiet as it gets: the codes
# of the 100k index, tables of 1M and of 10M doc ids.
mkdir -p $W/micro/clone
cp -c -R $S/diag/i100k/index $W/micro/clone/index || exit 3
date "+== %Y-%m-%d %H:%M:%S the micro-benchmark of the endpoints (idle $(hid_idle) s)"
(cd $P && PE_DIR=$W/micro/clone/index PE_OUT=$W/micro/jointscore.json \
  PE_JOINTSCORE="1000000:1962:2048,10000000:1962:2048" \
  $B -test.run '^TestDiagJointScore$' -test.v -test.timeout 0 > $W/micro/jointscore.log 2>&1)
echo "jointscore exit $?"
date "+== %Y-%m-%d %H:%M:%S the micro-benchmark of the members (idle $(hid_idle) s)"
(cd $P && PE_DIR=$W/micro/clone/index PE_OUT=$W/micro/jointmembers.json \
  PE_JOINTMEMBERS="1000000:241:2048,10000000:248:2048" \
  $B -test.run '^TestDiagJointMembers$' -test.v -test.timeout 0 > $W/micro/jointmembers.log 2>&1)
echo "jointmembers exit $?"
find /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/joint2/run/micro -type d -name index -prune -exec rm -rf {} +

# 1M.
mkdir -p /Volumes/v40bench/sim1m/clone
cp -c -R /Volumes/v40bench/sim1m/index /Volumes/v40bench/sim1m/clone/index || exit 3
find /Volumes/v40bench/sim1m/clone/index -type f -exec cat {} + > /dev/null
C1=/Volumes/v40bench/sim1m/clone/index
date "+== %Y-%m-%d %H:%M:%S 1M, the parts of the search of an insert (idle $(hid_idle) s)"
(cd $P && PE_DATASET=$D1 PE_DIR=$C1 PE_OUT=$W/1m/search.json PE_NOMAINTENANCE=1 PE_SETTLE=15 \
  PE_THREADS=1 PE_N=8000 $B -test.run '^TestDiagSearch$' -test.v -test.timeout 0 > $W/1m/search.log 2>&1)
echo "1M search exit $?"
for round in a b; do
  date "+== %Y-%m-%d %H:%M:%S 1M, the search of an insert with the marks by member, round $round (idle $(hid_idle) s)"
  (cd $PL && PE_DATASET=$D1 PE_DIR=$C1 PE_OUT=$W/1m/b-member-$round.json PE_NOMAINTENANCE=1 PE_SETTLE=15 \
    PE_THREADS=1 PE_N=8000 $BL -test.run '^TestDiagSearch$' -test.v -test.timeout 0 > $W/1m/b-member-$round.log 2>&1)
  echo "1M b-member-$round exit $?"
  date "+== %Y-%m-%d %H:%M:%S 1M, the same with the marks by posting, round $round (idle $(hid_idle) s)"
  (cd $PL && PE_DATASET=$D1 PE_DIR=$C1 PE_OUT=$W/1m/b-posting-$round.json PE_NOMAINTENANCE=1 PE_SETTLE=15 \
    PE_THREADS=1 PE_N=8000 PE_POSTINGMARKS=1 $BL -test.run '^TestDiagSearch$' -test.v -test.timeout 0 > $W/1m/b-posting-$round.log 2>&1)
  echo "1M b-posting-$round exit $?"
done
date "+== %Y-%m-%d %H:%M:%S 1M, the joint searches (idle $(hid_idle) s)"
(cd $P && PE_DENSE=1 PE_DIR=$C1 PE_OUT=$W/1m/joint.json PE_JOINT=8,16,32 PE_POSTINGS=200 \
  $B -test.run '^TestSimJoint$' -test.v -test.timeout 0 > $W/1m/joint.log 2>&1)
echo "1M joint exit $?"
date "+== %Y-%m-%d %H:%M:%S 1M, the rule of the batch builder (idle $(hid_idle) s)"
(cd $P && PE_DENSE=1 PE_DATASET=$D1 PE_DIR=$C1 PE_OUT=$W/1m/lote.json PE_QUERIES=1000 \
  PE_SIM="base,lote:64,lote:128,lote:256" $B -test.run '^TestSimTwoStep$' -test.v -test.timeout 0 > $W/1m/lote.log 2>&1)
echo "1M lote exit $?"
# Last on this clone: it writes to it.
date "+== %Y-%m-%d %H:%M:%S 1M, inserts with 8 callers, for the write of today (idle $(hid_idle) s)"
(cd $PL && PE_DATASET=$D1 PE_DIR=$C1 PE_OUT=$W/1m/inserts.json PE_NOMAINTENANCE=1 PE_SETTLE=15 \
  PE_CALLERS=8 PE_N=16000 $BL -test.run '^TestDiagInserts$' -test.v -test.timeout 0 > $W/1m/inserts.log 2>&1)
echo "1M inserts exit $?"
find /Volumes/v40bench/sim1m/clone -type d -name index -prune -exec rm -rf {} +

# 10M.
mkdir -p /Volumes/v40bench/grow10m/clones/sim4
cp -c -R /Volumes/v40bench/grow10m/index /Volumes/v40bench/grow10m/clones/sim4/index || exit 3
find /Volumes/v40bench/grow10m/clones/sim4/index -type f -exec cat {} + > /dev/null
date "+== %Y-%m-%d %H:%M:%S 10M, the joint searches (idle $(hid_idle) s)"
(cd $P && PE_DIR=/Volumes/v40bench/grow10m/clones/sim4/index PE_OUT=$W/10m/joint.json PE_JOINT=8,16,32 PE_POSTINGS=200 \
  $B -test.run '^TestSimJoint$' -test.v -test.timeout 0 > $W/10m/joint.log 2>&1)
echo "10M joint exit $?"
find /Volumes/v40bench/grow10m/clones/sim4 -type d -name index -prune -exec rm -rf {} +

date "+== %Y-%m-%d %H:%M:%S done (idle $(hid_idle) s)" | tee $W/end.txt
rm -f /private/tmp/claude-501/-Users-abdel-Documents-Projects-hnsw-pq-wt-posting-edge-index/e94130d1-0af4-421d-89c2-936de2c15159/scratchpad/timed-session.lock
